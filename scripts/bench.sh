#!/usr/bin/env bash
# Time-to-synced benchmark runner.
#
# The test project has fixed container names and fixed host ports. This script takes the same
# host-wide suite lock as the Makefile and scripts/suite-lock.sh, then keeps it for the build,
# service startup, benchmark legs, and teardown. Re-executing under the lock also makes nested
# calls to scripts/compose-suite.sh safe: they recognize the held lock and do not wait on themselves.
#
# Examples:
#   make bench
#   BENCH_SERVER=mysql84 BENCH_LEGS=A BENCH_N_A=20 BENCH_WARMUP=2 make bench
#
# Raw CSV and summary files are written below target/bench by default. BENCH_OUT overrides that
# directory. The defaults measure all four legs on both source servers; BENCH_SERVICES can narrow
# the containers started for a smaller run.
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(git -C "$here" rev-parse --show-toplevel)

if [[ ${LWF_HEAVY_HELD:-0} != 1 ]]; then
  exec "$root/scripts/suite-lock.sh" bash "$root/scripts/bench.sh" "$@"
fi

cd "$root"
export BENCH_OUT="${BENCH_OUT:-$root/target/bench}"
export BENCH_LEGS="${BENCH_LEGS:-A,B,C,D}"
export BENCH_PROFILE="${BENCH_PROFILE:-release}"
export BENCH_TEST="${BENCH_TEST:-bench_time_to_synced}"
SERVICES=${BENCH_SERVICES:-"mysql84 mariadb1011 redis valkey postgres"}
mkdir -p "$BENCH_OUT"

echo "bench: profile $BENCH_PROFILE, legs $BENCH_LEGS, out $BENCH_OUT"
echo "bench: services $SERVICES (suite lock held)"

# Remove only the services used by this run. KEEP_SERVERS=1 leaves them for inspection.
cleanup() {
  local rc=$?
  if [[ ${KEEP_SERVERS:-0} != 1 ]]; then
    "$root/scripts/compose-suite.sh" rm -sfv $SERVICES >/dev/null 2>&1 || true
  fi
  echo "bench: services removed (rc $rc)"
}
trap cleanup EXIT
trap 'exit 1' INT TERM

# shellcheck disable=SC2086
"$root/scripts/compose-suite.sh" up -d --wait $SERVICES

# Build once under the lock. The target directory belongs to this checkout, never to another
# worktree. Release linking is memory-heavy, so it uses fewer jobs than a debug build.
export CARGO_TARGET_DIR="$root/target"
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-4}"
if [[ $BENCH_PROFILE == release ]]; then
  CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS_RELEASE:-2}
fi
prof=()
if [[ $BENCH_PROFILE == release ]]; then
  prof=(--release)
fi
echo "bench: building the benchmark binary ($BENCH_PROFILE)"
cargo test "${prof[@]}" --test bench --no-run

# Start measuring in a quiet gap when requested. The readings are host-wide evidence only; the
# benchmark's own discard gate still decides whether each sample is kept. A zero timeout disables
# this optional wait for a short or deliberately loaded run.
preflight() {
  local limit=${PREFLIGHT_TIMEOUT:-1200} waited=0 ok=0 load cores psi
  if [[ $limit == 0 ]]; then
    echo "bench: pre-flight disabled"
    return
  fi
  echo "bench: pre-flight, waiting for load/core < 0.8 and io stall < 10% (max ${limit}s)"
  while [ "$ok" -lt 3 ] && [ "$waited" -lt "$limit" ]; do
    read -r load _ < /proc/loadavg
    cores=$(nproc)
    psi=$(awk '/^some/ {sub("avg10=", ""); print $2; exit}' /proc/pressure/io)
    if awk -v l="$load" -v c="$cores" -v p="$psi" 'BEGIN { exit !(l / c < 0.8 && p < 10) }'; then
      ok=$((ok + 1))
    else
      ok=0
    fi
    sleep 5
    waited=$((waited + 5))
  done
  echo "bench: pre-flight done after ${waited}s (load ${load:-n/a}/${cores:-n/a}, io stall ${psi:-n/a}%, ok=$ok/3)"
}
preflight

for spec in "mysql84|mysql://root:root@127.0.0.1:34184" "mariadb1011|mysql://root:root@127.0.0.1:34111"; do
  label=${spec%%|*}
  dsn=${spec##*|}
  if [[ ${BENCH_SERVER:-both} != both && ${BENCH_SERVER:-both} != "$label" ]]; then
    continue
  fi
  echo "=== bench $label"
  LAZYWF_TEST_DSN=$dsn BENCH_SERVER=$label \
    cargo test "${prof[@]}" --test bench -- \
    --exact "$BENCH_TEST" --ignored --nocapture --test-threads=1
done

echo "bench: done, raw data in $BENCH_OUT"
ls -l "$BENCH_OUT"
