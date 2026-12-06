#!/usr/bin/env bash
# Run a command while holding lazywf's host-wide suite lock (FLAKE-17, the #276 follow-up: the
# compose project `lazywf-test` has fixed container names and fixed host ports, so whoever brings
# its services up or removes them owns a host-wide resource — an unlocked `compose up` recreates
# the containers a running suite is talking to, seen 2026-12-05 mid-suite on the MySQL 8.4 line).
#
# This is the same lock the Makefile's SUITE_GUARD and tmp/e2e-shared.sh take, resolved the same
# way: <main checkout>/tmp/out/lwf-heavy-suite.lock, read from `git rev-parse --git-common-dir` so
# every worktree queues on the main checkout's file (override with SUITE_LOCK). "Held already"
# means what it means to the Makefile guard — LWF_HEAVY_HELD=1, or an inherited descriptor open on
# the lock file that `flock -n` answers at once — and then the command runs at once: a caller that
# already holds the lock never waits for itself (2026-11-25, 2026-11-27). Otherwise this waits for
# the lock (with a notice, as the guard does) and then runs the command with LWF_HEAVY_HELD=1
# exported, so anything it runs (a make target, e2e-shared.sh) sees the lock as held.
#
# The Makefile does not call this script: its guard must open the descriptor in the recipe's own
# shell and keep it open for the whole body — a helper script that exits would release it (see the
# SUITE_GUARD comment). The two implement the same semantics on purpose; keep them in step.
set -euo pipefail

if [[ $# -eq 0 ]]; then
  echo "usage: suite-lock.sh <command> [args...]" >&2
  exit 2
fi

dir=$(git rev-parse --path-format=absolute --git-common-dir 2>/dev/null | sed -e 's:/\.git$::' -e 's:/*$::')
lock=${SUITE_LOCK:-${dir:-$PWD}/tmp/out/lwf-heavy-suite.lock}
mkdir -p "$(dirname "$lock")"; : >"$lock"

held=${LWF_HEAVY_HELD:-0}
if [[ $held != 1 ]]; then
  real=$(readlink -f "$lock" 2>/dev/null || true)
  if [[ -n $real ]]; then
    for fdp in /proc/$$/fd/*; do
      [[ $(readlink -f "$fdp" 2>/dev/null) == "$real" ]] || continue
      n=${fdp##*/}
      # `flock -n` on the caller's own open description succeeds at once only when it holds it.
      if flock -n "$n" 2>/dev/null; then held=1; break; fi
    done
  fi
fi
if [[ $held != 1 ]]; then
  exec 9>"$lock"
  flock -n 9 || { echo "suite-lock: another run holds the suite lock; waiting for $lock" >&2; flock 9; }
fi
export LWF_HEAVY_HELD=1
exec "$@"
