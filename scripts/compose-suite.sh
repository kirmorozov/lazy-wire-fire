#!/usr/bin/env bash
# The locked entry point for `docker compose` on the test project (FLAKE-17, the #276 follow-up).
# The project `lazywf-test` of docker-compose.test.yml has fixed container names and fixed host
# ports, so any `up`/`rm`/`down` against it is a host-wide act: an unlocked one recreates the
# containers a running suite is talking to (seen 2026-12-05 mid-suite on the MySQL 8.4 line). The
# Makefile's test targets already hold the suite lock for their whole body; this script is what an
# ad-hoc command (the ones docker-compose.test.yml's header shows) must go through instead of
# plain `docker compose`: it takes the same lock — waits on it, or continues at once if the caller
# already holds it — and then runs docker compose on this file with your arguments.
#
#   scripts/compose-suite.sh --profile eventbridge --profile sns up -d --wait moto
#   scripts/compose-suite.sh --profile search up -d --wait opensearch
#
# Read-only compose verbs (`ps`, `logs`, `config`, `exec`) take the lock too: they cannot recreate
# anything, but waiting seconds behind a suite is a fair price for one rule with no exceptions.
# Never wrap tmp/e2e-shared.sh (or a make test target) in this script or in a flock of your own:
# they take the lock themselves (2026-11-25, 2026-11-27).
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(git -C "$here" rev-parse --show-toplevel 2>/dev/null || echo "$(dirname "$here")")
exec "$here/suite-lock.sh" docker compose -f "$root/docker-compose.test.yml" "$@"
