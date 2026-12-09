# Committing

House rules for commits, branches and pull requests on this repository.

## Commit messages

- One line: an area prefix, a colon, and a short summary in the repo's voice
  (plain statement or imperative). Examples from the log:
  `deps: depend on the lazyview crate (git, 15bfb54) instead of vendored copies`,
  `engine: a re-enabled rule replays what it missed instead of resetting`,
  `test servers: the pins follow lazyview — MariaDB 13.1.2 blocks, 13.2.1-rc is advisory`.
- The area is the part of the tool the change touches: `engine`, `binlog`,
  `deps`, `ci`, `docs`, `test servers`.
- No co-author lines and no "generated with" lines.

## Branches and pull requests

- One branch and one pull request per change, cut from the tip of `main`.
- The pull request is merged only when CI (`.github/workflows/ci.yml`) is
  green: lint, unit tests, the integration default set (MySQL 8.4 and
  MariaDB 10.11 with the targets), the full server matrix, search and the
  image jobs. Advisory pre-release matrix entries are (`continue-on-error`)
  and never block; the only one now is MariaDB 13.2.1-rc. The MariaDB 12.3.4
  (LTS) and 13.1.2 (GA) lines block: both came off hold in #268, and 12.3.4
  moved to its tag in #272. The pins live in `docker-compose.test.yml`, the
  tiers in `.github/workflows/ci.yml`.
- Merge by squashing, so `main` stays a linear history of one commit per
  change, and delete the branch afterwards. The squash message is a pointer:
  subject `<the PR title> (#<n>)`, body `Squash-merged PR #<n>.` — not the
  branch's commit message, not the PR body (lazyview practice, 2026-11-27).
- Before merging a code pull request (anything outside `docs/` and
  `README.md`) whose head does not already hold main's tip, the keeper
  merges it with `origin/main` in a scratch worktree (under `tmp/`, never
  pushed, removed after) and runs `make lint` on the combined tree; it
  merges only when that passes, and reports a failure to lwf-super and the
  author. Nobody merges main into a PR branch of its own unless it actually
  conflicts (owner rule).

## Hand-offs from workers

- The author of a change works on its own branch, cut from the tip of
  `main`: one commit per change, with a message per this file. The author
  pushes the branch, opens a draft pull request, runs its CI until green,
  and only then marks it ready to merge (`gh pr ready`). The keeper never
  writes a commit for the author's change.
- The git keeper squash-merges the pull requests that are ready, green and
  mergeable, in a merge pass over the open pull requests. Squash merging
  does not need the branch to be up to date, so nobody rebases for the
  merge.
- The merge pass is also gated by review: it merges a pull request only
  when lwf-super has approved its current head commit — one approval file
  per reviewed commit (`tmp/out/lwf-super/approvals/<pr>-<sha>`, written by
  `tmp/lwf-super/approve.sh`, the team's coordination tooling under `tmp/`).
  A push after the review moves the head, so the pull request waits for a
  new approval; authors do not treat "ready" as approved.
- A pull request that conflicts with `main` may be refreshed by the keeper
  itself when the conflict is simple: both sides' changes stay exactly as
  written and the resolution only puts them together — entries both sides
  added to the same list, enum, match, dependency section or import block,
  or edits on neighbouring lines (`tmp/git-keeper/refresh-pr.sh <n>`, the
  keeper's tooling under `tmp/`). Anything else goes back to its author as
  "needs refresh": the same lines changed differently, logic or a test that
  would have to change, or any doubt. The author then
  rebases onto the new `main`, force-pushes its own branch and gets its CI
  green again. A refresh changes the head, so the author fetches and resets
  its worktree to the new head before more work, and lwf-super reviews the
  resolution.

## Checks before a commit

- `make lint` — `cargo fmt --check`, the panic-site gate and the summary
  scripts' self-tests, and `clippy -D warnings` for the default and the
  `roaring` features.
- `make test` — the unit tests.
- `make test-e2e` — when the engine changed: start the test servers first
  (`make servers`), then the integration suite against MySQL 8.4;
  `make test-e2e-all` covers the default pair, MySQL 8.4 and MariaDB 10.11.
- Keep `Cargo.lock` in step with `Cargo.toml`: CI runs `cargo fetch --locked`
  and fails on drift.

## The lazyview dependency

The shared code — the binlog reader, the source seam (GTID sets, percona),
the dedup core, both SQL planners, the catalog, the datum, the commit fence,
the integer key set and the tracing seam — is the
[lazyview](https://github.com/kirmorozov/lazyview) crate: a git dependency
pinned to one rev in `Cargo.toml` (the crate switch, #301). The copied files,
their lock and `scripts/sync-lazyview.sh` are gone; nothing of the shared
code is vendored, patched, forked or edited in this repo:

- a fix to shared code lands in lazyview first;
- this repo takes a lazyview change by bumping the rev, in one commit:
  - change both `rev =` lines in `Cargo.toml` together — the
    `[dependencies]` entry and the `[dev-dependencies]` entry, which is the
    same dependency with only lazyview's `testkit` feature added;
  - to a commit on lazyview's `main`, never to a pull-request head: a head
    ref can be force-pushed or deleted, `main` cannot;
  - `cargo` moves `Cargo.lock` with it; the lock's diff must move exactly one
    package — `lazyview` (its `source` and the git hash in it). Anything else
    in the diff is a different change: its own commit, its own review;
  - the commit's subject is `deps: bump lazyview to <short sha>`;
  - before the branch is pushed, `make lint && make test` must pass against
    the new rev: they are what prove the pinned rev builds and passes here.
- when the bump moves code in the shared modules, not just the pinned hash,
  the pull-request body carries the full proof set a code change's body
  shows — the local runs with their results (`cargo check --all-targets`,
  `make lint`, `make test`, `make test-roaring`, `make test-e2e-all` on the
  default server pair, `make test-chaos-all`) and the CI status, as #301's
  body does;
- the `lazyview rev (advisory)` job in `ci.yml` (schedule and
  `workflow_dispatch`, `continue-on-error`) reports how far the pinned rev
  sits behind lazyview's `main`: being behind is information, not a failure —
  a pinned rev that compiles, lints and passes here is proven.

## Dependabot

Dependabot opens weekly bumps (`.github/dependabot.yml`): workflow actions
(grouped, `ci` prefix), cargo minor/patch updates (`deps`), the Dockerfile
base images pinned by digest (`docker`) — bumping the rust image also means
bumping `RUST_TOOLCHAIN` in `ci.yml` — and the test servers' patch builds
(`test`).

- Squash-merge a dependabot pull request when its CI is green, with the
  subject Bump <what> from <old> to <new> and no area prefix, as in the log.
- The crates the shared code needs are the dependency's, not this
  manifest's: `roaring`, `sqlparser`, `foldhash` and the OpenTelemetry set
  enter the tree through `lazyview` (#301), so they move when the rev bumps,
  with the bump's proofs. `deps` bumps therefore cover only the crates
  `Cargo.toml` itself declares.

## Releases

- A release is a `vX.Y.Z` tag on `main`. The binary's `--version` must report
  the tag's number (CI checks it), so bump the version in `Cargo.toml` before
  tagging.
- On the tag, `ci.yml` runs and then `publish-image.yml` assembles the
  multi-arch image, attaches provenance and an SBOM, pushes
  `ghcr.io/kirmorozov/lazy-wire-fire` and verifies the result.
- The GitHub release notes say what changed, the image digest, and which
  server lines were tested.

## Documentation

README.md and the rest of ./docs are edited by the documentation keeper and
committed by the git keeper.
