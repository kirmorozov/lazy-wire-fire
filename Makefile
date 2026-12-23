# Builds and tests share the host with other projects: keep cargo to 4 jobs, unless
# CARGO_BUILD_JOBS in the environment asks for fewer (or more).
CARGO_BUILD_JOBS ?= 4
CARGO := CARGO_BUILD_JOBS=$(CARGO_BUILD_JOBS) cargo
COMPOSE := docker compose -f docker-compose.test.yml
IMAGE ?= lazywf:dev
# Keep in step with the FROM lines of the Dockerfile.
BASE_IMAGES := docker.io/library/rust:1.100.1-slim-bookworm gcr.io/distroless/static-debian12:nonroot

.PHONY: build release test bench test-roaring test-grpc lint servers servers-down test-e2e test-e2e-all test-e2e-search \
	test-e2e-queues test-e2e-pgsrc test-e2e-purge test-chaos test-chaos-all test-matrix test-prerelease coverage coverage-unit coverage-e2e coverage-report \
	docker-smoke docker-e2e image-digests

build:
	$(CARGO) build

release:
	$(CARGO) build --release

# The integer key sets have two backends: the default hash set and roaring bitmaps behind the
# `roaring` feature. The unit tests and the lint run for both; the integration tests run on the
# default.
# The reserved-tables test is a unit test in its own process: set_reserved takes effect once per
# process, and the planner's own unit tests take that call in the lib test binary.
# `--bins` runs the binary's own unit tests (`src/main.rs`): `--lib` does not build them, so
# without that line nothing but the informational coverage job would ever run them. The `roaring`
# feature gates only the lib's key set (`src/intset.rs`) and nothing those tests reach, so
# `test-roaring` needs no twin of the line.
test:
	$(CARGO) test --lib
	$(CARGO) test --bins
	$(CARGO) test --test reserved
	$(MAKE) --no-print-directory test-grpc
	$(MAKE) --no-print-directory test-otel
	$(MAKE) --no-print-directory test-roaring

test-roaring:
	$(CARGO) test --lib --features roaring
	$(CARGO) test --test reserved --features roaring

# The `grpc` kind end to end (tests/grpc_stream.rs): the client the tool ships against a
# hand-rolled h2 server of lazywf's own, in the same process on 127.0.0.1. No servers, no
# containers, no environment variables: it runs with the unit tests, locally and on CI.
test-grpc:
	$(CARGO) test --test grpc_stream

# The off-is-free proof of the OpenTelemetry copy set (tests/otel_off_free.rs): a counting
# allocator says what the instrumented binlog hot path costs while `OTEL_CONFIG_FILE` is unset —
# zero allocations, and provably no provider and no exporter in the process. No servers and no
# DSN: the counting allocator is this process's own, so the zero it asserts is the hot path's cost
# and nothing else's. One thread because the suite writes to its own environment. CI gives the
# suite a named step as well (.github/workflows/ci.yml, the `unit` job), because a suite no step
# names is a proof nobody can point to.
test-otel:
	$(CARGO) test --test otel_off_free -- --test-threads=1

# The lazyview code is a git dependency now (Cargo.toml pins the rev), so `make lint` has no copy
# to check against a lock: what the shared code does is lazyview's CI's business, and this repo's
# gate is that the pinned rev builds, tests and links.
# The panic-site gate goes before the clippy runs: it is the cheap check, so a new
# `unwrap` fails `make lint` in seconds rather than after the two clippy passes, and its
# fixture test proves the gate cannot pass vacuously (scripts/test-check-panic-sites.sh).
# The coverage summary's fixture test runs beside it: the table `make coverage` prints must not
# count an inline `#[cfg(test)]` body as production lines, and scripts/test-coverage-summary.sh is
# what proves that subtraction happens — with the same shipped script, the same exact-numbers-not
# "it went down" style, and the pre-fix row asserted too so it cannot pass vacuously.
# The security summary's self-test runs here too (2026-12-06): its fixtures, yanked
# crates included, then fail on every PR's lint job, not only in the daily security workflow.
lint:
	$(CARGO) fmt --check
	scripts/check-panic-sites.sh
	scripts/test-check-panic-sites.sh
	scripts/test-coverage-summary.sh
	python3 scripts/ci-security-summary.py --self-test
	$(CARGO) clippy --all-targets -- -D warnings
	$(CARGO) clippy --all-targets --features roaring -- -D warnings

servers:
	@set -e; \
	$(SUITE_GUARD); \
	$(COMPOSE) up -d --wait

servers-down:
	@set -e; \
	$(SUITE_GUARD); \
	$(COMPOSE) --profile search --profile varnish --profile matrix --profile prerelease \
	  --profile sqs --profile kinesis --profile amqp --profile pubsub --profile smtp \
	  --profile kafka --profile eventbridge --profile sns --profile pgsrc --profile fences \
	  --profile purge down -v

# The time-to-synced benchmark is opt-in: its tests are ignored during ordinary test runs. The
# runner holds the suite lock while it builds, starts the required services, runs the legs, and
# removes those services again. Output defaults to target/bench; BENCH_OUT overrides it.
bench:
	scripts/bench.sh

# The integration servers and test threads; override them to run against other servers.
E2E_DSN ?= mysql://root:root@127.0.0.1:34184
E2E_DSN_MARIADB ?= mysql://root:root@127.0.0.1:34111
E2E_THREADS ?= 4
# The target services of the default profile a run talks to besides the server under test.
E2E_TARGETS := redis valkey postgres s3

# The suite lock (2026-11-27). `lazywf-test` has fixed container names and fixed host ports, so one
# run of it is a host-wide resource, not a private one: two suites at once collide on a port
# (2026-11-27: `failed to bind host port 127.0.0.1:34432: address already in use`), and the second
# `compose up` recreates the first run's containers under it mid-suite. So every target that brings
# the project up, or runs its tests against it (`coverage-e2e`), holds this lock for its whole body —
# `up`, the tests, the teardown — and it is the same lock `tmp/e2e-shared.sh` takes. It resolves to
# `<main checkout>/tmp/out/lwf-heavy-suite.lock`, read from `git rev-parse --git-common-dir`: one
# file for the host, so a worktree queues on the main checkout's file too (plain $(CURDIR) would hand
# every worktree its own and leave the collision), and on a plain checkout — CI, a tarball, where git
# answers `.git` or nothing — it is that checkout's own `tmp/out`, which the recipe creates. Override
# SUITE_LOCK to put it elsewhere.
# A caller that already holds it must never wait for itself: LWF_HEAVY_HELD=1 — what
# `tmp/e2e-shared.sh` exports to everything it runs from inside its own locked subshell, and what a
# locked recipe exports for its own `$(MAKE)` — or an inherited descriptor open on the lock file that
# `flock -n` answers at once (the same open description, so that descriptor holds it:
# `flock -w N <lock> make ...` hands its child the held fd) both mean held, and the body runs without
# locking, as the script's own guard does and for its same reason (2026-11-25, 2026-11-27: a second
# `flock` on a fresh descriptor waited forever on the caller's lock). On CI it is uncontended: one
# job per runner.
SUITE_DIR := $(shell git rev-parse --path-format=absolute --git-common-dir 2>/dev/null | sed -e 's:/\.git$$::' -e 's:/*$$::')
SUITE_LOCK ?= $(if $(SUITE_DIR),$(SUITE_DIR),$(CURDIR))/tmp/out/lwf-heavy-suite.lock
# The guard, expanded at the head of every locked recipe. It runs in that recipe's own shell because
# the descriptor it locks (9) has to stay open for the length of the body: a helper script would
# release the lock when it exited. The backslashes make it one shell command.
SUITE_GUARD = mkdir -p "$$(dirname "$(SUITE_LOCK)")"; : >"$(SUITE_LOCK)"; \
  held=$${LWF_HEAVY_HELD:-0}; \
  if [ "$$held" != 1 ]; then \
    real=$$(readlink -f "$(SUITE_LOCK)" 2>/dev/null || true); \
    if [ -n "$$real" ]; then \
      for fdp in /proc/$$$$/fd/*; do \
        [ "$$(readlink -f "$$fdp" 2>/dev/null)" = "$$real" ] || continue; \
        n=$$(basename "$$fdp"); \
        if flock -n "$$n" 2>/dev/null; then held=1; break; fi; \
      done; \
    fi; \
  fi; \
  if [ "$$held" != 1 ]; then \
    exec 9>"$(SUITE_LOCK)"; \
    flock -n 9 || { echo "make: another run holds the suite lock; waiting for $(SUITE_LOCK)"; flock 9; }; \
  fi; \
  LWF_HEAVY_HELD=1; export LWF_HEAVY_HELD

# Owner rule (2026-11-16): a test server is a composition for the run, not a container that stays up
# for days. `test-e2e`, `test-e2e-all`, `test-chaos`, `test-chaos-all`, `test-e2e-search`,
# `test-e2e-queues`, `test-e2e-pgsrc` and `test-matrix` (`test-prerelease` delegates to it) each
# bring up exactly the services their own run talks to and remove them again with `rm -sfv` per
# service, so a run leaves no container behind. `rm -sfv` names this run's services and
# leaves the rest alone, where `down` would take the whole `lazywf-test` project away — including the
# standing `make servers` set another session may be using — so dropping everything stays
# `make servers-down`'s job, where an operator asks for it.
# These targets own the compose project `lazywf-test` for the length of a run, so each of them runs
# its whole body under the suite lock, `flock $(SUITE_LOCK)` (the block above): on a shared host the
# users of the project take turns instead of colliding on the fixed ports and recreating each other's
# containers, and a caller that already holds that lock is never made to wait for itself.
# The removal sits in a trap on EXIT, with INT and TERM made to exit through it, so a run that fails
# or is killed cleans up too. KEEP_SERVERS=1 leaves the services to the caller: CI pre-starts its
# services, reads `docker compose logs` after a failed run, and tears the set down itself.
#
# Integration tests against MySQL 8.4 (GTIDs on) and the target services.
test-e2e:
	@set -e; \
	$(SUITE_GUARD); \
	trap '[ -n "$(KEEP_SERVERS)" ] || $(COMPOSE) rm -sfv mysql84 $(E2E_TARGETS) >/dev/null 2>&1 || true' EXIT; \
	trap 'exit 1' INT TERM; \
	$(COMPOSE) up -d --wait mysql84 $(E2E_TARGETS); \
	LAZYWF_TEST_DSN=$(E2E_DSN) $(CARGO) test --test e2e -- --test-threads=$(E2E_THREADS)

# The same tests on both servers of the default set (MySQL 8.4, MariaDB 10.11). Self-contained rather
# than `test-e2e-all: test-e2e`: both runs need the same target services, and the first one's
# teardown would take them away from the second. The MySQL run goes first and a failure of it stops
# the MariaDB run, as before.
#
# Each server's run also covers the UNIT tests that need a live server (2026-11-29). Twelve of them
# build a real `Engine` and skip without `LAZYWF_TEST_DSN` — the fire gate's last-instant read
# (`src/tests/engine_fire_gate_tests.rs`, #228's E-2 proof), the bound on a flush's allocations
# (`engine_flush_alloc_tests.rs`), the `load_docs` chunk (`loaddocs_chunk_tests.rs`), and the four XA
# commit-fence tests (`src/tests/engine.rs`: each names the flavor whose fence arm it observes and
# says so on the other server, and the rollback one runs on both). `make test` and CI's unit job
# have no DSN, so those skips were the only answer they ever gave: on CI every one of them regressed
# silently. They belong to the
# run that has a server, and this is the target CI's integration job runs with both servers up, so
# each server gets the lib tests on its own DSN before its own e2e run — inside the same suite lock,
# and under `set -e`, so each set has to pass. `LAZYWF_TEST_REQUIRE_DSN=1` is what makes it a proof
# rather than another skip: `crate::test_dsn` turns "no DSN" into a failed test under that flag, while
# `make test` (which sets nothing) keeps skipping quietly. A test that skips by choice because the
# server is the other flavor keeps its skip — only a missing DSN fails.
# The four `===` lines name each cargo run for the log and for `scripts/ci-summary.sh`, which prints
# its second word as the run's name (`test-matrix` marks its runs the same way): without them the
# summary's four rows would be indistinguishable, the recipe being silent.
test-e2e-all:
	@set -e; \
	$(SUITE_GUARD); \
	trap '[ -n "$(KEEP_SERVERS)" ] || $(COMPOSE) rm -sfv mysql84 mariadb1011 $(E2E_TARGETS) >/dev/null 2>&1 || true' EXIT; \
	trap 'exit 1' INT TERM; \
	$(COMPOSE) up -d --wait mysql84 mariadb1011 $(E2E_TARGETS); \
	echo "=== mysql84-unit"; \
	LAZYWF_TEST_DSN=$(E2E_DSN) LAZYWF_TEST_REQUIRE_DSN=1 $(CARGO) test --lib; \
	echo "=== mysql84-e2e"; \
	LAZYWF_TEST_DSN=$(E2E_DSN) $(CARGO) test --test e2e -- --test-threads=$(E2E_THREADS); \
	echo "=== mariadb1011-unit"; \
	LAZYWF_TEST_DSN=$(E2E_DSN_MARIADB) LAZYWF_TEST_REQUIRE_DSN=1 $(CARGO) test --lib; \
	echo "=== mariadb1011-e2e"; \
	LAZYWF_TEST_DSN=$(E2E_DSN_MARIADB) $(CARGO) test --test e2e -- --test-threads=$(E2E_THREADS)

# The chaos seeds (tests/chaos.rs): the engine as a child, in-process fault proxies between it
# and the servers, faults gated on observed events. Children plus proxies: two test threads.
# What the run talks to is the server under test and its own children: every target is an
# in-process mock and the proxies are in-process, so this brings up `mysql84` alone — no
# services of $(E2E_TARGETS) — and removes it again on the rule above.
# On a host shared with another heavy suite, serialize against it: two chaos runs at once is
# how engine children get killed and `h1`/`h2` then false-fail — the suite lock the target runs under
# (see SUITE_LOCK above) is what does the serializing.
test-chaos:
	@set -e; \
	$(SUITE_GUARD); \
	trap '[ -n "$(KEEP_SERVERS)" ] || $(COMPOSE) rm -sfv mysql84 >/dev/null 2>&1 || true' EXIT; \
	trap 'exit 1' INT TERM; \
	$(COMPOSE) up -d --wait mysql84; \
	LAZYWF_TEST_DSN=$(E2E_DSN) $(CARGO) test --test chaos -- --test-threads=2

# The same on both servers of the default set. Self-contained rather than `test-chaos-all:
# test-chaos`, as with `test-e2e-all`: the first run's teardown would take MySQL away from the
# second. The MySQL run goes first and a failure of it stops the MariaDB run, as before.
# The two `===` lines name each run for the log and for `scripts/ci-summary.sh`, which prints
# its second word as the run's name (`test-e2e-all` and `test-matrix` mark their runs the same
# way): the recipe is silent, so without them the summary's two rows carry the fallback name and
# the two servers are indistinguishable — .github/workflows/chaos.yml prints that summary.
test-chaos-all:
	@set -e; \
	$(SUITE_GUARD); \
	trap '[ -n "$(KEEP_SERVERS)" ] || $(COMPOSE) rm -sfv mysql84 mariadb1011 >/dev/null 2>&1 || true' EXIT; \
	trap 'exit 1' INT TERM; \
	$(COMPOSE) up -d --wait mysql84 mariadb1011; \
	echo "=== mysql84-chaos"; \
	LAZYWF_TEST_DSN=$(E2E_DSN) $(CARGO) test --test chaos -- --test-threads=2; \
	echo "=== mariadb1011-chaos"; \
	LAZYWF_TEST_DSN=$(E2E_DSN_MARIADB) $(CARGO) test --test chaos -- --test-threads=2

# The search re-sync against OpenSearch 2.19, Elasticsearch 7.17 and 8.17 (compose profile
# `search`), one engine at a time: three JVMs at once do not fit on a shared host. MySQL 8.4 comes up
# with the first engine (the re-sync reads its tables) and every engine goes away as soon as its own
# run is over, so only one JVM is up at a time still; the trap covers a run that dies halfway.
E2E_DB := LAZYWF_TEST_DSN=$(E2E_DSN)
test-e2e-search:
	@set -e; \
	$(SUITE_GUARD); \
	trap '[ -n "$(KEEP_SERVERS)" ] || $(COMPOSE) --profile search rm -sfv mysql84 opensearch es7 es8 >/dev/null 2>&1 || true' EXIT; \
	trap 'exit 1' INT TERM; \
	$(COMPOSE) --profile search up -d --wait mysql84 opensearch; \
	$(E2E_DB) LAZYWF_TEST_OPENSEARCH=http://127.0.0.1:34200 $(CARGO) test --test e2e search_opensearch; \
	$(COMPOSE) --profile search rm -sfv opensearch; \
	$(COMPOSE) --profile search up -d --wait es7; \
	$(E2E_DB) LAZYWF_TEST_ES7=http://127.0.0.1:34207 $(CARGO) test --test e2e search_elasticsearch7; \
	$(COMPOSE) --profile search rm -sfv es7; \
	$(COMPOSE) --profile search up -d --wait es8; \
	mkdir -p tmp/out && docker cp lazywf-test-es8-1:/usr/share/elasticsearch/config/certs/http_ca.crt tmp/out/es8-ca.crt; \
	$(E2E_DB) LAZYWF_TEST_ES8=https://127.0.0.1:34202 LAZYWF_TEST_ES8_CA=$(CURDIR)/tmp/out/es8-ca.crt $(CARGO) test --test e2e search_elasticsearch8

# The queue kinds against their emulators (sqs: ElasticMQ, kinesis: kinesis-mock, amqp:
# RabbitMQ, pubsub: Google's emulator, smtp: Mailpit, kafka: a Redpanda single node, eventbridge
# and sns: moto; compose profiles of the same names). The seven services are small enough to run
# together on the host, with MySQL 8.4 and the S3 and Redis targets the e2e suite and the
# log_secrets binary need next to them (they used to be left to a standing `make servers`); the
# tests are run per kind with their env vars, and the services are removed even when a test fails.
# The kafka tests run one at a time (the restart one stops the shared broker). The log_secrets
# binary runs against the emulators too (the same vars; its lambda flow needs none of them).
# The runs themselves are QUEUE_RUNS below: `coverage-e2e` expands the same list instrumented.
QUEUE_PROFILES := --profile sqs --profile kinesis --profile amqp --profile pubsub --profile smtp \
  --profile kafka --profile eventbridge --profile sns
QUEUE_SERVICES := elasticmq kinesis-mock rabbitmq pubsub-emulator mailpit kafka moto
QUEUE_SERVERS := mysql84 s3 redis $(QUEUE_SERVICES)
# Every var at once: what the `log_secrets` binary gates its queue flows on (each flow reads its own
# var and its lambda flow needs none), so one run of it covers the redaction path of every kind.
QUEUE_ENV := LAZYWF_TEST_SQS=http://127.0.0.1:34561 LAZYWF_TEST_KINESIS=http://127.0.0.1:34562 \
  LAZYWF_TEST_AMQP=127.0.0.1:34560 LAZYWF_TEST_PUBSUB=http://127.0.0.1:34563 \
  LAZYWF_TEST_RABBITMQ_STREAM=127.0.0.1:34572 LAZYWF_TEST_SMTP=127.0.0.1:34565 \
  LAZYWF_TEST_EVENTBRIDGE=http://127.0.0.1:34569 LAZYWF_TEST_SNS=http://127.0.0.1:34569 \
  LAZYWF_TEST_KAFKA=127.0.0.1:34564 LAZYWF_TEST_KAFKA_ADMIN=http://127.0.0.1:34567 \
  LAZYWF_TEST_SERVICEBUS=127.0.0.1:34610
# The queue kinds' runs as one shell snippet, which both `test-e2e-queues` and `coverage-e2e` expand:
# the kinds, their name filters, their env vars and their thread counts are then one list and cannot
# drift apart, so the coverage job measures exactly what the queues job runs. `$(1)` is the run
# command: `$(CARGO) test`, or `$(COV_ENV) $(CARGO) llvm-cov test --no-report`, which writes the same
# profile data — the `test` subcommand, not the bare `cargo llvm-cov`, because 0.9.1 reads the first
# positional of the bare form as its own subcommand and answers a name filter with "unrecognized
# subcommand sqs_"; filtering is what the subcommand adds. Each kind goes on its own and every run is
# `|| rc=1`: an emulator that flakes costs that kind's tests, not the other nine kinds' and not the
# report. `LAZYWF_TEST_REQUIRE_QUEUES=1` is what makes these runs a proof rather than a wall of
# skips (the pass-by-skip of #256): `tests/common/queues.rs` turns a missing `LAZYWF_TEST_<KIND>`
# into a failed test under that flag — a run whose emulator is not up stops with the kind named as
# a failure — while a plain `make test-e2e`, which sets neither, keeps skipping the queue tests
# quietly.
QUEUE_RUNS = \
  $(E2E_DB) LAZYWF_TEST_REQUIRE_QUEUES=1 LAZYWF_TEST_SQS=http://127.0.0.1:34561 $(1) --test e2e sqs_ || rc=1; \
  $(E2E_DB) LAZYWF_TEST_REQUIRE_QUEUES=1 LAZYWF_TEST_KINESIS=http://127.0.0.1:34562 $(1) --test e2e kinesis_ || rc=1; \
  $(E2E_DB) LAZYWF_TEST_REQUIRE_QUEUES=1 LAZYWF_TEST_AMQP=127.0.0.1:34560 $(1) --test e2e amqp_ || rc=1; \
  $(E2E_DB) LAZYWF_TEST_REQUIRE_QUEUES=1 LAZYWF_TEST_SERVICEBUS=127.0.0.1:34610 $(1) --test e2e servicebus_ -- --test-threads=1 || rc=1; \
  $(E2E_DB) LAZYWF_TEST_REQUIRE_QUEUES=1 LAZYWF_TEST_RABBITMQ_STREAM=127.0.0.1:34572 LAZYWF_TEST_AMQP=127.0.0.1:34560 $(1) --test e2e rabbitmq_stream_ || rc=1; \
  $(E2E_DB) LAZYWF_TEST_REQUIRE_QUEUES=1 LAZYWF_TEST_PUBSUB=http://127.0.0.1:34563 $(1) --test e2e pubsub_ || rc=1; \
  $(E2E_DB) LAZYWF_TEST_REQUIRE_QUEUES=1 LAZYWF_TEST_SMTP=127.0.0.1:34565 $(1) --test e2e smtp_ || rc=1; \
  $(E2E_DB) LAZYWF_TEST_REQUIRE_QUEUES=1 LAZYWF_TEST_KAFKA=127.0.0.1:34564 $(1) --test e2e kafka_ -- --test-threads=1 || rc=1; \
  $(E2E_DB) LAZYWF_TEST_REQUIRE_QUEUES=1 LAZYWF_TEST_EVENTBRIDGE=http://127.0.0.1:34569 $(1) --test e2e eventbridge_ || rc=1; \
  $(E2E_DB) LAZYWF_TEST_REQUIRE_QUEUES=1 LAZYWF_TEST_SNS=http://127.0.0.1:34569 $(1) --test e2e sns_ || rc=1; \
  $(E2E_DB) LAZYWF_TEST_REQUIRE_QUEUES=1 $(QUEUE_ENV) $(1) --test log_secrets -- --test-threads=$(E2E_THREADS) || rc=1;
test-e2e-queues:
	@set -e; rc=0; \
	$(SUITE_GUARD); \
	trap '[ -n "$(KEEP_SERVERS)" ] || $(COMPOSE) $(QUEUE_PROFILES) rm -sfv $(QUEUE_SERVERS) >/dev/null 2>&1 || true' EXIT; \
	trap 'exit 1' INT TERM; \
	$(COMPOSE) $(QUEUE_PROFILES) up -d --wait $(QUEUE_SERVERS); \
	$(call QUEUE_RUNS,$(CARGO) test) \
	exit $$rc

# The pgoutput source tests against the `pgsrc` compose service (a PostgreSQL with
# wal_level=logical, the same image as the sink). Opt-in like the queue kinds: the engine cannot
# read a PG source yet (issue #57 — lazyview leads the integration and lazywf copies the reader),
# so this joins neither test-e2e, test-e2e-all nor the default matrix until the engine PR lands;
# CI runs it as the advisory `postgres-src` job. The tests gate on LAZYWF_TEST_PG (absent: they
# skip) and drive the publisher through SQL only — the replication-protocol client is not here.
E2E_PG_DSN ?= host=127.0.0.1 port=34532 user=lwfsrc password=lwfsrcpw dbname=lwfsrc
test-e2e-pgsrc:
	@set -e; \
	$(SUITE_GUARD); \
	trap '[ -n "$(KEEP_SERVERS)" ] || $(COMPOSE) --profile pgsrc rm -sfv pgsrc >/dev/null 2>&1 || true' EXIT; \
	trap 'exit 1' INT TERM; \
	$(COMPOSE) --profile pgsrc up -d --wait pgsrc; \
	LAZYWF_TEST_PG=1 LAZYWF_TEST_PG_DSN="$(E2E_PG_DSN)" $(CARGO) test --test e2e pg_ -- --test-threads=$(E2E_THREADS)

# The purged-binlog reset paths (#319) against the `mysql84purge` compose service: a MySQL 8.4
# of the tests' own, because these tests run real `PURGE BINARY LOGS` statements and no shared server
# may lose a file another session's engine is reading. Opt-in like the queue kinds and `pgsrc`: the
# tests gate on LAZYWF_TEST_PURGE (absent: they skip and say why), they carry their own DSN (they
# never touch the default set's MySQL), and this joins neither test-e2e nor the matrix — the purge
# is an act on a server, not a setting, so the server exists for the run alone. The filter is the
# tests' prefix, not `purge_`: that would also take `sqs_reset_once_purge_queue_step_empties_the_queue`,
# a test of the shared servers, which this target deliberately does not start.
E2E_PURGE_DSN ?= mysql://root:root@127.0.0.1:34140
test-e2e-purge:
	@set -e; \
	$(SUITE_GUARD); \
	trap '[ -n "$(KEEP_SERVERS)" ] || $(COMPOSE) --profile purge rm -sfv mysql84purge >/dev/null 2>&1 || true' EXIT; \
	trap 'exit 1' INT TERM; \
	$(COMPOSE) --profile purge up -d --wait mysql84purge; \
	LAZYWF_TEST_PURGE=1 LAZYWF_TEST_PURGE_DSN="$(E2E_PURGE_DSN)" $(CARGO) test --test e2e purged_binlog_ -- --test-threads=$(E2E_THREADS)

# The integration tests on every other required line (README "Supported servers"), one server
# at a time (service:port; the target services of $(E2E_TARGETS) come up with the run and go with it).
# MariaDB 10.6 goes after 2026-12-31, when RDS for MariaDB 10.6 standard support ends.
# A server that fails its run is removed too: the test line's own `||` does it before exiting, and
# the trap covers a failure of the `up` itself (it removes every server of $(MATRIX), which compose
# answers with an empty removal for the ones already gone).
MATRIX := mysql80:34180 mysql97:34197 mysql2610:34210 percona84:34284 percona97:34297 \
	mariadb106:34106 mariadb114:34114 mariadb114short:34113 mariadb118:34118 mariadb123:34123 \
	mariadb130:34130 mariadb131:34131
# The same list as service names, for the trap (derived, so overriding MATRIX cannot drift them).
MATRIX_SERVICES := $(foreach sp,$(MATRIX),$(firstword $(subst :, ,$(sp))))
test-matrix:
	@set -e; \
	$(SUITE_GUARD); \
	trap '[ -n "$(KEEP_SERVERS)" ] || $(COMPOSE) --profile matrix --profile prerelease rm -sfv $(MATRIX_SERVICES) $(E2E_TARGETS) >/dev/null 2>&1 || true' EXIT; \
	trap 'exit 1' INT TERM; \
	$(COMPOSE) up -d --wait $(E2E_TARGETS); \
	for sp in $(MATRIX); do s=$${sp%%:*}; p=$${sp##*:}; \
	  case $$s in mariadb114short) exp=1;; *) exp=0;; esac; \
	  echo "=== $$s"; $(COMPOSE) --profile matrix --profile prerelease up -d --wait $$s; \
	  LAZYWF_TEST_DSN=mysql://root:root@127.0.0.1:$$p LAZYWF_TEST_EXPECT_SHORT_IMAGES=$$exp $(CARGO) test --test e2e -- --test-threads=4 || { [ -n "$(KEEP_SERVERS)" ] || $(COMPOSE) --profile matrix --profile prerelease rm -sfv $$s; exit 1; }; \
	  [ -n "$(KEEP_SERVERS)" ] || $(COMPOSE) --profile matrix --profile prerelease rm -sfv $$s; done

# The advisory pre-releases (the MariaDB 13.2.1-rc): the same, never required. It takes no lock of
# its own: its body is only `make test-matrix`, which holds the suite lock for its whole run.
PRERELEASE := mariadb132-pre:34132
test-prerelease:
	@$(MAKE) --no-print-directory test-matrix MATRIX="$(PRERELEASE)"

# Test coverage, informational (not a gate): the unit tests and, on the e2e side, every suite that
# talks to a server — the e2e suite, the queue kinds against their emulators, grpc_stream, reserved
# and log_secrets — under one instrumented build with cargo-llvm-cov, pinned to 0.9.1. The runs go
# --no-report and accumulate their profile data in one place; coverage-report turns it into one lcov
# file, one HTML report (tmp/coverage/) and the summary table (scripts/coverage-summary.py).
# A run that fails costs its own coverage and the exit status, never the report: make runs the three
# targets with -k, so the table is printed whatever happened.
# CI installs the published 0.9.1 prebuilt binary (checksum verified); locally:
# cargo install cargo-llvm-cov --version 0.9.1. CARGO_PROFILE_*_DEBUG=0: an instrumented build
# with debug info does not fit a shared host; the coverage data is unaffected.
# The private instrumented dir (COV-3, the #256 follow-up). cargo-llvm-cov 0.9.1 puts the whole
# instrumented build and every `*.profraw` under `<cargo_target_dir>/llvm-cov-target` and merges
# whatever `*.profraw` it finds there (src/report.rs `merge_profraw`; 0.9.1 has no reset — nothing
# ever deletes them). On this host every worktree exports the same CARGO_TARGET_DIR, so one
# checkout's report read every other worktree's instrumented builds too — other branches' files,
# which scripts/coverage-summary.py then aborted on ("no source for …"), or silently counted as own
# code when the same relative path exists in both trees. CI has one tree per runner and never saw
# the collision, but its restored cache could carry another run's profile data the same way. The
# tool's switch for this is CARGO_LLVM_COV_TARGET_DIR (0.9.1 reads it from the environment; its
# --help has no flag for it, and `show-env` printing the plain target dir is a display quirk —
# upstream issue #468), so runs and report now share this checkout's own tmp/: a report only ever
# sees this tree's binaries. Override COV_TARGET_DIR to put it elsewhere.
COV_TARGET_DIR ?= $(CURDIR)/tmp/llvm-cov-target
COV_ENV := CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_LLVM_COV_TARGET_DIR=$(COV_TARGET_DIR)
# Two jobs for the instrumented build: it peaks in memory where the default 4 does not fit a
# shared host (or a 16 GiB runner) with debug info; CARGO_PROFILE_*_DEBUG=0 is what lets it fit.
# An explicit CARGO_BUILD_JOBS still wins over the 2, from the environment or the command line.
COVERAGE_JOBS := $(if $(filter environment command line,$(origin CARGO_BUILD_JOBS)),$(CARGO_BUILD_JOBS),2)
coverage-unit coverage-e2e coverage-report: CARGO := CARGO_BUILD_JOBS=$(COVERAGE_JOBS) cargo

coverage-unit:
	$(COV_ENV) $(CARGO) llvm-cov --no-report --lib --bins

# What the e2e side measures, all of it inside the suite lock and all of it into one profile data:
# the whole e2e suite (MySQL 8.4 and the targets of $(E2E_TARGETS)), then the suites a plain run left
# out — which is where the queue kinds and the grpc client understated themselves by 20 to 50 points
# each (the coverage audit of 2026-11-29, §1 and §5 item 9). Those are the two in-process suites no
# other run pairs with a server (`grpc_stream`, `reserved`) and the per-kind queue runs of
# `test-e2e-queues`, shared as QUEUE_RUNS so the coverage job measures exactly what that job runs.
# Every run is `|| rc=1` and the whole job gates nothing: one emulator that will not start, or one
# kind that flakes, costs that kind's coverage and the exit status — not the other runs, not the
# report. The three runs that need no emulator go first, so a failed `up` cannot cost their data and
# the emulators are up only while they are used. The step brings the server and targets it runs
# against up itself (against a standing set, `up -d --wait` is a no-op; CI's `make servers` and the
# operator's are that set) and removes exactly the eight emulators it added, never the standing set —
# dropping that stays `make servers-down`'s job. KEEP_SERVERS=1 leaves the emulators to the caller.
coverage-e2e:
	@set -e; rc=0; \
	$(SUITE_GUARD); \
	trap '[ -n "$(KEEP_SERVERS)" ] || $(COMPOSE) $(QUEUE_PROFILES) rm -sfv $(QUEUE_SERVICES) >/dev/null 2>&1 || true' EXIT; \
	trap 'exit 1' INT TERM; \
	$(COMPOSE) up -d --wait mysql84 $(E2E_TARGETS); \
	$(E2E_DB) $(COV_ENV) $(CARGO) llvm-cov --no-report --test e2e -- --test-threads=$(E2E_THREADS) || rc=1; \
	$(COV_ENV) $(CARGO) llvm-cov --no-report --test grpc_stream || rc=1; \
	$(COV_ENV) $(CARGO) llvm-cov --no-report --test reserved || rc=1; \
	$(COMPOSE) $(QUEUE_PROFILES) up -d --wait $(QUEUE_SERVICES); \
	$(call QUEUE_RUNS,$(COV_ENV) $(CARGO) llvm-cov test --no-report) \
	exit $$rc

coverage-report:
	@mkdir -p tmp/coverage
	$(COV_ENV) $(CARGO) llvm-cov report --lcov --output-path tmp/coverage/cov.lcov
	# (report --html writes into <dir>/html)
	$(COV_ENV) $(CARGO) llvm-cov report --html --output-dir tmp/coverage
	$(COV_ENV) $(CARGO) llvm-cov report --json --output-path tmp/coverage/cov.json
	@python3 scripts/coverage-summary.py tmp/coverage/cov.json \
	  | tee tmp/coverage/summary.md

# The version guard is a POSIX test, not `[[ ]]`: make hands a recipe to /bin/sh, and on a Debian
# runner that is dash, where `[[` is not a builtin — the guard printed "[[: not found", took the
# false branch and let a run without cargo-llvm-cov start anyway.
coverage:
	@v=$$(cargo llvm-cov --version 2>/dev/null | awk '{print $$2}'); \
	if [ -z "$$v" ]; then \
	  echo "cargo-llvm-cov not found: cargo install cargo-llvm-cov --version 0.9.1 (CI uses the 0.9.1 prebuilt)" >&2; exit 1; \
	fi; \
	if [ "$$v" != 0.9.1 ]; then echo "note: cargo-llvm-cov $$v found, CI pins the 0.9.1 prebuilt" >&2; fi
	@rc=0; $(MAKE) --no-print-directory -k coverage-unit coverage-e2e coverage-report || rc=1; \
	  if [ $$rc != 0 ]; then echo "coverage: a suite failed; the job is informational, it gates nothing" >&2; fi; \
	  exit $$rc

# A loaded image, checked without a shell inside it: version, exit 2 without configuration,
# user, entrypoint, health check, no shell. CI runs it on both platforms of every build.
docker-smoke: SHELL := bash
docker-smoke:
	@v=$$(docker run --rm "$(IMAGE)" --version); echo "version: $$v"; \
	  [[ $$v =~ ^lazywf\ [0-9]+\.[0-9]+\.[0-9]+ ]]
	@rc=0; docker run --rm "$(IMAGE)" >/dev/null 2>&1 || rc=$$?; \
	  if [[ $$rc -ne 2 ]]; then echo "expected exit 2 (configuration error) without env, got $$rc" >&2; exit 1; fi; \
	  echo "no-config exit code: $$rc (ok)"
	@cfg=$$(docker image inspect "$(IMAGE)" --format '{{.Config.User}} {{json .Config.Entrypoint}}'); echo "user/entrypoint: $$cfg"; \
	  [[ $$cfg == '65532:65532 ["/lazywf"]' ]]
	@hc=$$(docker image inspect "$(IMAGE)" --format '{{json .Config.Healthcheck.Test}}'); echo "healthcheck: $$hc"; \
	  [[ $$hc == '["CMD","/lazywf","healthcheck"]' ]]
	@for sh in /bin/sh /bin/bash /busybox/sh sh; do \
	  if docker run --rm --entrypoint "$$sh" "$(IMAGE)" -c true >/dev/null 2>&1; then echo "image has a shell: $$sh" >&2; exit 1; fi; \
	done; echo "no shell in the image (ok)"

# The image against the compose MySQL 8.4 and Redis: ready, healthy, uid 65532, a row fires a
# Redis SET, exit 0 on SIGTERM.
docker-e2e:
	@set -e; \
	$(SUITE_GUARD); \
	scripts/docker-e2e.sh "$(IMAGE)"

# The current multi-arch index digests, to refresh the pins in the Dockerfile.
image-digests:
	@for ref in $(BASE_IMAGES); do \
	  printf '%-50s ' "$$ref"; docker buildx imagetools inspect "$$ref" --format '{{json .Manifest.Digest}}'; echo; \
	done
