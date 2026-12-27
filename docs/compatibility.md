# Compatibility

What a release of lazywf may change without calling itself a new major version. The list below is
the tool's **public surface**: what an operator or an integration writes, reads or depends on.
Anything on it is a promise; anything not on it is the tool's own business.

It is its own file on purpose. [reference.md](reference.md) says what the tool *does*, section by
section; this file answers a different question — which of those shapes are frozen — and it is read
at upgrade time by the same person reading [deployment.md](deployment.md), so it belongs beside
that and not in the middle of the behaviour reference.

## The public surface

| surface | what is promised | where it is defined |
|---|---|---|
| the environment | the `LAZYWF_*` names and the values each accepts, and `RUST_LOG`, `NO_COLOR` and the standard `OTEL_CONFIG_FILE`: `LAZYWF_DSN`, `LAZYWF_HOST` / `_PORT` / `_USER` / `_PASSWORD` / `_DATABASE`, `LAZYWF_BINLOG_DSN` / `_USER` / `_PASSWORD`, `LAZYWF_QUERY_DSN` / `_USER` / `_PASSWORD`, `LAZYWF_TLS`, `LAZYWF_TLS_CA`, `LAZYWF_INSTANCE`, `LAZYWF_SERVER_ID`, `LAZYWF_HEALTH_ADDR`, `LAZYWF_HEALTH_TOKEN`, `LAZYWF_HEALTH_TOKEN_FILE`, `LAZYWF_METRICS_ADDR`, `LAZYWF_HEARTBEAT_MS`, `LAZYWF_NET_WRITE_TIMEOUT_MS`, `LAZYWF_VISIBILITY_DELAY_MS`, `LAZYWF_PENDING_BUDGET`, `LAZYWF_POOL_SIZE`, `LAZYWF_SEND_CONCURRENCY`, `LAZYWF_STATUS_MS`, `LAZYWF_CONFIG_POLL_MS`, `LAZYWF_MAX_BACKOFF_MS`, `LAZYWF_STOP_GRACE_MS`, `LAZYWF_SECRET_DIRS`, `LAZYWF_ALLOWED_HOSTS`, `LAZYWF_LOG_FORMAT` | [Configuration](../README.md#configuration). Removing or renaming one, changing what a value means, or moving a default that changes behaviour is breaking; adding one whose absence keeps today's behaviour is not. `LAZYWF_STATUS_TOKEN` is the precedent for a rename: the name is not read at all, no alias and no fallback, which is exactly why the 0.3.0 write-up names the consequence for a run that still sets only it ([Upgrading to 0.3.0](../README.md#upgrading-to-030)). `OTEL_CONFIG_FILE` is not this tool's name but the OpenTelemetry specification's, and it is read as the specification's — the one variable that both switches tracing and carries its whole declarative configuration, the standard `OTEL_*` names reaching it only through that file's own `${…}` substitution ([Telemetry](reference.md#telemetry)) |
| the configuration keys — what an operator writes | the columns of `lazy_wire_fire_target`, `_rule` and `_trigger` and everything in them: `kind` and its names, `endpoints`, `tls`, `timeout_ms`, `expect`, `vars` (including which fields must be a reference, and since 0.4.0 the grammar of a reference: a value of the `env` or the `file` scheme is a URL — `env://NAME`, `file:///absolute/path` — so a `file://` authority other than empty or `localhost` is refused, and the bytes after the authority are the file's name exactly as written, with no percent decoding: both are promises a later scheme must not break), `selects`, `snapshot_keys_sql`, `template`, `fire_per` (`batch`, `key`), `batch_max_keys`, `batch_max_bytes`, `debounce_ms`, `max_delay_ms`, `reset_steps` and its step fields, `reset_requested`, `on`, `changed_columns`, `key`, `keys_sql`, and the `_key` / `_op` / `column[]` conventions a select's result must follow | [reference](reference.md). A rule is an operator's config file written in SQL: a key that stops meaning what it meant, or a grammar that begins refusing a row that loaded before, is breaking |
| the status table | `instance`, `rule`, `binlog_file`, `binlog_pos`, `lag_ms`, `reset_state`, `last_error`, `last_error_at`, `server_identity`, `updated_at`, and the `reset_state` vocabulary (`none`, `pending: …`, `running: step i/n fp<digest> <step>: …`, `done: …`, `missing: …`) including the `fp…` token a resume depends on | [Status](reference.md#status). Dashboards read these columns; renaming one, retyping it, or changing what it counts is breaking |
| the tool's own tables as tables | the columns each `CREATE TABLE IF NOT EXISTS` makes, in that order | [the migration policy](#the-control-schema-migration-policy). Operators grant on them, dump them and read them, and the engine reads `lazy_wire_fire_rule`'s row image by column **position**, so the order is part of it |
| the template context and helpers | `keys`, `docs` (each `{key, doc, op}`), `rule`, `target` (`{name, vars}`), `vars`, `endpoint` (per kind), `reset`, the names still meaning the top level inside `{{#each}}` / `{{#with}}`, and the helper list (`json`, `yaml`, `url_encode`, `regex_escape`, `redis_quote`, `sql_quote`, `sql_ident`, `base64`, `join`, `replace`, `add`, `upper`, `lower` and the Handlebars built-ins) | [Templates](reference.md#templates). Every template in every rule depends on this: removing or renaming a name or a helper, or changing what one renders, is breaking |
| the health listener | the paths `/livez` (also answered as `/healthz`), `/readyz`, `/status` and `/` and their HTTP codes, that `/status` answers JSON and which keys it holds, and the token gate (`401` with `WWW-Authenticate: Bearer` on a miss, the probes never gated) | [Status](reference.md#status), [Operations](../README.md#operations). A probe depends on the code and, for `lazywf healthcheck`, on `200`; the bodies' wording beyond that is not surface, the keys and the gate are |
| the metrics listener | `GET /metrics` on its own listener and the Prometheus text it returns: each metric's name and type, its label names, the three `outcome` values (`success`, `retry`, `refused`), and the flush-duration histogram's fixed ten buckets (1 ms … 30 s) | [Prometheus metrics](reference.md#prometheus-metrics). A recording rule and a dashboard are code. Adding a metric, or a new value of an existing label, is additive; renaming or removing one — or giving an existing series a new label **name**, which changes its identity — is breaking. The promise that no runtime path can grow the series is part of it |
| the log lines the documentation quotes | the control connection's lines, the standby's (`another lazywf instance holds \`<lock>\`; standing by to take over`, `standby: control connection lost (…); reconnecting`) and the takeover's (`took over as the active instance`), `the instance lock \`<lock>\` was taken by another instance while the control connection was down`, `lost the instance lock \`<lock>\``, `reset steps resume at step N`, `no binlog event or heartbeat for …; reconnecting` and the INFO line logged in its place at that bound while the socket is still receiving, `no complete binlog event for …, but the binlog socket is still receiving: one large event is arriving over a slow link; reading on`, `shutdown requested` and `stopped`, `configuration error: …`, `lazywf: the engine task panicked; see the message above`, the refused bind of either endpoint listener, naming the variable, the address and what the OS said: \`<var>=<addr>: cannot listen: <os error> (the port is in use or not permitted; choose a free address, or set it to \`off\`)\`, the open-listener warning `<var>=<addr> serves <endpoint> without authentication: …`, the column-count line `table \`s\`.\`t\` has N columns in the binlog but M in information_schema (a DDL changed it; set binlog_row_metadata=FULL to decode across DDL)`, the catalog's line `catalog lookup for \`s\`.\`t\` failed: <error>: the table cannot route until the catalog answers, so its transaction is read again from the boundary` with the exit it walks to after ten attempts at one position (`fatal: processing binlog events keeps failing: …`), the query-role checkout and silence lines (`{what} never got a connection within …`, `{what} went silent: …`), the commit-fence lines (`commit fence unavailable: …`, `commit fence probe failed: …`, `commit fence write failed: …`), the statement-format DML and INCIDENT lines (`DML logged in statement format: …`, `INCIDENT event in the binlog: …`), the reader-pause lines (`reader paused: …`, `reader resumed: …`), the short-image refusal lines (`trigger <id>: \`<schema>.<table>\` …`), `rule cannot mark keys: …`, `reset requested while a reset is running: the steps run once more when it finishes`, `cannot resume by GTID after the server changed (<reason>); every rule loses continuity and runs its reset steps, as before`, the control-statement and fire-park lines (`control statement \`…\` did not answer within …`, `the control connection is stalled: …`), `the instance lock is still held and the holder is no peer this node knows: …`, `processing a binlog event: …; re-reading from …`, the OpenTelemetry gate and export lines (`OpenTelemetry: …`, `OpenTelemetry export failed: …`), the shutdown final-save lines (`stopping with the control plane parked: …`, `the final save did not finish within one control-statement bound: …`, `the final save finished, but DO RELEASE_LOCK did not finish within the remaining control-statement bound: …`), and the `undelivered key dropped` event on the event target `lazywf::undelivered` with its fields (`rule`, `target`, `key`, `reason`, `strikes`); the `key` is the rule's rendered key (a whole-row template can put that row there), and `reason` is scrubbed | [the control connection](reference.md#the-control-connection), [Deployment](deployment.md), [Undelivered keys](../README.md#undelivered-keys), [Status](reference.md#status). An alert that greps one of these is an integration: they are quoted because something matches on them. Every other line may be reworded freely |
| the CLI and the exit codes | `lazywf` (run), `lazywf healthcheck`, `lazywf --version` / `-V` / `version`, `--help` / `-h` / `help`; **0** for a clean stop, **1** for a fatal engine error, for a panicked engine task, for a `healthcheck` that nothing answers, and for an endpoint listener the machine will not bind (`LAZYWF_HEALTH_ADDR` / `LAZYWF_METRICS_ADDR` refused at its bind; [Status](reference.md#status)), **2** for a bad configuration (including a SIGTERM handler that cannot be registered) or an unknown argument | [Operations](../README.md#operations). A supervisor reads the codes, so what each one means is surface |
| the documented guarantees | the rows of [How it behaves](../README.md#how-it-behaves) — after the commit, dedupe and debounce, bounded delay, latest state wins, at least once, failure and backoff, lost continuity — and the fire gate's parks while the control plane is stalled or the lock is unconfirmed | these are why the tool is deployed. Weakening one is breaking whatever the shape of an interface says |

Not surface, and free to change: the wording of any log line not quoted above and of an error in
`last_error`; the order of the keys inside a JSON answer; the internals of the `lazyview`
dependency and which rev of it is pinned; the image's tags and its base digest; the account's
grants (a setup contract, in [server setup](server-setup.md#account)); which key-set backend a
build uses (`--features roaring`); the fallback name `_lazyview_fence`, which lazywf never uses
because it names its own table at startup.

## What a breaking change is

Anything on the list above that makes a configuration, a dashboard, an alert or a script that works
today stop working, or work differently:

* removing or renaming an environment variable, a configuration key, a column, a template name or
  helper, a `/status` key, a metric or a label name, a listener path, or the meaning of an exit code;
* changing what a value means — a new reading of a `vars` field, of `fire_per`, of a step's field,
  a stricter grammar that refuses rows that loaded before;
* **hardening a default**, which changes no name and is still breaking: TLS on, deny-all
  `LAZYWF_ALLOWED_HOSTS`, credentials by reference, and the health token are the four 0.3.0 shipped;
* changing the **spelling** of a value an operator writes, which changes no name and no meaning and
  is still breaking: 0.4.0 re-reads a secret reference as a URL (`env://NAME`,
  `file:///absolute/path`) and refuses the 0.3.0 `env:NAME` / `file:/path` at load with the new form
  in the message, so a target that loaded before does not. Which fields must be a reference and the
  two rules that confine one are 0.3.0's and unchanged
  ([Upgrading to 0.4.0](../README.md#upgrading-to-040));
* adding a column to one of the four tables, or changing a column's type or order: with no
  migration path, an existing installation cannot start until its tables are changed by hand
  ([the migration policy](#the-control-schema-migration-policy));
* delivering less than it promised (a key that used to reach its target and now does not) or
  breaking the at-least-once contract in either direction.

The stance behind this list, and behind the refusals lazywf makes (the owner's ruling of
2026-11-29: *"we allow maximum flexibility, users may cause a problem for themselves"*) is that
**lazywf does not refuse a configuration to protect its operator from their own choices.** What it
can carry out, it carries out; what a legal-but-dangerous setting costs is said rather than
prevented — one line at startup nobody can miss, and the consequence written down here.
`LAZYWF_TLS=disabled` against a host off loopback says the binlog stream carries every watched row;
an unset `LAZYWF_ALLOWED_HOSTS` says target egress is denied and every target will fail at load,
and `LAZYWF_ALLOWED_HOSTS=*` says a target row can then reach any address; a `once` reset step that
purges a queue or deletes a stream, an event bus or a topic says what it drops — every record in it,
not only this rule's, in one WARN naming the rule, the step and the action — and then does it;
a server binlog filter
over a watched schema says its triggers will never fire; a rule with no `reset_steps` that loses its
position says the changes in between are not covered. A refusal is kept only where **lazywf itself
could not produce correct output** — where the alternative to refusing is sending the wrong
document or deleting another row's. All four in force stop a trigger — a whole rule, where its
triggers contradict each other — from acting on what lazywf cannot get exactly: a value no
charset or the binlog lets it read, or a key whose kind a single flush cannot bind. Each leaves
what it cannot use unmarked, is said once, and leaves the reason as the rule's `last_error`:

* **a row image that comes up short, for a trigger reading a column of it that the image does not
  carry** (or rendering the whole row, which may name any column): some MariaDB patch lines leave
  generated columns of either kind out of their `UPDATE` and `DELETE` images while the table map still
  names them, and a session running `binlog_row_image=MINIMAL`, or a partial-JSON image, comes up
  short for reasons that have nothing to do with generated columns. It is decided per row from the
  event itself — the value count against the layout, and the image's own present-columns bitmap
  (every value carries the table ordinal the event says it is) for the pairing — never from the
  server's version: where that bitmap proves the gap is exactly the table's generated columns, the
  values the image holds are read as the columns they belong to and the trigger marks;
  what cannot be paired is refused rather than read by position, which is what used to key a row on
  its neighbour's value and let a delete carry another row's key (`rows::ImageMap` with
  `Engine::row_keys`, the twin of `Layout::key_is_lossy`; [Triggers](reference.md#triggers)). It is
  the reader's limit, not the configuration's fault, and one build reads both the servers that write
  those columns and the ones that omit them;
* **a key column whose bytes no charset lazywf decodes can turn into text** — `latin2`, `gbk`,
  `ujis`, or none named at all: the decode invents a replacement character the row never held, so
  that key marks nothing and its delete can carry another row's key. Such a row is refused at its
  decode (`Layout::key_is_lossy`) and the rest of the table is unaffected;
* **a key column of an opaque type** — the `GEOMETRY` family, `VECTOR` — whose bytes do not survive
  the binlog at all: `Layout::key_unsafe` answers it when the table's route is built and
  `refuse_binary_keys` refuses the trigger, the way out being a plain text column the application
  keeps, written as hex. The `binary` charset family this list used to name beside it — `BINARY`,
  `VARBINARY`, the `BLOB`s — is no longer refused: such a column now carries its key as the
  UPPERCASE hex text of its bytes, the very text `HEX()` returns, which is what makes its `:keys`
  bind back through `UNHEX(?)` and match the row it came from, and which is now the column's one
  text wherever its value reaches a document, a row image or a template (before, only the key was
  read that way and the value was a lossy UTF-8 decode of the same bytes: a rule that was refused
  there before runs now, and what it publishes is keyed **and filled** by that hex text);
* **a key that mixes the two kinds, or a rule whose triggers name keys of both kinds** — one flush
  binds a rule's whole batch of `:keys` one way, `UNHEX(?)` or plain text, so the half of a mixed
  batch that does not fit its answer matches no row and its delete can carry another row's key: the
  mixing inside one trigger is refused where its route is built, while the contradiction between
  two triggers of one rule is refused where the rule is **loaded** (`key_kind_refusal`) and freezes
  the rule where it stands, its position held, both sides named on `/status` and in `last_error`;
  the per-route refusal of the contradicting trigger stays as the backstop for what the load's
  catalog read could not answer, and there the trigger that keeps marking is always one its own
  table is right about;

A refusal of that kind is a fix when a release adds one, and is written up as one: what it stops was
producing output that was wrong. The same goes for an added check that only refuses what could not
have worked — a grammar no stored row uses, a `vars` field the running kind ignores. A refusal whose
only job is to keep an operator from a consequence they could as well read about here is not the
tool's way, and a release that turns one of those into a warning is no more breaking than a
rewording.

The versioning rule the surface list feeds:

* while the version is `0.x`, a breaking change lands in a **minor** version, and each one gets an
  `Upgrading to X.Y.0` section in the README saying what it changes, what an operator meets by doing
  nothing, and the opt-out — the 0.3.0 section is the model, and the contract here is what makes
  that section necessary rather than optional. There is **no freeze before `1.0`**: a breaking
  change goes in when it is ready rather than being held for a date, and every one of them carries
  its own section, whatever else the release contains. lazywf is not fully GA yet, and moving fast
  is what `0.x` says out loud; what makes that safe for an operator is the section, never a
  schedule;
* from `1.0.0`: a **major** for anything above, a **minor** for an addition that leaves today's
  behaviour the default, and a **patch** for fixes that change no shape at all.

## The control-schema migration policy

`lazywf` owns four tables in the DSN's schema — `lazy_wire_fire_target`, `lazy_wire_fire_rule`,
`lazy_wire_fire_trigger`, `lazy_wire_fire_status` — and the commit fence uses a fifth,
`lazy_wire_fire_fence`. What the code does with them, in full:

| when | what runs |
|---|---|
| at start, on the control connection, under the same 10 s bound as every other control statement | `CREATE TABLE IF NOT EXISTS` for the four, in that order, in the DSN's schema |
| on the first flush that needs the commit fence, when its probe finds commits are in binlog order | `CREATE TABLE IF NOT EXISTS lazy_wire_fire_fence` (`id VARCHAR(64) NOT NULL PRIMARY KEY`, `n BIGINT UNSIGNED NOT NULL`); with commits unordered, nothing is created |
| at start, after the four, on the same connection under the same bound, and **only when `information_schema` says the column is missing** | `ALTER TABLE \`lazy_wire_fire_status\` ADD COLUMN \`binlog_cursor\` MEDIUMTEXT NULL AFTER \`binlog_pos\`` |
| afterwards, for a table that already exists | nothing at all |

That is the whole policy. Start runs **additive, idempotent** migrations and nothing else:
`CREATE TABLE IF NOT EXISTS` for the tables, plus one `ADD COLUMN … NULL` per column a release added
to the tool's own status table, every one of them guarded by a question to `information_schema`
first — a question that needs no grant, so a table the tool created itself never sees the statement
and a start after the first costs one lookup. Nothing but `ADD COLUMN … NULL` is ever issued: the tool
never changes a type, renames or moves a column, and never touches a table outside its own four.
There is still no version stamp, no migration table, no backfill and no data conversion. And every
one of those statements is **non-fatal**: a migration the server refuses costs the one feature it
carries, and is reported once at `error!` — the statement in full, the server's own reason, and the
grant that lets it run. `ensure` treats a failure as a failure only when a table is genuinely absent
(it asks `SHOW TABLES LIKE`), which is what lets an account without `CREATE`, or a schema whose tables
an administrator made once, start normally. A column it could not add is a degraded feature, never a
failed start.

Stated plainly, because what an operator has to do themselves is the thing they need to know:

* **a column the tool adds to its own status table asks nothing of the operator.** The release names
  it, the tool runs it, and a rollback needs nothing, because every status statement names the
  columns it uses and an older binary simply ignores the extra one. What the operator can lose is
  that column's feature and nothing else: without the `ALTER` privilege — the account
  [the setup page documents](server-setup.md#account) has none — the start logs one `ERROR` naming
  the statement and `GRANT ALTER ON \`<schema>\`.* TO the tool's account`, and the instance runs the
  shape it had before the column existed, with that column named in no statement at all
  ([reference → Resuming on another server](reference.md#resuming-on-another-server)). The next start
  after someone runs it finds the column on its own.
* **a column the tool only reads has no path.** A build that reads a column an existing table does
  not have cannot start: the configuration load is a startup requirement, so it fails naming the
  table it could not
  read (`reading lazy_wire_fire_rule: …`, with the server's own "Unknown column" text) behind
  `fatal: …` and exit 1. The tool will not add that column, and there is no `lazywf migrate` to run.
  The step belongs to the operator: add the column the release names, with the DDL it gives, or stay
  on the version the tables were made for. Recreating the tables from the reference's DDL — or
  dropping them and letting the tool make them again — is the same step done wholesale, and dropping
  `lazy_wire_fire_status` loses the positions, so every rule re-syncs through its reset steps.
* **a changed type, a renamed column or a moved column has no path either.** `CREATE TABLE IF NOT
  EXISTS` never touches what exists, and no migration changes one, so the step belongs to the
  operator: the tool names the statement and carries on. The 0.4.0 `reset_requested` is exactly that
  case — one row of `information_schema`
  answers its type, a `TINYINT` still standing earns one `ERROR` naming
  `ALTER TABLE \`lazy_wire_fire_rule\` MODIFY \`reset_requested\` DATETIME(6) NULL`, and the instance
  starts and serves reset requests on the old column until the operator runs it
  ([reference → Reset steps](reference.md#reset-steps)). This is why a release that changes a type, a
  name or an order is a breaking release with its own upgrade section, while a column the tool adds to
  its own status table asks nothing of anyone.
* **nothing migrates data either.** Rows are read as they are, so a rollback is a configuration
  decision too — and an unreadable row is not fatal, where an unreadable table is. A rule this build
  cannot read keeps its triggers, so its keys go on being marked and none is lost; it fires nothing
  until its row parses, with the reason as that rule's `error` in `/status`. That silence is the
  rollback hazard: `name` is the key, so the rows a newer version wrote are simply the rows, and there
  is no older row beside them to fall back to. Keep the definitions the older build understood outside
  the table — the SQL you apply, or a dump taken before the upgrade — and put them back when you roll
  back; leaving the newer row in place leaves that rule marking keys and sending nothing.
* **`lazy_wire_fire_fence` is not versioned.** If an administrator creates it, it has to be those two
  columns; a table of another shape is simply a fence that fails, and flushes then wait
  `LAZYWF_VISIBILITY_DELAY_MS` with the one WARN the setup page names
  ([commit fence](server-setup.md#commit-fence)).
* **`reset_state` is read as text, not migrated.** A line an older version wrote carries no `fp…`
  token, and a token that does not match the rule as it is loaded now does not vouch for the run, so
  a rollback in the middle of a reset starts that reset from step 1 rather than resuming it
  ([Reset steps](reference.md#reset-steps)). Nothing is lost by it — a step is at-least-once anyway —
  but it is the behaviour to expect.
* **the four tables are the tool's own.** Adding columns to them, or building views on them, is not
  supported: the four names and their shared prefix are registered as reserved, so the `lazyview`
  dependency's view planner refuses them as view sources, and the engine reads
  `lazy_wire_fire_rule`'s row image by column **position** — the `name` and `reset_requested` of a
  written row, at the positions its own `CREATE TABLE` gave them — and does not read an image of any
  other column count at all. A
  hand-added column therefore costs one thing in silence: the engine reads a written rule row only
  when its image holds exactly the fourteen columns its own `CREATE TABLE` made, so in a table with
  one column more the writes that change `reset_requested` are read as nothing at all — no reset
  starts, and nothing complains. Ask
  for what you need instead of changing them.

A release that needs a schema this policy cannot supply is a breaking release and says so in the
README's upgrade section, with the DDL to run by hand. That is the contract: no silent migration,
and no surprise at start.
