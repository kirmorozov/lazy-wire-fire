# lazy_wire_fire (lazywf)

[![ci](https://github.com/kirmorozov/lazy-wire-fire/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/kirmorozov/lazy-wire-fire/actions/workflows/ci.yml)
[![Ask DeepWiki](https://deepwiki.com/badge.svg)](https://deepwiki.com/kirmorozov/lazy-wire-fire)
[![image](https://img.shields.io/badge/image-ghcr.io%2Fkirmorozov%2Flazy--wire--fire-2496ED?logo=docker&logoColor=white)](https://github.com/kirmorozov/lazy-wire-fire/pkgs/container/lazy-wire-fire)
[![license: MIT](https://img.shields.io/badge/license-MIT-green)](LICENSE)

Change-triggered actions from the MySQL binlog. Row changes in the tables you register mark
**keys**. For the changed keys a rule runs its queries concurrently, merges the rows into one JSON
document per key, renders one Handlebars template and fires the result at a target: an HTTP
endpoint (any method, a whole raw request), an Amazon SQS queue (one `SendMessageBatch` per
action), an Amazon Kinesis stream (one `PutRecords` per action), an AWS Lambda function
(one `Invoke` per action), an Amazon EventBridge event bus (one `PutEvents` per action), an
Amazon SNS topic (one `PublishBatch` per action), a Google Cloud Pub/Sub topic (one `publish`
per action), an AMQP broker (one publish per action),
an SMTP server (one mail per action), a Kafka-protocol broker (one produce of a batch of records
per action), a RabbitMQ stream (one publish batch of records per action), an Azure Service Bus
queue or topic (one batch of messages per action), a gRPC server (one long-lived bidirectional
stream, items acknowledged one by one), Redis (one
command), or MySQL / PostgreSQL (one SQL statement).

Search index upserts, cache purges, webhooks and object-store exports are all just rules. The tool
knows nothing about any application: everything it does is rows in four tables. It reads the
binlog as a replica, so the source tables are never locked or polled.

```
binlog ─► triggers mark keys ─► per rule: debounce, dedupe ─► selects (concurrent) ─► docs
                                                                      │
                     lazy_wire_fire_status ◄── confirmed ◄── expect ◄─┴─► template ─► HTTP / Redis / SQL
```

## Quickstart

lazywf creates its tables on start (`lazy_wire_fire_target`, `_rule`, `_trigger`, `_status`) in
the schema of its DSN. The account needs `SELECT` on what the rules read, `SELECT, INSERT,
UPDATE, DELETE, CREATE` on its own schema, and `REPLICATION SLAVE, REPLICATION CLIENT` (MariaDB:
`BINLOG MONITOR` too), and no admin rights. The binlog must be `ROW` with
`binlog_row_image=FULL`. Details, Amazon RDS and Aurora included:
[server setup](docs/server-setup.md).

```sh
LAZYWF_DSN=mysql://lazywf:secret@db:3306/app LAZYWF_ALLOWED_HOSTS=opensearch lazywf
```

Since 0.3.0 an unset `LAZYWF_ALLOWED_HOSTS` denies every target host, so the run lists the one
host the search target below points at (`opensearch`); a target to an unlisted host fails at
load with a refusal naming the setting. Upgrading? [Upgrading to 0.6.2](#upgrading-to-062),
[Upgrading to 0.3.0](#upgrading-to-030), [Upgrading to 0.4.0](#upgrading-to-040) and
[Upgrading to 0.5.0](#upgrading-to-050).

On macOS or Windows, run that inside Docker or WSL 2: [Platforms](#platforms).

Keep a search index of orders in sync. A target, a rule, and the triggers that mark its keys:

```sql
INSERT INTO lazy_wire_fire_target (name, kind, endpoints, expect)
VALUES ('search', 'http', 'http://opensearch:9200', 'JSON_CONTAINS(body, ''false'', ''$.errors'')');

INSERT INTO lazy_wire_fire_rule (name, target, selects, template) VALUES ('orders_index', 'search',
 'SELECT o.id AS _key, o.status AS status, o.total AS `amount.total`, c.name AS `customer.name`,
         IF(o.status = ''cancelled'', ''delete'', NULL) AS _op
    FROM orders o LEFT JOIN customers c ON c.id = o.customer_id WHERE o.id IN (:keys);
  SELECT o.id AS _key, t.tag AS `tags[]`
    FROM orders o LEFT JOIN order_tags t ON t.order_id = o.id WHERE o.id IN (:keys)',
 'POST /orders/_bulk HTTP/1.1
Content-Type: application/x-ndjson

{{#each docs}}{{#if (eq op "delete")}}{"delete":{"_id":{{json key}}}}
{{else}}{"update":{"_id":{{json key}}}}
{"doc":{{json doc}},"doc_as_upsert":true}
{{/if}}{{/each}}');

INSERT INTO lazy_wire_fire_trigger (rule, source_table, `key`, keys_sql) VALUES
 ('orders_index', 'orders',     '{{new.id}}',       NULL),
 ('orders_index', 'order_tags', '{{new.order_id}}', NULL),
 ('orders_index', 'customers',  NULL, 'SELECT id AS _key FROM orders WHERE customer_id = :new.id');
```

Thirty updates of order 42 within a second become one `_bulk` line for `42`, rendered from the
state after the last of them. Renaming a customer re-sends that customer's orders. A cancelled or
deleted order becomes a `delete`. Changes take effect without a restart.

If the source tables live in another schema, qualify their names in the selects and `keys_sql`
(`FROM app.orders o`): unqualified names resolve in the DSN's schema. And lazywf does not create
the destination: create the index and its mapping before the first action. A search engine that
auto-creates indexes would otherwise create it with a dynamic mapping; when a target refuses
actions instead (auto-creation off), the rule's position holds, the keys are retried after
backoff, and the error is in `last_error`.

Values from rows go into templates through the helper of the place they land in (`json`,
`yaml`, `url_encode`, `regex_escape`, `redis_quote`), and the tool's tables are admin-only: see
[security](docs/reference.md#security). More examples: a cache purge, a Redis command, an S3
export, an SQS queue, a Kinesis stream, a Lambda function, an AMQP broker, a Pub/Sub topic,
reset steps, in [docs/reference.md](docs/reference.md#examples).

Vendor-by-vendor http recipes (Meilisearch, Typesense, ClickHouse, a CDN purge, a signed webhook,
a chat hook), with the endpoint, credential and `expect` each one wants, in
[docs/recipes.md](docs/recipes.md).

Business-app http recipes (Microsoft Teams, Google Chat, Segment, Klaviyo, HubSpot, Airtable,
Notion, the automation hubs Zapier, Make, n8n and Microsoft Power Automate, and Google Sheets and
Salesforce behind `vars.oauth`, with Microsoft Excel reached through a Power Automate flow), with
the extra header each service wants, which token the service takes and what its 2xx is worth, in
[docs/recipes-apps.md](docs/recipes-apps.md).

## Platforms

lazywf is built for Linux only: the image is `linux/amd64` and `linux/arm64`, with one static
binary `/lazywf` inside, and there is no native macOS or Windows build.

| host | run |
|---|---|
| Linux | the image, or the static binary |
| macOS | the image with Docker (Docker Desktop or any Docker-compatible runtime); Apple silicon uses the `linux/arm64` image |
| Windows | inside WSL 2 (the image with Docker inside WSL, or the static binary), or the image with Docker Desktop |

If the database runs on the same Mac or Windows machine, outside Docker, its host in the DSN is
`host.docker.internal`, not `127.0.0.1`: Docker Desktop resolves that name to the host machine.
Example: `LAZYWF_DSN=mysql://lazywf:secret@host.docker.internal:3306/app`.

## How it behaves

| guarantee | how |
|---|---|
| after the commit | marks of a transaction apply at its commit (XA: at `XA COMMIT`, never on rollback); before reading, a flush waits until the transaction is visible (`WAIT_FOR_EXECUTED_GTID_SET` on the MySQL family with GTIDs, the consistent-snapshot position on MariaDB, the commit fence on the MySQL family (MySQL and Percona) without GTIDs, else `LAZYWF_VISIBILITY_DELAY_MS`; [server setup](docs/server-setup.md#binlog-settings)) |
| dedupe and debounce | keys are collected per rule in memory and fired once per key when nothing was marked for `debounce_ms`. Keys that are an integer or a prefix and an integer (`42`, `item_42`) keep their prefix's integers in a hash set by default (about 19 bytes per key at a million dense ids); with `--features roaring` they are 64-bit roaring bitmaps (a million consecutive ids under 300 KB, but sparse ids cost more) — [Development](#development) |
| bounded delay | no key waits more than `max_delay_ms` after its first change, even while it keeps changing |
| latest state wins | selects run at flush time. A key marked again while its action is in flight fires again afterwards. Each rule has one lane (one flush or reset batch at a time), so the last read is the last sent |
| order per key | a key's later state is never sent before its earlier one, and a repeat carries the current state (the rule's one lane is what keeps it). Between different keys there is no order — in one flush or across flushes, after a retry or a restart as little as in normal running; two rules on one target are independent of each other |
| at least once | a rule's position in `lazy_wire_fire_status` only passes changes whose actions met `expect` on every endpoint. After a restart the stream resumes from the lowest position; rules ahead skip what they confirmed |
| failure | retry with backoff (0.5 s doubling, up to `LAZYWF_MAX_BACKOFF_MS`), the keys stay pending. Other rules and targets keep going |
| lost continuity | first start, a purged binlog, another server whose GTID state does not cover what the instance consumed (a replica promoted into the old source's place, or a restore from its backup, keeps the positions instead — [Resuming on another server](docs/reference.md#resuming-on-another-server)), a new rule (a rule enabled again replays what it missed while the binlog still has it), a watched table replaced without row events (`TRUNCATE`, `RENAME` onto it, `DROP`; an online schema change's swap keeps continuity): the rule's `reset_steps` run once in the background while streaming continues. Rules without them are reported in `reset_state` |

The status table holds only what a restart needs: per rule (and `*` for the instance) the
confirmed binlog position, lag, reset state and the last error, written every few seconds when it
moved. Keys themselves are never stored.

## Configuration

Environment variables:

| variable | default | meaning |
|---|---|---|
| `LAZYWF_DSN` | — | `mysql://user:pass@host:3306/schema` (`mariadb://` accepted); the schema holds the tool's tables |
| `LAZYWF_HOST`, `_PORT`, `_USER`, `_PASSWORD`, `_DATABASE` | —, `3306`, `root`, —, — | instead of the DSN; `HOST` and `DATABASE` are required, and the user, password and database are percent-encoded in the assembled DSN |
| `LAZYWF_BINLOG_USER`, `LAZYWF_BINLOG_PASSWORD` (or `LAZYWF_BINLOG_DSN`) | main DSN unless overridden | replication account for the binlog stream; `LAZYWF_BINLOG_DSN` takes precedence, otherwise `LAZYWF_BINLOG_USER` replaces the main user and `LAZYWF_BINLOG_PASSWORD` is optional; with neither, the main account is used |
| `LAZYWF_QUERY_USER`, `LAZYWF_QUERY_PASSWORD` (or `LAZYWF_QUERY_DSN`) | main DSN unless overridden | account that runs the SQL the configuration defines; `LAZYWF_QUERY_DSN` takes precedence, otherwise `LAZYWF_QUERY_USER` replaces the main user and `LAZYWF_QUERY_PASSWORD` is optional; with neither, the main account runs it. A SELECT-only account on the source tables the rules read is recommended ([server setup](docs/server-setup.md#query-account)) |
| `LAZYWF_TLS`, `LAZYWF_TLS_CA` | auto, — | `disabled`, `required`, `verify-ca`, `verify-full`; extra CA file for the main DSN (implies `verify-full` when TLS is unset or empty). Unset: `required` for a non-loopback connection host, plaintext on loopback or a local socket; the TLS mode is applied to the main, binlog and query connections; an explicit `disabled` to a non-loopback connection works and logs one loud WARN |
| `LAZYWF_INSTANCE` | `default` | instance name: status rows and the instance lock (one active copy per schema and name; a second one stands by) |
| `LAZYWF_SERVER_ID` | random | replica server id |
| `LAZYWF_HEALTH_ADDR` | `127.0.0.1:8081` | `/livez`, `/readyz`, `/status`; `off` (case-insensitive) or empty disables |
| `LAZYWF_HEALTH_TOKEN` (or `LAZYWF_HEALTH_TOKEN_FILE`) | — | the one token for both listeners: when set, `/status` on the health listener and `GET /metrics` on the metrics one answer only to `Authorization: Bearer <token>` (compared in constant time), a miss being 401 with `WWW-Authenticate: Bearer`; `_FILE` holds the **path** of a file whose trimmed contents are the token, so both set at once, an unreadable file, and a file with no token in it are startup errors naming the variable and never the value; unlike a target's `vars`, the value is literal and the path plain — no `env://` / `file://` grammar. Unset or blank leaves both endpoints open, as before. When either listener is configured with a non-loopback address and neither `LAZYWF_HEALTH_TOKEN` nor `LAZYWF_HEALTH_TOKEN_FILE` supplies a token, startup logs one WARN per listener in the form `<var>=<addr> serves <endpoint> without authentication: set LAZYWF_HEALTH_TOKEN (or _FILE) or bind to 127.0.0.1`. `/livez`, `/readyz`, the two index pages and `lazywf healthcheck` never ask for it, so container health never needs it. It replaces `LAZYWF_STATUS_TOKEN`, which is not read at all ([Upgrading to 0.3.0](#upgrading-to-030)) |
| `LAZYWF_METRICS_ADDR` | — (off) | `host:port` to serve Prometheus `GET /metrics` on its own listener (separate from the health one); unset, empty, or `off` (case-insensitive): off entirely, malformed: startup error; `LAZYWF_HEALTH_TOKEN` gates it the way it gates `/status`, and neither listener has TLS — expose them internally ([Prometheus metrics](docs/reference.md#prometheus-metrics)) |
| `OTEL_CONFIG_FILE` | — (off) | the standard OpenTelemetry declarative-configuration variable, and the **only** telemetry setting: there is no `LAZYWF_*` name for it and no other `OTEL_*` variable is read. Unset or blank: off, silently; a path that is not an existing readable regular file: off with one WARN naming the variable and the path, and a normal start; a file: the whole config, and the standard `OTEL_*` names reach it only through its own `${…}` substitution. Traces only, over OTLP/gRPC: the binlog reader's spans (one per read batch, one per source transaction). `GET /metrics` above is untouched by any of it ([Telemetry](docs/reference.md#telemetry)) |
| `LAZYWF_HEARTBEAT_MS` | `5000` | binlog heartbeat. A dump connection that completes no event and no heartbeat for `max(3 × LAZYWF_HEARTBEAT_MS, 15 s)` (15 s by default) is dropped and reconnected — **unless** the socket received bytes during that window, which means one large event is still arriving over a slow link: then one INFO line says so and the reader waits another window instead of reconnecting in the middle of the event ([deployment](docs/deployment.md#timeouts-and-what-a-half-open-session-costs)) |
| `LAZYWF_NET_WRITE_TIMEOUT_MS` | — (the server's `net_write_timeout`: `60` s on both families) | how long the server waits on a **blocked write to this instance's binlog dump connection** before it ends the dump thread. Unset (or `0`) sends **no statement at all**, so the connection carries the server's own value. A set value is in **milliseconds**; the server's unit is the second, so what it is told is that many milliseconds **rounded up** to whole seconds (`ceil(ms/1000)`, never below 1 s) — the timeout that can cost anything is the one that ends a dump too early. It is a **session** setting of the replication connection only: it changes no other connection on the server, and lazywf never writes a global. Set it above the longest backpressure pause you expect — a `LAZYWF_PENDING_BUDGET` pause stops the reader taking bytes, so the server's dump write blocks, and a pause that outlasts the server's value ends the dump thread, the engine paying for a pause it chose with a reconnect. A value that is not a number is a startup error naming the variable ([deployment](docs/deployment.md#timeouts-and-what-a-half-open-session-costs), [the reader's pause](docs/reference.md#the-readers-pause)) |
| `LAZYWF_VISIBILITY_DELAY_MS` | `20` | the last-resort visibility fence, when GTIDs, a consistent-snapshot position and the commit fence are all unavailable ([server setup](docs/server-setup.md#binlog-settings)) |
| `LAZYWF_PENDING_BUDGET` | `1000000` | the largest number of keys this instance may hold buffered across its rules at once (the sum of the rules' `pending_keys`). Over it the binlog **reader** pauses at the next transaction boundary — the flushes keep draining and the stream keeps its savepoints — and resumes on its own once the count falls to 90 % of the budget, so the buffer can stand one transaction's keys above it: the pause is taken only at a boundary, and the commit that crossed it is the last writer. One WARN when it starts — `budget` and `buffered`, the second being the count **as it stood at that boundary** (over the budget by that one transaction and no more) — and one INFO when it ends. `/status`'s `backpressure` object is the snapshot of the last status publish (`LAZYWF_STATUS_MS`), not a live read: the flushes keep draining through a pause, so its `buffered_keys` can read lower than the WARN's — even `0` — while `paused` stays `true`, because the reader resumes only once the count is at or below 90 % of the budget and that is decided on the loop's next turn. The `lazywf_backpressure_paused` gauge flips at the pause and the resume themselves, so for a moment it can lead `/status`. `0` disables it (and `/status` then shows `budget_keys: null`); at the default a million buffered keys is about 19 MB of heap with integer keys and about 68 MB with text keys (18.9 and 67.5 bytes per key respectively). A value that is not a number is a startup error naming the variable ([Status](docs/reference.md#status), [Prometheus metrics](docs/reference.md#prometheus-metrics)) |
| `LAZYWF_POOL_SIZE` | `16` | query connections (selects run concurrently; values from 0 to 1 are raised to 2) |
| `LAZYWF_SEND_CONCURRENCY` | `16` | concurrent actions of a `fire_per: key` flush (0 is raised to 1) |
| `LAZYWF_STATUS_MS` | `5000` | the shortest gap between two writes of `lazy_wire_fire_status` (values from 0 to 99 ms are raised to 100 ms): a row goes to the table when what it carries moved, never on the clock alone, so an idle instance writes none ([Status](docs/reference.md#status)) |
| `LAZYWF_CONFIG_POLL_MS` | `30000` | rules are re-read this often besides on their own binlog events (values from 0 to 199 ms are raised to 200 ms) |
| `LAZYWF_MAX_BACKOFF_MS` | `60000` | longest retry wait (values from 0 to 99 ms are raised to 100 ms) |
| `LAZYWF_STOP_GRACE_MS` | `10000` | on SIGTERM, how long running actions may finish |
| `LAZYWF_SECRET_DIRS` | `/run/secrets:/var/run/secrets` | where `file://` secret references may point |
| `LAZYWF_ALLOWED_HOSTS` | deny-all | the endpoint hosts a target may connect to (exact names, `*.` suffixes, IP literals or CIDR ranges, each optionally with a port); unset or blank: every target host is denied and each target fails at load naming the setting; `*` allows any host (the pre-0.3 behaviour) ([security](docs/reference.md#security)) |
| `RUST_LOG`, `LAZYWF_LOG_FORMAT` | `info`, `text` | log level, `json` |

Rules, triggers and targets: [docs/reference.md](docs/reference.md).

Running it in production — one active instance and its standby, the source server's settings and
timeouts, what to alert on, what a restart costs: [docs/deployment.md](docs/deployment.md). What a
release may change without a new major version, and how the tool's tables are created at start:
[docs/compatibility.md](docs/compatibility.md).

For failover timing and multiple instances, see [What to expect on failover](docs/deployment.md#what-to-expect-on-failover) and [Scaling](docs/deployment.md#scaling).

## Upgrading to 0.3.0

0.3.0 hardens four defaults. What each one changes, what you meet if you do nothing, and the
opt-out:

| since 0.3.0 | if you do nothing | opt-out |
|---|---|---|
| TLS to the source is the default | unset `LAZYWF_TLS` means `required` unless the DSN host is loopback (a `127.0.0.0/8` or `::1` address, `localhost`, an empty host, or a `socket=` DSN): a server without TLS refuses the connection and the engine does not start | `LAZYWF_TLS=disabled` reaches a remote host in plaintext as before and logs one loud WARN at start; `LAZYWF_TLS_CA` implies `verify-full` |
| deny-all target egress | unset `LAZYWF_ALLOWED_HOSTS` denies every target host: each target fails at load with a refusal naming the setting (the rule keeps its position and pending keys), and the start log says so at WARN | list the hosts, or `LAZYWF_ALLOWED_HOSTS=*` to allow any host (the pre-0.3 behaviour, not recommended) |
| credentials by reference | a literal in a password-, token- or key-bearing `vars` field is refused at load ("must be a reference … never a literal") | none: the value moves to `env://NAME` or `file:///absolute/path`, the 0.4.0 spelling of a reference ([Upgrading to 0.4.0](#upgrading-to-040); the [field list](docs/reference.md#targets), where names like `vars.username` stay literals) |
| the health endpoints can require a token | nothing: unset `LAZYWF_HEALTH_TOKEN` leaves `/status` and `/metrics` open as before | set `LAZYWF_HEALTH_TOKEN` (or `LAZYWF_HEALTH_TOKEN_FILE`) and `/status` and `/metrics` both need `Authorization: Bearer <token>` (401 with `WWW-Authenticate: Bearer` without); `/livez`, `/readyz`, the two index pages and `lazywf healthcheck` stay open |

`LAZYWF_HEALTH_TOKEN` is new in 0.3.0 under this name: the pre-release builds that first gated
`/status` called it `LAZYWF_STATUS_TOKEN`, and the current code reads neither that name nor the
`X-Lazywf-Token` header — no alias, no fallback. A run that still sets only the old name therefore
has open endpoints, the state they were in before any token existed, so rename the variable; 0.2.x
had no health token at all, so nothing earlier is affected.

A refused target stays pending. Once its credential becomes a reference, the next config reload
re-reads the target rows and delivers the pending keys without a restart. `LAZYWF_ALLOWED_HOSTS`,
like every other `LAZYWF_*` setting, is read only at start, and that is the one list every reload
applies when it builds targets — widening it takes a restart, after which the rule resumes from
its confirmed position.

## Upgrading to 0.4.0

A secret reference is a URL. `env:NAME` is now `env://NAME`, and a file's `file:/path` is now
`file:///absolute/path` — RFC 8089, so the authority is empty (the three slashes) or `localhost`,
which name the same file, and the path is absolute. Nothing after the authority is decoded: a `%`,
a `?` or a `#` is a byte of the file's name, exactly as it was in the old form. Which fields must be
references, and the two rules that confine them (a reference never names one of lazywf's own
`LAZYWF_*` variables, and a file resolves, symlinks followed, inside `LAZYWF_SECRET_DIRS`), are
unchanged from 0.3.0; so is reading the value on every use, which is what lets a rotated secret
apply without a restart. Templates are unchanged too: `target.vars` is the target's `vars` with its
credential fields dropped before the context is built, so a credential never reaches a template and
no template can render one.

The old spellings are not read. A target that still holds one is refused at load, and the message
names the field and the spelling to write:

    `vars.token`: `env:HUB_TOKEN` is the old form; write `env://HUB_TOKEN`

A refused target keeps its position and its pending keys, as with any load error.

Find the rows that can need it. The load asks the spelling question of a `vars` value or an
`endpoints` entry, and of nothing else, so this lists every row that holds a reference at all — a
target's `tls` holds a mode or a JSON object whose `ca` was a plain path in 0.3.0, and a `file:///`
URL there is new in 0.4.0, so there is nothing in it to rewrite:

    SELECT name, kind, vars, endpoints
      FROM lazy_wire_fire_target
     WHERE vars REGEXP '"(env|file):'
        OR endpoints REGEXP '"(env|file):';

A listed row may already be right: what the load accepts is `env://NAME` or
`file:///absolute/path`, and `file://localhost/absolute/path` names the same file. Read the rows
rather than rewriting the table — the old spelling is a prefix of the new one, so one table-wide
text replacement would widen the references that are already correct.

Fix the row by editing the value that is wrong: both columns hold JSON, so the JSON functions reach
one key and leave the rest of the row alone.

    UPDATE lazy_wire_fire_target
       SET vars = JSON_SET(vars, '$.token', 'env://HUB_TOKEN')
     WHERE name = 'hub';

    UPDATE lazy_wire_fire_target
       SET endpoints = JSON_SET(endpoints, '$[0]', 'env://HOOK_URL')
     WHERE name = 'hook';

The engine's own load is the check: it names the field and the spelling to write, and once a row
reads as a URL the next config reload delivers that target's pending keys with no restart.

* **`lazy_wire_fire_rule.reset_requested` is the operator's request stamp, not a flag the tool
  clears:** a `DATETIME(6) NULL` column whose **request is the `UPDATE` row event that changes its
  value**, so the way to ask is

      UPDATE lazy_wire_fire_rule SET reset_requested = NOW(6) WHERE name = 'orders_sync';

  An insert or a delete of the rule row is no request, and neither is a write that leaves the value
  as it stood: what asks is the change, not the value, which is why a stamp nobody touched names
  nothing and one written again is a fresh request. The engine never writes this column, or either of
  the other configuration tables — what it writes is `lazy_wire_fire_status` and the commit fence —
  so `SELECT` is all the configuration tables need from the tool's account, and a write to them by
  the engine is a bug to report ([server setup → Account](docs/server-setup.md#account)). An install
  older than 0.4.0 still holds the `TINYINT` flag, and `CREATE TABLE IF NOT EXISTS` never changes a
  column that exists, so this one statement is the operator's to run:

      ALTER TABLE `lazy_wire_fire_rule` MODIFY `reset_requested` DATETIME(6) NULL;

  Doing nothing costs the type and nothing else: the engine logs one `ERROR` naming that exact
  statement at start and keeps serving requests on the old column, because a `0`→`1` flip is a change
  of the column's value like any other ([reference → Reset steps](docs/reference.md#reset-steps)).
* **the instance now saves the set of transactions it consumed, and a start on another server can
  use it.** One column did that, and there is nothing for the operator to run: `lazywf` adds it at
  start, on the same path that creates the tables, guarded by a check of `information_schema` so the
  statement is additive and idempotent and a table the tool created itself never sees it:

      ALTER TABLE `lazy_wire_fire_status` ADD COLUMN `binlog_cursor` MEDIUMTEXT NULL AFTER `binlog_pos`;

  The column carries the position and the set that describes it as one value (`file:pos[g=…]`),
  which is what lets a start on a **different** server — a promoted replica, a restore — continue
  where the instance left off instead of every rule losing continuity. If that `ALTER` cannot run
  — no `ALTER` privilege, which is what the documented account holds, or the table locked by
  another node — the
  start does **not** fail: one `ERROR` names the statement and the grant it needs, and the instance
  runs exactly as it ran before the column existed, by file and position, with `binlog_cursor` named
  in no statement at all. Such an install keeps the resume across a moved source until someone runs
  the statement, and the next start finds the column on its own. Old binaries name their own columns
  in every status statement, so they ignore it: a rollback needs nothing
  ([reference → Status](docs/reference.md#status),
  [deployment](docs/deployment.md#how-a-standby-takes-over)).
* **row images are paired with the table's columns by what the event itself says of them, and a row
  that cannot be paired is refused instead of read by position.** Where an event's image holds fewer
  values than the table has columns — a server that leaves generated columns out of its `UPDATE` and
  `DELETE` images, or a session running `binlog_row_image=MINIMAL` or a partial-JSON image — lazywf
  pairs the values it holds with the columns they belong to and reads those. Rows it cannot pair get
  **no key, no `keys_sql` lookup and no delete**, and the reason appears once on the rule's
  `last_error` and in the log. An installation
  that ran a short-image server before may therefore see refusals where it previously saw keys built
  from a neighbouring column — and the refusals are the correct outcome, since a row read by position
  could key a document on its neighbour's value and a `DELETE` could carry another row's key. The fix
  is the one the message names: write the whole row in its images, or move the generated column after
  the columns the trigger reads ([reference → Triggers](docs/reference.md#triggers)).

## Upgrading to 0.4.1

0.4.1 carried these two changes; they remain relevant when upgrading from 0.4.0.

* **the bytes of a `binary`-family column are one hex text, in a document as in its key.** A
  `BINARY`, `VARBINARY` or `BLOB` column now renders as the UPPERCASE hex text of its bytes — what
  SQL's `HEX()` returns — wherever its value reaches a text: in a document built from the row or
  from a `selects` statement, in the `row`, `old` and `new` of a template's context, and in a key
  template over the column. Its key has arrived that way since 0.4.0; its value was decoded as UTF-8
  with every impossible byte replaced by U+FFFD, so one column had two spellings, a document could
  not be read back as the row it came from, and two rows whose bytes differed only where no charset
  can read them shared one document.

  Doing nothing costs no rule its position or its deliveries, and a rule that never looked at such a
  column cannot tell. What changes is what a target is given: bytes that read as ASCII arrive as
  `4162` where they arrived as `Ab`, and the U+FFFD is gone from the rest. A template that compared
  such a value compares the hex spelling from now on, and a target that stored it stores hex, which
  `UNHEX()` gives back. What an index already holds keeps the old spelling until its key is written
  again, so the way to make one consistent is a reset of the rules that carry such a column
  ([reference → Reset steps](docs/reference.md#reset-steps)). There is no opt-out to the old
  rendering — the second rendering is gone, not kept beside the first — and no other column type is
  touched: a text column keeps the text of its own charset.
* **a rule whose triggers name keys of both kinds is refused where it is loaded.** Two triggers of
  one rule, one keying on the bytes of a `binary`-family column and one on text, cannot be served by
  one flush: the batch's `:keys` go out bound one way, and the half bound the other way matches no
  row, so its `DELETE` removes another row's document. The rule now freezes at load rather than
  waiting for a row of one table or the other to arrive: it marks nothing, its position holds, one
  `WARN` says `rule cannot mark keys: …`, and `/status` and `lazy_wire_fire_status.last_error` carry
  the reason with both sides named by trigger id and table. Doing nothing, for such a rule, is
  delivering nothing — where before it delivered what the trigger that was right about its own table
  marked. The way out is the one the message names: key both triggers on one kind, the bytes alone
  (named by their hex text) or text alone. A rule whose triggers all key one way is unaffected, and
  so is one trigger that mixes the kinds inside its own key: that stays a per-trigger refusal, the
  rule going on with what its other triggers mark.

## Upgrading to the next release (unreleased)

There are no operator-facing changes since 0.6.2 yet.

## Upgrading to 0.6.2

* **shared `keys_sql` lookups run once per flush.** Triggers of one rule sharing a lookup statement
  and parameters now cost one query, and an error from a shared lookup names every trigger
  (`triggers 3, 5 keys_sql: ...`); adjust log or alert patterns that match `trigger <id> keys_sql`.

## Upgrading to 0.6.1

* **undecodable-row diagnostics use fixed guidance and numeric metadata.** The ERROR/WARN now name
  the event type, table id (when known) and event size with fixed guidance instead of the decoder's
  own text; the related `stream_error` carries the same metadata and position. The decoder's full
  error chain is logged only at DEBUG (`RUST_LOG=lazyview::binlog=debug` enables the binlog target)
  for anyone reporting a decode bug. Log matching on the old decoder text must change.
* **plain HTTP targets can opt into positional per-item batch results.** Set both
  `vars.batch_items` and `vars.batch_item_status` to select the response array and each item's
  status. The status variable accepts either one JSON Pointer string or a non-empty array of
  pointer strings, tried in order for each item; the first pointer that resolves supplies the
  status. Per-item `expect` checks and selective retries of unconfirmed keys are then available,
  without resending confirmed keys. A 404 delete is accepted only when `expect` accepts that
  status, for example
  `status BETWEEN 200 AND 299 OR (status = 404 AND JSON_CONTAINS_PATH(body, 'one', '$.delete'))`.
  Setting neither variable leaves behavior unchanged; setting only one is a load error.

## Upgrading to 0.6.0

0.6.0 has these operator-facing changes:

* **dropped-key WARN records carry the full key.** The `lazywf::undelivered` event now records the
  complete `key`, without the former 200-character cut; log consumers that imposed that limit must
  accept longer keys. JSON and text logging escape control characters and quotes so the record
  remains one safe event. For a trigger key it is whatever the rule's key template renders;
  `keys_sql`, snapshot and stray keys come from those sources. A whole-row template puts that row in
  the record: the rendered `key` itself is not scrubbed, and there is no separate payload field.
  The `reason` is scrubbed of the target's secrets. The rule's `last_error` keeps its short form
  with the key cut at 200 characters; read the WARN event when you need the complete key. The
  strikes remain in memory, so after a restart the same key can be dropped and recorded again. No
  configuration migration is needed ([Undelivered keys](#undelivered-keys)).
* **target errors and credential, template and path diagnostics are scrubbed.** Target errors,
  per-item reasons, the target-originated text in `last_error` and dead-letter `reason` are scrubbed
  of resolved credentials, secret endpoint paths and queries, and OAuth/Pub/Sub tokens (values
  shorter than four bytes are left). HTTP parse errors name only the line and part; template-helper
  and `_path` warnings no longer echo values, and a mistaken credential literal's error names only
  its field and scheme ([Targets](docs/reference.md#targets)).
* **configuration values are checked for their JSON type.** A present JSON value of the wrong type
  is refused when a target or rule loads instead of being silently treated as unset or as a default.
  The error names the setting and the JSON type found, for example
  `vars.sasl must be a string, found a number`. This applies to Kafka `vars.sasl` and
  `vars.compression`, gRPC `vars.compression`, and TLS object `mode`, `server_name`, and entries in
  a `ca` array. On the four plain HTTP kinds, `vars.oauth` and the HMAC signing settings
  `vars.sign_header` and `vars.sign_encoding` follow the same rule. Existing string spellings and
  aliases are unchanged. JSON `null` remains accepted wherever it already meant unset. Existing
  rows that relied on a wrong-typed value being ignored must correct the value or remove the setting.
* **configuration refusal guidance is corrected.** Unknown-target-kind errors now list the
  supported kind names and aliases, and `keys_sql` placeholder errors name `:old.<col>`,
  `:new.<col>` and `:row.<col>` ([Targets](docs/reference.md#targets),
  [Triggers](docs/reference.md#triggers)).
* **key-mode SQS, EventBridge and SNS rules accept `batch_max_bytes`.** With `fire_per = key`,
  the setting now loads instead of being refused; there is no batch to size, so it has no effect.
  lazywf logs one warning at load:
  `batch_max_bytes has no effect with fire_per = key: each key is its own request`.
* **open health or metrics listeners warn when exposed.** With neither `LAZYWF_HEALTH_TOKEN` nor
  `LAZYWF_HEALTH_TOKEN_FILE` supplying a token, a non-loopback `LAZYWF_HEALTH_ADDR` or
  `LAZYWF_METRICS_ADDR` produces one startup WARN per listener; the warning is not a refusal. No action is
  needed unless you bind beyond loopback without a token; set a token or bind to loopback to avoid
  the warning.
* **each `/status` rule has `confirmed_through`.** This additive field is the live per-rule
  confirmation watermark; the existing `position` is unchanged and remains the saved and resume
  position. It can pass lazywf's own status and fence transactions after the rule's actions meet
  `expect`, while an unconfirmed or failed flush and a frozen rule hold it back. A watcher that
  commits and then reads `SHOW BINARY LOG STATUS` or `SHOW MASTER STATUS` should compare that
  commit's end with `confirmed_through`, not wait for `position` to reach lazywf's own bookkeeping
  position ([Status](docs/reference.md#status)).
* **shutdown has one shared post-grace bound and a bounded exit tail.** After
  `LAZYWF_STOP_GRACE_MS` (10 s by default), the final position save and instance-lock release share
  one 10 s control-statement bound. Each connection disconnect and the runtime shutdown has a 2 s
  bound; with the two disconnects, the exit tail is at most 6 s. Supervisors should allow at least
  `LAZYWF_STOP_GRACE_MS` + 10 s + 6 s: with the defaults that is 26 s, so a Kubernetes
  `terminationGracePeriodSeconds` of 30 s is suitable. If the shared bound expires, positions stay
  at the last successful save and the next start resends the keys sent since
  ([Upgrades and restarts](docs/deployment.md#upgrades-and-restarts)).
* **unknown keys in fixed-shape configuration objects are reported.** Loading still accepts and
  ignores them; one WARN per unknown key names the rule or target, the `selects`, `reset_steps` or
  `tls` field path, the unknown key and the keys that object accepts; open maps such as `vars` are
  unrestricted by this check.
* **selected operator WARN/ERROR lines now end with what to do.** The remediation includes query
  retries, continuity and reset handling, missing columns, statement-format DML, decoder failures,
  AWS profile selection, control-plane handling, key-source errors and gRPC stream warnings. Their
  existing prefixes are unchanged, so alerts that match a prefix keep working. The
  control-character key warning and the rule's `last_error` now name the trigger and the column or
  key template instead of carrying the key; `keys_sql` and snapshot warnings identify their source
  without logging key values. A refused fence-table creation also ends the probe or write WARN with
  the `CREATE`-grant or administrator-creation advice and still falls back to
  `LAZYWF_VISIBILITY_DELAY_MS` ([Commit fence](docs/server-setup.md#commit-fence)).

## Upgrading to 0.5.0

0.5.0 gives a `binary`-family column one spelling, moves one refusal earlier, to where the rule is
loaded, stops an idle instance writing its status rows, adds one setting for how long the server may
hold a blocked dump write, stops treating a binlog dump that keeps receiving bytes as a dead one,
bounds a query-role statement that stops answering, ends the transaction group at a binlog INCIDENT
event like a commit, and keeps the status tick running when the source stops answering: the figures
are republished from memory inside an open source transaction and while the control connection is
down, while the instance-lock question still needs the control connection and so runs inside an open
source transaction only. A stop now gives way to a connect or a statement that cannot answer. What
each one changes, what you meet if you do nothing, and the way out:

* **an idle instance writes no status rows, so `lazy_wire_fire_status`.`updated_at` is the
  time of the row's last change, not a heartbeat.** The engine used to rewrite every row
  at least every 30 s whatever had changed; that rewrite is gone. A row goes to the table
  when what it carries moved — a rule row for its position, its `reset_state`, its
  `last_error` and `last_error_at`; the instance row (`rule = '*'`) for its position, its
  `server_identity` and its cursor, which means whether the row carries a cursor at all
  and the `file:pos` that cursor's text embeds. The run's first save and the shutdown save
  still write every row whole. `lag_ms` gates nothing on either row: it is a gauge that
  ages while the dump is merely reconnecting, so a gate on it would rewrite every row on
  every tick of an outage, and its value still rides every write made for another reason.
  A quiet, healthy instance therefore leaves its rows untouched — and this is the one
  change here that can break an **alert**: a rule that pages when `updated_at` is more
  than half a minute old now pages on every idle instance that is perfectly fine. Nothing
  about liveness comes from that table, and what an operator alerts on instead is `/livez`
  and `/readyz`, the instance lock, and `lazywf_source_silence_seconds` on `/metrics`, with
  `source_lag_seconds`, `stream_lag_ms` and `pending_keys` for delivery
  ([deployment → What to alert on](docs/deployment.md#what-to-alert-on)): `/status` and the
  gauges answer from memory, so they keep moving whatever the table does. Nothing to migrate
  — no column was added, renamed or retyped — and an idle row is a complete resume point:
  the position and the consumed set its last save wrote together are exactly the pair the
  next start continues from ([reference → Status](docs/reference.md#status)).
* **a backpressure pause no longer has to cost a binlog reconnect, once the server is told to wait.**
  `LAZYWF_NET_WRITE_TIMEOUT_MS` is new and nothing sets it: a run that sets no value sends no statement
  on its replication connection and holds exactly the dump it held before, so there is nothing to do on
  upgrade. It is for a run whose `LAZYWF_PENDING_BUDGET` pause can outlast the server's
  `net_write_timeout` (60 s by default on both families): during a pause nobody reads the dump socket,
  the server's write to it blocks, and when that wait outlasts the server's value the server ends the
  dump thread — a reconnect, and a re-read from the boundary, for a pause the engine chose. Set the
  value above the longest pause you expect and the stream survives it. It is a session setting of the
  replication connection only: no global, no other connection
  ([deployment → Timeouts](docs/deployment.md#timeouts-and-what-a-half-open-session-costs)).
* **a binlog dump that keeps receiving bytes is slow, not dead.** The stream's silence bound —
  `max(3 × LAZYWF_HEARTBEAT_MS, 15 s)` — used to mean *no complete event*, and the server sends no
  heartbeat while it is sending one, so a single event the link cannot carry inside the bound (a row
  with a large `BLOB`, a whole transaction in one compressed payload, a slow cross-region hop) was
  answered with a reconnect, a re-read of that same event from the boundary, and another reconnect: no
  progress. The watchdog now asks the socket whether it received anything before it calls the
  connection dead: bytes means the event is allowed to finish, nothing means the same WARN line and the
  same reconnect. Nothing to do — a stream that was thrashing on a large event simply stops, while a
  connection that really died is still found, within one bound of going quiet if it was idle and within
  two bounds of its last byte if it died mid-event
  ([deployment → Timeouts](docs/deployment.md#timeouts-and-what-a-half-open-session-costs)).
* **the status figures keep running when the source cannot answer; the instance-lock question
  needs the control connection.** The tick used to stop for the whole of reading one source
  transaction — a large event on a slow link can hold it open for minutes — and it stopped outright
  through an outage while the heal path held the fire gate parked after losing the control
  connection: no lock question, no fresh `/status` or gauges. It now runs on its own
  `LAZYWF_STATUS_MS` cadence in both states, and the two jobs of the tick separate cleanly. The
  **figures** — `/status` and the gauges — are republished from memory inside an open source
  transaction and while the control connection is down; a publish is never a write, it confirms
  nothing. The **instance-lock question** (`IS_USED_LOCK`) still needs the control connection, so it
  runs inside an open source transaction only: through a control outage it is not asked, and the
  status write of the tick, the config fence and reload and the source's clock question wait for the
  transaction to end with it, because they speak for a position. Nothing to do on upgrade. Two things
  look different from outside. The lag on `/status` and `/metrics` (`lazywf_binlog_lag_seconds`,
  `stream_lag_ms`) now rises through an outage of a source that had been **idle**, where it stood at
  `0`: the caught-up claim used to survive the round that read it, so an alert there can fire where
  it stayed silent. The status table is not one of these surfaces — a row moves only when its
  content changes, so its `lag_ms` is the value at its last write. And an instance that loses its
  lock while a long transaction is open exits sooner — within one `LAZYWF_STATUS_MS` plus that
  statement's 10 s bound — on the same `lost the instance lock \`<lock>\`` line it has always used
  ([deployment → Timeouts](docs/deployment.md#timeouts-and-what-a-half-open-session-costs),
  [deployment → What to alert on](docs/deployment.md#what-to-alert-on)).
* **a query-role statement that stops answering is bounded, probed, and retried.** Two faults are
  now named, both ending the flush as a retry — keys back in the buffer, the rule's position
  unmoved, no strike counted. A pool **checkout** that never gets a connection within **10 s** (the
  same bound the control statements carry) is one: the endpoint accepts sessions and answers none,
  and the driver's pool queue has no timer of its own. A statement of the query account that goes
  **quiet while it runs** is the other: after **10 s** with no answer the engine asks the same role,
  on a **fresh session of its own account** (`LAZYWF_QUERY_*` when set), one `SELECT 1` with **10 s**
  to answer. Any answer, an error included, leaves the statement running — a legitimately slow
  `keys_sql` is not a stall — and the asking starts again a period later; silence through the whole
  of the second bound ends the flush as the same retry. Neither number is a setting. The WARN is one
  line per episode and names which fault it is — `never got a connection within 10s` or `went
  silent` — so the gap between these lines, not the retries the flush already counts, is what you
  read. Nothing to do on upgrade: the retry preserves the keys and the position, so a stall costs a
  delay, not a loss
  ([deployment → Timeouts](docs/deployment.md#timeouts-and-what-a-half-open-session-costs)).
* **the source-silence signals say when the source stopped answering, not just when it stopped
  sending.** `/status` carries `source_silence_seconds` and `/metrics` the gauge
  `lazywf_source_silence_seconds`: the seconds since the source last **answered** a round trip — a
  control statement, the instance-lock ping, a fence step, a key query, a document select, a binlog
  item the dump delivered, or a liveness probe the query account answered — measured when `/status`
  is read, to one decimal. It is `0` while the source answers and rises while it is silent, which is
  the one surface that shows a peer that accepts connections and serves nothing while every other
  surface still looks healthy. The series is **absent** until the engine attaches the source — a
  process with no engine attached says nothing rather than a reassuring `0` — and a **target** that
  stopped answering ages nothing here. Alert on it standing above about 60 s for longer than you
  accept
  ([reference → Prometheus metrics](docs/reference.md#prometheus-metrics),
  [deployment → What to alert on](docs/deployment.md#what-to-alert-on)).
* **an INCIDENT event in the binlog ends the transaction group like a commit.** The source writes an
  INCIDENT when it changed data it could not log — a non-transactional statement that outgrew its
  statement cache, lost events. The engine ends the group the way a commit ends it: the boundary
  advances to the INCIDENT's position, its GTID joins the consumed set, the keys read before it are
  applied at the INCIDENT. One WARN names the position
  and, when there is one, the GTID: `INCIDENT event in the binlog: the source reports possibly lost
  changes`. Two signals count these events since startup: `/status` `binlog_incidents` and the
  counter `lazywf_binlog_incidents_total` (instance-wide, no labels). **lazywf does not reset rules
  or re-send targets because of an INCIDENT** — the keys of the changes the source could not log are
  unknown, and there is no automatic reset. What the operator does: read the source's error log, use
  the WARN and the two signals, and if a target must be made whole, request a reset of the affected
  rule by changing `reset_requested`
  ([reference → Status](docs/reference.md#status),
  [deployment → What to alert on](docs/deployment.md#what-to-alert-on)).
* **a stop gives way to a connect or a statement that cannot answer.** Nothing to do on upgrade. A
  SIGTERM that landed while the run was waiting on the binlog connect — a source that accepts the socket
  and completes no handshake — was noticed only when that connect gave up, after its 60 s. What the
  stop costs depends on how the control plane is answering when SIGTERM lands. A **slow but answering**
  one still finishes its statement and saves inside the grace: the stop drains, saves, releases and
  exits 0, as a healthy stop always did. A **parked or silent** one — a source that accepts the socket
  and answers nothing — costs the grace plus **one** control statement's bound at most, and neither
  the final save nor the lock release is asked: one WARN says
  `stopping with the control plane parked: …` and the positions stand where the last save left them.
  `LAZYWF_STOP_GRACE_MS` (10 s by default) still bounds the drain of running sends, and a send already on
  its way is awaited inside it; where the save behind it was the statement nobody could answer, the keys
  that went out since that save are sent again by the next start — the at-least-once a restart always is,
  so a stop through an outage costs a repeat, never a key. One more change rides on this bullet: an
  `idle()` housekeeping error — for example a lost instance lock discovered while the run sat idle
  between binlog rounds — is no longer logged and ignored; it now ends the process with **exit 1**,
  where before it was only a WARN. That includes the lost-instance-lock case, so a lock lost during
  an idle gap is a fatal exit, not a log line.
  ([deployment → Upgrades and restarts](docs/deployment.md#upgrades-and-restarts)).

## Undelivered keys

A key is dropped only when the target refuses it for good: it is refused five times while other
keys of the same actions go through. This is an exception to the general rule that a position
advances only after its actions met `expect`: the dropped key is given up and the rule's position
moves on, so one poison key cannot hold a rule forever. A whole-action refusal with no successful
key is different: nothing is dropped, the template or the target is at fault, and the action is
retried instead. Transient failures (connection errors, timeouts, 5xx, 408, 429, AWS throttling
codes, a Redis error reply, an SMTP 4xx reply, a retriable Kafka broker error, a RabbitMQ stream
publish code that says nothing, transient SQL errors) never drop a key: it stays pending and the
rule retries it with backoff.

A dropped key is named in the rule's `last_error` (`/status`, `lazy_wire_fire_status`), in its
short form with the key cut at 200 characters. With `LAZYWF_LOG_FORMAT=json` it is also one WARN
event per key, on the event target `lazywf::undelivered`:

```json
{"timestamp":"2026-11-02T10:15:04.123456Z","level":"WARN","fields":{"message":"undelivered key dropped","rule":"orders_sync","target":"search","key":"42","reason":"400 Bad Request: document is not valid","strikes":5},"target":"lazywf::undelivered"}
```

Fields: `rule` the rule name; `target` the target's name in the configuration; `key` the full
key, without the former 200-character truncation. For a trigger key it is whatever the rule's key
template renders; `keys_sql`, snapshot and stray keys come from those configured sources. A
template that renders a whole row puts that row in the key; the key is not scrubbed.
JSON strings escape control characters and quotes as required by JSON; the text log format uses
the logging layer's escaping so a key remains on one log line. `reason` is the last refusal after
the target's secret scrub; `strikes` the number of refusals at the drop (5); `timestamp` supplied
by the logging layer. The `op` (insert, update or delete) is not logged: a flush merges the keys
of all triggers. There is no document payload and nothing is stored: the record is metadata only,
and the operator's log pipeline is the durable trail. To filter for dropped keys in a log pipeline,
match the top-level `target` `lazywf::undelivered`. The event is WARN, so a `RUST_LOG` of `error`
hides it.

The strikes live in memory only: after a restart the same key can be dropped and recorded again,
so record production is at-least-once. Route `lazywf::undelivered` to a durable store, alert on
`lazywf_dropped_keys_total`, and replay or reset by hand if a target must be made whole.

## Operations

* The production lines are together in [docs/deployment.md](docs/deployment.md): one active instance
  per schema and instance name and what a standby does while it waits, the source server's binlog
  settings and timeouts and what a half-open session costs, what to alert on from `/metrics` and
  `/status`, and what survives a restart.
* SIGTERM stops gracefully: running actions finish (up to `LAZYWF_STOP_GRACE_MS`), the final position
  save and instance-lock release share one 10 s control-statement bound, and the bounded exit tail
  follows (2 s for each disconnect and the runtime shutdown). A clean stop exits 0; if the shared
  bound expires, positions stay at the last successful save and the next start resends the keys sent
  since. A non-zero exit means a real failure (bad configuration, lost instance lock,
  missing privileges), and three of them name themselves as they happen: a SIGTERM handler that
  cannot be registered is a startup failure — the log line
  `configuration error: registering the SIGTERM handler: <reason>` and exit 2, the code a bad
  configuration gets, because an engine that cannot be told to stop must not run — a panicked
  engine task prints `lazywf: the engine task panicked; see the message above` on stderr before
  exit 1 — and an endpoint listener the machine will not bind, `LAZYWF_HEALTH_ADDR` or
  `LAZYWF_METRICS_ADDR` on a port already in use or not permitted, is one ERROR naming the
  variable, the address and the OS error before exit 1, with no retry, because probes answered by
  whoever else holds the port are worse than a node that stops
  ([the listeners](docs/reference.md#status)). Every other exit code is unchanged.
* `/livez`: the main loop turns — a control statement of the engine's own that never answers cannot
  take it down: the stream keeps going and container health stays green through such a stall
  ([the control connection](docs/reference.md#the-control-connection)). `/readyz`: this instance is
  active and streaming. `/status`:
  per rule the position, lag, pending keys, reset state, counters and errors (JSON,
  [the fields](docs/reference.md#status)); with `LAZYWF_HEALTH_TOKEN` set it answers 401 with
  `WWW-Authenticate: Bearer` unless the request carries `Authorization: Bearer <token>`
  (`/livez` and `/readyz` never ask for it, and `/metrics` on its own listener takes the same
  token). `lazywf healthcheck` probes `/livez` for container health checks, so a health token
  never breaks container health.
* `SELECT * FROM lazy_wire_fire_status`: positions, lag, `reset_state`, `last_error`.
* `UPDATE lazy_wire_fire_rule SET reset_requested = NOW(6) WHERE name = …` re-runs a rule's reset
  steps. The column is the operator's request stamp and the tool never writes it: the row event that
  **changes** its value is the request, so an insert or a delete of the rule row is not one, a write
  that leaves the value as it was is not one, and a stamp nobody touched asks for nothing. A stamp
  raised while a reset that started on its own is still running buys one more walk of the steps when
  that run finishes (at-least-once, like every step); one whose run the process died in is taken up
  at its saved step, requested or not
  ([Reset steps](docs/reference.md#reset-steps)).
* A new rule's first reset runs its reset steps in the background; a `for_each: snapshot` step
  reads every key of `snapshot_keys_sql`, so on a large source the destination matches only as
  that goes. Watch it in the `reset` field of `/status` (`pending: …`, `running: step i/n …`,
  `done: …`); the log says `reset step N: K keys in the snapshot`.

Under a supervisor: environment for the DSN and secrets, a health address on 127.0.0.1, an
instance name, SIGTERM to stop.

Inside a container, the default health address `127.0.0.1:8081` is the container's own loopback.
To query `/status` from the host: run with host networking (port 8081 free), or set
`LAZYWF_HEALTH_ADDR=0.0.0.0:8081` and publish `-p 127.0.0.1:8081:8081`.
`docker exec <name> /lazywf healthcheck` needs neither. With a health token the pattern on top of
that is `-e LAZYWF_HEALTH_TOKEN=…`, or
`-e LAZYWF_HEALTH_TOKEN_FILE=/run/secrets/lazywf_health_token` for a mounted file (the path is
plain and the value literal: no `env://` / `file://` grammar here). The health port stays published
to loopback only, and the token is handed to the readers that send
`-H 'Authorization: Bearer <token>'` (curl, or a reverse proxy in front that adds the header); the
same token gates `/metrics` on its own port the same way, and the image's `HEALTHCHECK` runs
`lazywf healthcheck` inside the container against `/livez`, so container health never needs the
token.

## Image

```sh
docker pull ghcr.io/kirmorozov/lazy-wire-fire:edge
docker run -d --name lazywf -e LAZYWF_DSN=mysql://lazywf:secret@db:3306/app ghcr.io/kirmorozov/lazy-wire-fire:edge
```

| | |
|---|---|
| platforms | `linux/amd64`, `linux/arm64`: one static musl binary `/lazywf`, cross-compiled (cargo-zigbuild) |
| base | `gcr.io/distroless/static-debian12:nonroot`, pinned by digest: uid 65532, no shell, no package manager |
| health | `HEALTHCHECK` runs `lazywf healthcheck` (`/livez` on `LAZYWF_HEALTH_ADDR`, inside the container by default) |
| tags | `edge`: the latest `main`; `sha-<commit>`: every build, the newest 20 kept; releases: `X.Y.Z`, `X.Y`, `X` (not for `0.x`), `latest` |
| attestations | BuildKit provenance (`mode=max`) and SBOM (Debian packages and crates), a signed GitHub build provenance |

```sh
gh attestation verify oci://ghcr.io/kirmorozov/lazy-wire-fire:edge --owner kirmorozov
docker buildx imagetools inspect ghcr.io/kirmorozov/lazy-wire-fire:edge --format '{{json .SBOM}}'
```

Releases: bump `version` in `Cargo.toml`, merge, push a `vX.Y.Z` tag. CI publishes it once every
blocking job passes, the search engines included, and fails it when `lazywf --version` does not
match the tag. Pre-release tags (`v1.2.0-rc.1`) publish only `1.2.0-rc.1`. What a release may change
without a new major version, and what an operator does by hand at an upgrade because the tool runs
no migration, is the contract in [docs/compatibility.md](docs/compatibility.md).

## Supported servers

Every vendor-supported LTS line at its latest build, each product's current GA, the lines Amazon
RDS / Aurora still run after their community end of life, and the newest MariaDB pre-release.
The whole integration suite runs on each, one CI runner per server; every tier but `pre-release`
blocks `edge` and releases. Builds are pinned exactly in
[docker-compose.test.yml](docker-compose.test.yml) (the pre-release by digest).

| product | line | tested build | tier | vendor support ends (as of 2026-10-25) |
|---|---|---|---|---|
| MySQL | 8.0 | 8.0.46 (final) | AWS-only (RDS / Aurora 8.0), GTID off, blocking | community: April 2026; RDS Extended Support: 2029-07-31; Aurora MySQL 3: standard 2028-04-30, Extended Support 2029-07-31 |
| MySQL | 8.4 LTS | 8.4.13 | LTS, blocking | Premier 2029-04-30, Extended 2032-04-30 (third-party dates, from Oracle's 5 + 3 year rule) |
| MySQL | 9.7 LTS | 9.7.4 | LTS, blocking | Premier 2031-04-30, Extended 2034-04-30 (third-party dates, from Oracle's 5 + 3 year rule) |
| MySQL | 26.10 Innovation | 26.10.0 | GA, blocking | with the next Innovation release (no fixed date) |
| Percona Server | 8.4 LTS | 8.4.11-12 | LTS, blocking | end of life 2032-04-30 (its table also lists 2029-04-30 under "extended support") |
| Percona Server | 9.7 LTS | 9.7.2-3 | LTS, blocking | end of life 2034-04-21 (its table also lists 2031-04-21 under "extended support") |
| MariaDB | 10.6 | 10.6.28 (final) | AWS-only (RDS), blocking until 2026-12-31 | community: 2026-07-06; RDS standard support: 2026-12-31 |
| MariaDB | 10.11 LTS | 10.11.20 | LTS, blocking | 2028-02-16 |
| MariaDB | 11.4 LTS | 11.4.14 | LTS, blocking | 2029-05-29 |
| MariaDB | 11.4 (short row images) | 11.4.13 | LTS, blocking | 2029-05-29 |
| MariaDB | 11.8 LTS | 11.8.10 | LTS, blocking | 2028-06-04 |
| MariaDB | 12.3 LTS | 12.3.4 | LTS, blocking | 2029-06-12 |
| MariaDB | 13.0 rolling | 13.0.2 | GA, blocking | Q4 2026 |
| MariaDB | 13.1 | 13.1.2 | GA, blocking | Q1 2027 (policy page) |
| MariaDB | 13.2 | 13.2.1-rc | pre-release, advisory | pre-release; GA date unknown |

Also supported: Amazon RDS for MySQL and MariaDB, and Aurora MySQL, on the lines above; setup in [docs/server-setup.md](docs/server-setup.md#amazon-rds-and-aurora).
AWS offers only some of them: RDS for MySQL 8.4 and 8.0, RDS for MariaDB 10.6 to 12.3, Aurora
MySQL 3 (8.0) and 8.4. Lifecycle pages: [MySQL](https://dev.mysql.com/doc/en/mysql-releases.html),
[Percona](https://www.percona.com/services/policies/percona-software-support-lifecycle),
[MariaDB](https://mariadb.org/about/),
[RDS for MySQL](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/MySQL.Concepts.VersionMgmt.html),
[RDS for MariaDB](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/MariaDB.Concepts.VersionMgmt.html),
[Aurora MySQL](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraMySQLReleaseNotes/AuroraMySQL.release-calendars.html).

MySQL and Percona publish no pre-release in a registry (MySQL early access ships as downloads
only), so they have no advisory job. The advisory line is MariaDB's newest pre-release, which
`make test-prerelease` runs locally as the same run `make test-matrix` is
([Development](#development)). An advisory job that fails shows as a warning in the run and its
summary, and blocks nothing. MySQL and Percona run with GTIDs on, except MySQL 8.0: off, as in
RDS for MySQL's default parameter group, so it also tests the commit fence.
On a MySQL-family server without GTIDs (Oracle MySQL and Percona Server) the visibility fence is
the commit fence — one write to lazywf's own table, exact when commits are in binlog order, with a
`LAZYWF_VISIBILITY_DELAY_MS` fallback ([server setup](docs/server-setup.md#binlog-settings)).
Some MariaDB patch lines leave generated columns of either kind (`VIRTUAL` or `STORED`) out of
their `UPDATE` and `DELETE` row images — the server's own behaviour — while the table map still
names them,
so such an image holds fewer values than the table has columns. What lazywf does with one is decided
from the event, never from the server's version: the values are paired with the columns by the image's
**own present-columns bitmap** (the table column the event says each value stands in), so where it says
the omitted columns are exactly the table's generated ones, every value is read as its own column and
the trigger marks as usual — including a column standing behind the first generated one.
A trigger that reads one of the omitted columns, or whose key is a
Handlebars template that can render the whole row, has that **row** refused for that trigger — no key,
no `keys_sql` lookup and no delete — warned about once per rule and trigger and carried as the rule's
`last_error`; the rows the server did describe are untouched. Any other short image (a session running
`binlog_row_image=MINIMAL`, a partial-JSON image) says nothing about what it left out, and its rows are
refused the same way rather than read by position, which is what used to key a row on its neighbour's
value. Measured on 2026-12-01: MariaDB 11.4.13, 11.8.9 and 12.3.3 omit those columns, and 11.4.14,
11.8.10, 12.3.4, 13.1.2 and 13.2.1-rc write them; MySQL, Percona and MariaDB before 11.4 write them
too, so their images are complete and nothing is refused. Nothing is refused at load any more, and a
`STORED` column is left out like a `VIRTUAL` one where they are omitted, so a rule cannot key on it
there either ([reference → Triggers](docs/reference.md#triggers)).

The 11.4 line runs twice, deliberately: once at the current patch, whose images are complete, and
once pinned at **11.4.13** — the last 11.4 patch that leaves that projection out, so the per-row
path above stays proven in CI rather than only on a build someone happens to keep. That pin is the
line's purpose, not a version to age, and Dependabot cannot guard it: its patch proposals address
the shared `mariadb` dependency name, which the full-image 11.4 line uses too. The guard is a
canary instead: that one matrix entry sets `LAZYWF_TEST_EXPECT_SHORT_IMAGES=1`, and the suite then
fails with `the line no longer writes short images and its pin was moved` the moment the pinned
image writes full `UPDATE` images again — so a bump of that pin arrives red, by design
([the compose note](docker-compose.test.yml), [Development](#development)).

Dropped as end of life: Percona Server 8.0 (no RDS edition). MariaDB 10.6 leaves the matrix after
2026-12-31.

## Supported targets

Where actions go — one row per target kind. The full endpoint forms, limits, resets and delivery
contracts are in [docs/reference.md](docs/reference.md#targets); the images are pinned in
[docker-compose.test.yml](docker-compose.test.yml).

| target | `kind` | endpoint | one action is | per-key answer | stray cleanup | credentials | tested against |
|---|---|---|---|---|---|---|---|
| HTTP endpoint: webhooks, Elasticsearch / OpenSearch, Varnish | `http` (also `https`, or empty), and the auth variants `http.basic`, `http.bearer`, `http.header` ([targets](docs/reference.md#targets)) | `http(s)://host:port[/prefix]`, or, for these four kinds, one `env://` / `file://` reference whose value is the whole URL ([secret http endpoints](docs/reference.md#secret-http-endpoints)) | one HTTP request, optionally signed ([webhook signing](docs/reference.md#webhook-signing)) | for the action | allowed | the auth variants' credential `vars` (`vars.password`, `vars.token`, `vars.value`): `env://` / `file://` references; a nonempty literal is refused, but `http.basic` password, `http.bearer` token and `http.header` value accept an empty string; the names `vars.username` (a literal or a reference) and `vars.header` (a literal, used as written); the plain four kinds can also carry an OAuth 2.0 access token, `vars.oauth` ([OAuth access tokens](docs/reference.md#oauth-access-tokens)); the signing secret `vars.sign_secret_ref`: a reference only | OpenSearch 2.19, Elasticsearch 7.17 / 8.17 (security on), Varnish 7.6 — CI |
| S3 API | `http.s3` ([targets](docs/reference.md#targets)) | the service URL, optional (derived from `vars` when empty) | one signed S3 request | for the action | allowed | `access_key_ref` / `secret_key_ref` (references only; optional `session_token_ref`), else the [AWS default chain](docs/reference.md#aws-credentials) | versitygw 1.10 — CI |
| Redis / Valkey, Streams included | `redis` ([targets](docs/reference.md#targets)) | `host:port/db` or `host:port` (or `redis://` / `rediss://` with an optional `/db`, default 0) | one Redis command | for the action | allowed | `vars.password` (a reference only), optional `vars.username` for ACLs (a literal or a reference) | Redis 7.4, Valkey 8.1 — CI |
| MySQL / MariaDB | `mysql` (also `mariadb`) ([SQL targets](docs/reference.md#sql-targets)) | `host:port/database` | one SQL statement | for the action | allowed | `vars.username` (a literal or a reference), `vars.password` (a reference only) | MySQL 8.4 — CI |
| PostgreSQL | `pgsql` (also `postgres`, `postgresql`) ([SQL targets](docs/reference.md#sql-targets)) | `host:port/database` | one SQL statement | for the action | allowed | `vars.username` (a literal or a reference), `vars.password` (a reference only) | PostgreSQL 17 — CI |
| Amazon SQS | `sqs` ([SQS targets](docs/reference.md#sqs-targets)) | `aws-sqs://[<region>/]<account-id>/<queue-name>` | one `SendMessageBatch` | per entry, per key | refused at load (append-only); a purging `once` step (`PurgeQueue`) loads, and one WARN names what it costs | as `http.s3`; never in the URL | ElasticMQ 1.6 — CI (release gate) |
| Amazon Kinesis Data Streams | `kinesis` ([Kinesis targets](docs/reference.md#kinesis-targets)) | `aws-kinesis://[<region>/]<stream-name>` | one `PutRecords` | per record, per key | refused at load (append-only); a stream-deleting `once` step (`DeleteStream`) loads, and one WARN names what it costs | as `http.s3`; never in the URL | kinesis-mock 0.2 — CI (release gate) |
| AWS Lambda | `lambda` ([Lambda targets](docs/reference.md#lambda-targets)) | `aws-lambda://[<region>/]<function-name>[:<qualifier>]` (`?invocation=sync\|event`) | one `Invoke` | per item: the result's `batchItemFailures` | refused at load (a function cannot list its invocations) | as `http.s3`; never in the URL | a stand-in Invoke service — CI |
| Amazon EventBridge | `eventbridge` ([EventBridge targets](docs/reference.md#eventbridge-targets)) | `aws-eventbridge://[<region>/]<event-bus-name-or-arn>` | one `PutEvents` | per entry, per key | refused at load (append-only); a bus-deleting `once` step (`DeleteEventBus`) loads, and one WARN names what it costs | as `http.s3`; never in the URL | moto 5.2.5 — CI (release gate) |
| Amazon SNS | `sns` ([SNS targets](docs/reference.md#sns-targets)) | `aws-sns://[<region>/]<account-id>/<topic-name>` | one `PublishBatch` | per entry, per key | refused at load (append-only); a topic-deleting `once` step (`DeleteTopic`) loads, and one WARN names what it costs | as `http.s3`; never in the URL | moto 5.2.5 — CI (release gate) |
| AMQP 0-9-1 broker | `amqp` ([AMQP targets](docs/reference.md#amqp-targets)) | `amqp(s)://host[:port][/vhost]` | one confirmed publish | for the action (one message per action: `fire_per = key`) | refused at load (append-only) | `vars.username` (a literal or a reference), `vars.password` (a reference only); never in the URL | RabbitMQ 4.3 — CI (release gate) |
| SMTP server | `smtp` ([SMTP targets](docs/reference.md#smtp-targets)) | `smtp(s)://host[:port]` (587 / 465 by default) | one mail | for the action (one message per action: `fire_per = key`) | refused at load (append-only) | `vars.username` (a literal or a reference), `vars.password` (a reference only); never in the URL | Mailpit 1.33 — CI (release gate) |
| Google Cloud Pub/Sub | `pubsub` ([Pub/Sub targets](docs/reference.md#pubsub-targets)) | `gc-pubsub://<project>/<topic>` | one `topics.publish` | for the action | refused at load (append-only; publish-only reset steps) | `vars.credentials_ref` (reference only), else Application Default Credentials; never in the URL | the Pub/Sub emulator — CI (release gate) |
| Kafka-protocol broker (Apache Kafka, Redpanda, MSK, Event Hubs) | `kafka` ([Kafka targets](docs/reference.md#kafka-targets)) | `kafka(s)://<broker>[:port][,<broker>[:port]…]/<topic>` | one produce of a batch of records | per record, per key | refused at load (append-only; a listing is refused too) | `vars.sasl` (`plain`, `scram-sha-256` / `scram_sha_256`, `scram-sha-512` / `scram_sha_512`) with `vars.username` (a literal or a reference) and `vars.password` (a reference only); never in the URL | Redpanda 26.1.20 — CI (release gate) |
| RabbitMQ stream (native stream protocol, super streams included) | `rabbitmq-stream` ([RabbitMQ stream targets](docs/reference.md#rabbitmq-stream-targets)) | `rabbitmq-stream://<host>[:port]/[<vhost>/]<stream>`, or `rabbitmq-stream+tls://…` for TLS (5552 / 5551) | one publish batch of records | per record, per key | refused at load (append-only; a listing is refused too) | `vars.username` (a literal or a reference) and `vars.password` (a reference only); never in the URL | RabbitMQ 4.3 with the stream plugin — CI (release gate) |
| Azure Service Bus (queues, topics) | `servicebus` ([Service Bus targets](docs/reference.md#service-bus-targets)) | `sb://<namespace>.servicebus.windows.net/<queue-or-topic>` (a local broker: `sb://<host>:<port>/<address>`) | one batch of messages over AMQP 1.0, TLS on 5671, a disposition awaited per message | per message, per key | refused at load (append-only; a listing is refused too) | `vars.key_name` with `vars.key` (a reference only) for a SAS token over `$cbs`, or `vars.username` with `vars.password` (a reference only) for SASL PLAIN on a broker without CBS; no Entra ID; never in the URL | RabbitMQ 4.3 answering AMQP 1.0 on its 5672 (SASL PLAIN; no local broker has a `$cbs` node) — CI (release gate) |
| gRPC server (bidirectional streaming, per-item acks) | `grpc` ([gRPC targets](docs/reference.md#grpc-targets)) | `grpc(s)://<host>[:port]/<package.Service>/<Method>` (default ports 80 / 443) | one `Envelope` of items written onto one long-lived bidirectional stream per endpoint | per item, per key: an acknowledgement matched by sequence number and verified by hash | refused at load (append-only; a listing is refused too) | `vars.token` as a bearer credential (a reference only, `env://` / `file://`); the schema is `vars.descriptor_set` (a `file://` reference) with `vars.item_type`; never in the URL | the suite's own in-process gRPC server (`make test-grpc` — CI: the unit job) |

The append-only kinds and `lambda` refuse a stray cleanup at load, and `pubsub` refuses a `once` or
`snapshot` step that is not a publish; no other kind refuses a reset step. The four AWS kinds that
can purge carry out a purge-like `once` step — its text naming `PurgeQueue`, `DeleteStream`,
`DeleteEventBus` or `DeleteTopic` — and say what it costs: the load logs one WARN per such step,
naming the rule, the step, the kind, the action and what the action drops, when the rule is new or
its steps change ([Reset steps](docs/reference.md#reset-steps)).

## Development

```sh
make test                      # unit tests
make test-grpc                 # the grpc streaming suite alone (the kind's client against an in-process h2 server; `make test` runs it too)
make servers                   # MySQL 8.4, MariaDB 10.11, Redis, Valkey, PostgreSQL, S3 (docker)
make test-e2e                  # integration tests on MySQL 8.4; test-e2e-all: MySQL 8.4 and MariaDB 10.11, and on each the twelve unit tests that need a live server
make test-matrix               # every other blocking line of "Supported servers", one at a time
make test-prerelease           # the advisory pre-release line (MariaDB 13.2.1-rc, compose profile `prerelease`): `test-matrix` with that one server
make test-e2e-search           # OpenSearch, Elasticsearch 7 and 8, one at a time
make test-e2e-queues           # SQS, Kinesis, AMQP, Service Bus, RabbitMQ Streams, Pub/Sub, SMTP, Kafka, EventBridge and SNS against their emulators (the sqs, kinesis, amqp, pubsub, smtp, kafka, eventbridge and sns compose profiles; the servicebus flows ride the amqp profile's RabbitMQ, whose listener answers AMQP 1.0 too, and the rabbitmq-stream flows its stream plugin on port 5552)
make test-e2e-pgsrc            # the pgoutput source tests (`pg_*`) against the opt-in `pgsrc` service: a PostgreSQL 17 with wal_level=logical, its own container (not started by `make servers`) — the engine cannot read a PostgreSQL source yet; CI's postgres-src job is advisory
make test-e2e-purge            # the purged-binlog reset tests (`purged_binlog_*`) against the opt-in `mysql84purge` service: a MySQL 8.4 of the tests' own (same image and server options as `mysql84`, its own named volume), its own container (not started by `make servers`) — these tests run real `PURGE BINARY LOGS`, so the server they purge exists for the run alone and no shared server loses a file another session's engine is reading; CI's `mysql-purge` job is advisory
make bench                     # opt-in time-to-synced benchmark (details below)
make coverage                  # unit tests, the e2e suite, the queue kinds, `grpc_stream`, `reserved` and `log_secrets` under cargo-llvm-cov 0.9.1 into tmp/coverage (informational, not a gate; the instrumented build and its profile data stay in this checkout's own tmp/llvm-cov-target, so a report sees only this tree's binaries — COV_TARGET_DIR moves it)
docker buildx build -t lazywf:dev --load .   # static musl binary on distroless
make docker-smoke docker-e2e   # the loaded lazywf:dev: no shell, uid 65532; a row fires through Redis
```

Twelve of the unit tests build a real `Engine` and so need a server: the fire gate's last-instant
read, the bound on a flush's allocations, the `load_docs` chunk, and the four XA commit-fence tests.
Without `LAZYWF_TEST_DSN` they skip, which is all `make test` and CI's unit job ever showed them —
so `test-e2e-all` runs them on each server's own DSN, before that server's e2e run and inside the
same suite lock, under `LAZYWF_TEST_REQUIRE_DSN=1`: on such a run a gated test that finds no DSN
**fails** rather than passing by skipping (`crate::test_dsn`, which has a test of its own, so
neither direction of the flag can pass vacuously). A test that skips for a reason of its own keeps
its skip and its own message: one half of the XA commit fence belongs to the other flavor and says
so.

**Benchmark.** `make bench` runs the opt-in time-to-synced benchmark: from the client's commit to
sink visibility and to confirmation on `/status` via `confirmed_through`. Its tests are ignored in
ordinary runs and CI; the runner takes the suite lock and, by default, starts and stops the servers
it needs. Output goes to `target/bench` (`BENCH_OUT` overrides it). `BENCH_SERVER` selects `mysql84`,
`mariadb1011` or `both`, `BENCH_LEGS` selects the legs, `BENCH_N_A`, `BENCH_N_B`, `BENCH_N_C` and
`BENCH_N_D` set sample counts, and `BENCH_WARMUP` and `BENCH_WARMUP_D` set warmups.
`python3 scripts/bench-report.py` turns the CSVs into nearest-rank percentile tables.

Both the dev and the test profile compile this crate with `debug = "line-tables-only"`
(`Cargo.toml`): a failing test's backtrace keeps its file and line, and the crate's own `rustc` peak
drops by about a quarter, which is what lets `make test` fit a shared host. The release profile is
its own and the published binary is untouched by it.

The integer key sets have two backends: a hash set by default, and 64-bit roaring bitmaps
behind the `roaring` Cargo feature (`cargo build --release --features roaring`). `make test`
and `make lint` cover both; `make test-roaring` the roaring one alone. The roaring backend
pays on very large dense resets and snapshots (a million consecutive ids take under 300 KB,
against about 19 MB in the hash set) but costs more for sparse ids (about 212 bytes per
key); the default is what the integration suite and the published image use.

On macOS the test servers (`make servers`) need Docker. On Windows, develop inside WSL 2, with
Docker for the test servers.

The compose project these targets bring up has fixed container names and fixed host ports, so it is
one host's resource rather than a run's own: every target that brings it up or runs its tests
against it — `servers`, `servers-down`, `bench`, `test-e2e`, `test-e2e-all`, `test-e2e-search`,
`test-e2e-queues`, `test-e2e-pgsrc`, `test-e2e-purge`, `test-chaos`, `test-chaos-all`, `test-matrix`
(`test-prerelease` delegates to it), `coverage-e2e`, `docker-e2e` — holds one **suite lock** for its
whole body, `up`, tests and teardown alike, so two runs take turns instead of colliding on a port or
recreating each other's containers. The lock is `tmp/out/lwf-heavy-suite.lock` of the main checkout
(`SUITE_LOCK=` moves it), which is why the worktrees of one repository queue behind each other;
`make` prints what it is waiting for, and a caller that already holds the lock —
`LWF_HEAVY_HELD=1`, or the file open on an inherited descriptor — is never made to wait for itself.
An ad-hoc command on that project — the `up` / `rm` / `down` someone runs by hand — goes through
`scripts/compose-suite.sh <compose args>`, which takes the same lock and then runs
`docker compose -f docker-compose.test.yml` with your arguments
(`scripts/compose-suite.sh --profile eventbridge --profile sns up -d --wait moto`); a plain
`docker compose` on that file skips the lock and can recreate the containers a running suite is
talking to. `scripts/suite-lock.sh <command>` is the same lock around any other command that owns the
project. Neither one wraps a `make` test target or the suite's own helper: those take the lock
themselves. The moto emulator the EventBridge and SNS tests use has a compose **healthcheck**, so
`up -d --wait moto` returns when it *answers* rather than when its process started (its import of
botocore is what takes the seconds), and the suite's in-test wait carries the same 120 s budget as the
fallback for a server started without `--wait`.

A wait in either suite is never a fixed timeout: `common::deadline` multiplies an idle box's
allowance by a factor the harness measures **while the suite runs** — the slowest of the server's
round trip, the host's load per core, and the host's IO stall share (`/proc/pressure/io`'s
`some avg10`, which is the one the first two can hide: a box stalled on a disk can answer queries in
milliseconds and look idle), the highest sample of the last 45 s, clamped to 1..8;
`LAZYWF_TEST_WAIT_SCALE` states the factor instead of measuring it (`tests/common/mod.rs`'s
`wait_scale`). And a round that waits for a rule's status row to reach a drain checkpoint takes that
checkpoint from `SHOW MASTER STATUS` **before** its last watched write, not after it: the checkpoint
counts every byte the server has written since, the bytes of the tool's own status writes included,
while a rule's position stops at the last transaction that touched anything but the status table —
so a checkpoint taken behind the round's last write names a position the row is forbidden to
publish, and the drain waits for it until it times out with every key delivered and nothing pending.

A test's other harness choices follow the same rule of asking the host rather than a constant. A
sampler phase may claim only the rows committed at or before **its own** checkpoint, so a seed whose
writes straddle one registers a phase per side. A bound compared against the cost of a write is
measured by `common::measured_write_cost` — the widest of `txns` commits of `rows` rows, into a table
no rule of the test watches, with the historical constant kept as the floor — so a burst gates on
what the host charges for a commit at that moment. And a boot that died before it was ready on the
engine's own `control statement \`…\` did not answer within 10s` fatal is restarted **twice** by the
start helpers (`fault::BOOT_CONTROL_RESTARTS`), because that fatal is the supervisor's answer to a
stalled startup rather than the subject of a test; each restart first closes the sessions the dead
boot left queued (`fault::kill_queued_sessions`), or the next attempt stands behind the metadata-lock
queue of an engine that no longer exists. A death after the instance was ready is never restarted:
that one is the seed's own subject and is reported as it is.

CI ([ci.yml](.github/workflows/ci.yml)) runs on every push and pull request, weekly and on demand:
lint, unit tests (with the grpc streaming suite: `make test` runs `make test-grpc`), the integration
suite on the default servers (Varnish included; the twelve unit tests that need a live server run
there too, one run per server, so one that skipped fails CI), on every other server (one runner
each, the MariaDB pre-release advisory), with the search engines, with the queue emulators (SQS,
Kinesis, AMQP, Service Bus, RabbitMQ Streams, Pub/Sub, SMTP, Kafka (Redpanda), EventBridge (moto)
and SNS (moto)), with the PostgreSQL source tests (`make test-e2e-pgsrc` in the advisory
`postgres-src` job: the pgoutput `pg_*` tests against a logical-decoding PostgreSQL 17 — the engine
cannot read a PG source yet), with the purged-binlog reset tests (`make test-e2e-purge` in the
advisory `mysql-purge` job: the `purged_binlog_*` tests, which run real `PURGE BINARY LOGS` on a
throwaway MySQL 8.4 of their own), and the image for both platforms. Two jobs run on narrower
triggers: the `coverage (informational)` job (pull requests and pushes to `main`; `make coverage` —
the unit tests and every suite that talks to a server, merged into one table in the job summary, the
lcov and HTML in the `coverage` artifact for 14 days; the queue emulators come up and go away inside
`make coverage-e2e`, which holds the suite lock for its whole run) and the weekly `lazyview rev
(advisory)` job (`lazyview-rev`: it reads the `rev` pinned in `Cargo.toml`, compares it with
lazyview's `main` and writes a step summary saying how far behind the pin is and to bump it;
`continue-on-error`, so it never goes red — a rev that builds, lints and passes the suite here is
proven, and being behind is information, not a failure). Two more workflows run on their own
schedules and never on a pull request.
[chaos.yml](.github/workflows/chaos.yml) runs `make test-chaos-all` — the chaos suite
(`tests/chaos.rs`: the engine as a child process behind in-process fault proxies) on MySQL 8.4 and
MariaDB 10.11 — nightly, on every push to `main`, and on demand, and uploads `chaos.log`, the
engine children's logs under `tmp/out/chaos/` and the server logs as the `chaos-logs` artifact for
14 days; it is its own workflow file rather than jobs in `ci.yml`, so a red chaos run reports
itself and blocks no publish.
[security-advisories.yml](.github/workflows/security-advisories.yml) is the daily RustSec scan —
`cargo-deny check advisories` (a pinned, checksum-verified binary) over `Cargo.lock` with
[deny.toml](deny.toml) — daily, on demand, and again in no publish `needs`: it gates no PR. A
finding makes the job red and its step summary names each advisory, its crate and pinned version,
its kind and severity, the fix cargo-deny offers and the path that pulls it in; `deny.toml` carries
`[advisories]` only and `ignore = []`, an entry in that list being the owner's decision. Pushes to
`main` publish `edge` once every blocking job passes; `v*` tags a release, which also needs the
search engines and the queue emulators. Dependabot bumps actions, crates, base images and the test
servers' patch builds weekly.

What this tool shares with [lazyview](https://github.com/kirmorozov/lazyview) — the binlog reader,
the source seam (GTID sets, Percona), the dedup core, both SQL planners, the catalog, the datum, the
commit fence, the integer key set and the OpenTelemetry module — is the `lazyview` **crate**: a git
dependency pinned to one rev in `Cargo.toml`, taken with `default-features = false` plus the features
named there. The default features are lazyview's `service` half — its run loop, its CLI, its metrics —
and that is the half lazywf writes for itself; `otel-otlp` is how the tracing seam reaches the OTLP
exporter the host configures. lazyview is MIT, the same license and the same author as this repo, and
nothing of it is vendored, patched or forked: there is no lock file to keep in step and no sync script
to run. `cargo` fetches the pinned rev, and `make lint` and `make test` are what prove that rev builds
and links with this tool. To take a lazyview change, bump `rev` in `Cargo.toml` and run those checks:
nothing to re-copy and nothing to re-record. The pin is the only thing here that can be moved, so a
fix to shared code lands in lazyview first — and so does a fix for shared code that breaks under one
of this host's cargo feature choices (lazyview's `json_canonical` was made feature-independent at
exactly such a case).

`Cargo.toml` names `lazyview` twice and it is still the one dependency: the `[dev-dependencies]` entry
adds only lazyview's `testkit` feature, which the row tests need to build the reader's own
`DecodedRows` (`ColumnMap::for_test_table` and `ImageColumns::from_ordinals` are visible only under
that feature or `cfg(test)`, so a shipping build of the dependency carries no fixture builder). And
the `roaring` feature is `roaring = ["lazyview/roaring"]`: it switches on lazyview's own feature of
that name on the dependency instead of pulling the `roaring` crate as one of this repo's, because
after the switch no file here names `roaring::` at all.

Five of the dependency's groups are used by the engine: the binlog reader, the commit fence
(`lazyview::fence`, used by `src/engine.rs`, `src/action.rs` and `src/main.rs`), the dedup core
(`lazyview::dedup`: its `Buffer` is what the engine's per-rule flush buffer wraps, and its ids back
the rule keys, which `src/keyspace.rs` maps from text onto the core's id spaces), the integer key set
(`lazyview::intset::IntSet`, the set the core's integer spaces keep their numbers in) and the
OpenTelemetry module (`lazyview::otel`), whose spans the reader opens and which reads nothing of this
tool's itself: the host hands it the resolved `OTEL_CONFIG_FILE`, its service name and version, its
own instrumentation scope (the prefix of every span name), and the source's identity
([Telemetry](docs/reference.md#telemetry)); the core's tuple ids live on the dependency's tuple datum
(`lazyview::datum`). One group the engine never runs is the view planner (`lazyview::analyze`,
`lazyview::analyzer`, `lazyview::access`), which startup only asks to refuse lazywf's own tables as
view sources (`lazyview::analyze::set_reserved`, called from `src/main.rs` and `src/engine.rs`). Of
the catalog it takes one constant: `lazyview::catalog::HEX_PARAM`, the `UNHEX(?)` placeholder a flush
binds each `binary`-family key through (`src/engine.rs`, `src/action.rs`). The weekly `lazyview rev
(advisory)` job above is the standing note that the pin has fallen behind lazyview's `main`. The example
declarative config (`src/tests/testdata/otel-config.example.json`) is this repo's own file, not the
dependency's: it is
the `OTEL_CONFIG_FILE` test's fixture for "on" and the documented example of what that variable
accepts, so the host owns it.

License: MIT.

For security vulnerability reports, see [SECURITY.md](SECURITY.md).
