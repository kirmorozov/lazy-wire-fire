# Deployment

Running lazywf in production: how many copies to run, what the source server needs, what to alert
on, and what a restart costs. Nothing here is new behaviour — it is the [reference](reference.md)
and the [server setup](server-setup.md) read as an operator's checklist.

## One active instance per schema and instance name

lazywf takes one **instance lock** on its control connection at start:
`GET_LOCK('lazywf:<schema>:<instance>', …)`, where `<schema>` is the DSN's schema and `<instance>`
is `LAZYWF_INSTANCE` (`default` when unset, at most 64 characters, never `*`). A second copy with
that pair finds the lock taken and stands by. A copy with a **different** name in the same schema
takes a **different** lock and runs as a second active instance: its own status rows, its own
positions, and it fires at the targets too. That is right for two unrelated installations and wrong
for a standby — a standby is the same `LAZYWF_DSN` and the same `LAZYWF_INSTANCE` as the active
copy. Two on one host have to be given their own listeners (`LAZYWF_HEALTH_ADDR` and
`LAZYWF_METRICS_ADDR`): both default to fixed ports.

| | |
|---|---|
| the lock is the server's session state | it belongs to the connection that took it and dies with the session — the socket closing, the process exiting, or the server ending it — so nothing has to be cleaned up after a node that is gone |
| no pooling proxy in between | the binlog dump and the named lock both need one session: RDS Proxy and any pooling proxy are unsupported, and the host is the writer, never a reader ([server setup](server-setup.md#amazon-rds-and-aurora)) |
| the name | `lazywf:<schema>:<instance>`, hashed to `lazywf:<40 hex>` when that would exceed the 64 characters a lock name may have |
| what one instance holds on the server | the control connection, one binlog dump connection (on the `LAZYWF_BINLOG_*` account when one is set), and up to `LAZYWF_POOL_SIZE` pooled connections on the main account and the same again on a query account: about `2 × LAZYWF_POOL_SIZE + 2` per active instance, and **one** for a standby |

### What a standby does while the active holds the lock

It has already run the part of the startup that comes before the lock — including creating any
missing tables — and then it waits for the lock:

* the question is `SELECT GET_LOCK('<lock>', 0)`: ask at once, never hold the server's wait open,
  because a slow answer there is a stuck connection and not a wait. It repeats every **250 ms**,
  doubling to at most **5 s**;
* it reads no binlog, writes no status row and fires nothing: its rules are not loaded yet and its
  pools are not even open;
* a control connection that dies under it is replaced and the wait goes on
  (`standby: control connection lost (…); reconnecting`);
* the standby's line is logged **once**, not once per probe:
  `another lazywf instance holds \`lazywf:app:default\`; standing by to take over`. A long standby
  is silent after it, so watch `/readyz` rather than the log.

What the operator sees:

| | the active instance | a standby |
|---|---|---|
| `/livez` | 200 `ok` | 200 `ok` — the wait beats the loop, so a standby is a healthy container; the image's health check probes `/livez` |
| `/readyz` | 200 `ok` | 503 `standby, binlog not connected` |
| `/status` | `"phase": "streaming"`, `"streaming": true`, the per-rule summaries | `"phase": "standby"`, `"streaming": false`, no rules |
| the log | | the standby's line above, once; then `took over as the active instance` |

### How a standby takes over

The moment `GET_LOCK` answers `1`, the standby walks the rest of the startup exactly as a fresh
process does: it reads the rule, trigger and target tables, asks the server its version, binlog
settings and identity, works out where to start from the positions in `lazy_wire_fire_status`, and
starts streaming. `/readyz` turns 200 at that point.

* **After a clean stop, or a crash that closed the socket**: the server saw the session end and the
  lock is free, so the standby has it on its next probe — at most its 5 s wait.
* **After a partition** (no FIN reached the server): the server still counts the old session as
  alive and the lock stays with it. The standby waits, silently, until the server ends that session
  — `wait_timeout` for a session that is idle, `net_write_timeout` for a write the client will not
  take ([the source server's timeouts](#timeouts-and-what-a-half-open-session-costs)). Set those
  for the failover time you can live with: they are what bounds this case. Neither of these is what
  `LAZYWF_NET_WRITE_TIMEOUT_MS` raises: that names a session value of the **replication** connection
  alone, so the session that holds the lock — the control connection — waits the server's values
  whatever that setting says ([below](#timeouts-and-what-a-half-open-session-costs)).
* A takeover is **at-least-once**, like every other delivery: the new active resumes from the
  positions that were written, so an action the old one had sent but not yet written goes out
  again.
* A takeover usually means the **same** source: the saved positions belong to the server
  `server_identity` names, and a standby on the same DSN reaches it. What the instance's consumed
  GTID set adds is the case where the **source** moved — a replica promoted into its place, a
  restore from its backup, a node swapped for another host. If the new server holds every
  transaction the instance consumed, which a replica of the old one does and a restore from its
  backup does, the node continues where it left off: no rule is rebuilt, the saved positions stand,
  and what was written while the node was down is read rather than skipped. If it does not — GTIDs
  off, a node that never replicated that writer, or a rule that had not caught up when the old node
  stopped — it says so at WARN and does what it always did: every rule loses continuity and runs its
  reset steps (or reports `missing:` with none), which for a rule with a `for_each: snapshot` step
  means the whole table goes out again. That is the difference worth having: a lost position re-sends
  what the destination already has, a resume reads the binlog. `gtid_mode=ON` is what makes the
  covered case possible, and `ALTER` on the tool's own schema what makes the column exist
  ([Resuming on another server](reference.md#resuming-on-another-server)).
* A copy that *had* the lock and loses it does not keep working. The heal path exits as soon as the
  server names another holder —
  `the instance lock \`<lock>\` was taken by another instance while the control connection was
  down` — and a status write that finds the lock in someone else's hands is fatal too (`lost the
  instance lock \`<lock>\``, then `fatal: …` and exit 1). And the status tick waits for no transaction:
  the loop asks that same question every `LAZYWF_STATUS_MS` **while a source transaction is open** — a
  large event still arriving, a read with no bound of its own — so a takeover is noticed within one
  `LAZYWF_STATUS_MS` plus the statement's 10 s bound wherever the run happens to stand, on the same
  `lost the instance lock \`<lock>\`` line (while the heal path holds the gate parked no question is
  asked, and that path's own take is what names the peer). And the same question is asked while the node
  is **not** streaming: a peer that takes the lock during a gap in the connection ends the run in that
  gap, on that same line, as soon as a lock question on a healed connection answers — rather than the
  node warning and carrying on without a lock. Two processes never deliver under one instance name: the
  one that lost its place stops
  ([the control connection](reference.md#the-control-connection)).

### What to expect on failover

With a responsive control connection, once the old lock is free (a clean release or a closed
session), the standby takes it on its next `GET_LOCK(..., 0)` probe. Probes start at **250 ms** and
back off to a **5 s** maximum, so the sleep between probes is at most **5 s**; a successful probe is
followed by normal startup. The default `LAZYWF_HEARTBEAT_MS` is **5000 ms**, so the binlog reader's
no-event/no-heartbeat watchdog is `max(3 × LAZYWF_HEARTBEAT_MS, 15 s)` — **15 s** by default; a
silent dump is reconnected, while the control session's lock is separate. A half-open control session
can wait until the server ends it through `wait_timeout` or `net_write_timeout`;
`LAZYWF_NET_WRITE_TIMEOUT_MS` is unset by default and only configures the replication connection when
set. `LAZYWF_STATUS_MS` defaults to **5000 ms** for the old active's lock-question cadence, whose
control-statement bound is **10 s**; these timers do not make failover zero-gap or provide a single
end-to-end bound. The new active loads the same instance's saved positions and, when file/position
continuity is retained, resumes from their lowest available position; deliveries since the last
successful save can therefore be sent again (**at-least-once**). Each rule has one flush/reset lane,
so a slow target holds that rule's lane rather than serializing every rule; other rules are scheduled
independently, although a target-level backoff is shared by rules using that target. Keep a **warm
standby** for operators who need short gaps, and set and verify the server session timeouts for the
gap you can tolerate.

## Scaling

To scale throughput, run more processes. For a scaling deployment, give each process its own
`LAZYWF_INSTANCE`, its own control schema (and therefore its own rules), and its own binlog source DSN
where the sources differ.

The lock is server-local: on a given server, the code allows one active copy per schema and
instance-name pair. Each process loads all rows from `lazy_wire_fire_target`, `lazy_wire_fire_rule`
and `lazy_wire_fire_trigger` in its main DSN schema, and reads `lazy_wire_fire_status` only for its
own instance name. The enabled rules and triggers determine which source tables are watched; the
instance name does not select a subset. Two different names in the same schema therefore take
different locks and use separate status rows, but load the same rules and watch the same source tables
when they use the same binlog DSN.
Both processes then deliver every change of those rules (duplicate delivery), so use one instance name per control
schema unless duplicates are intended, and scale by giving each process its own control schema and rules.
The binlog source is chosen by the main/binlog DSNs, not by the
instance name; `LAZYWF_BINLOG_DSN` can select a different stream even when the control schema is
shared. **There is no in-process sharding of one rule across instances** — each process runs the rules it
loads itself.

## The source server

The full list, with what is checked at start and the RDS and Aurora lines, is in
[server setup](server-setup.md#binlog-settings). What an operator has to get right:

| setting | value | why |
|---|---|---|
| `log_bin` | on | lazywf reads the binlog; without it the start is refused |
| `binlog_format` | `ROW` | refused at start otherwise, with a line naming the variable and the fix. A session may still set its **own** format: that DML reaches the binlog without rows, and it is counted — see [`statement_events_ignored`](#what-to-alert-on) |
| `binlog_row_image` | `FULL` | refused at start otherwise. The check is on the **global** value: a session that sets its own `binlog_row_image`, or a partial-JSON image, still reaches the engine with fewer values than the table has columns. Those images are decided per row from the event, and their values are paired with the columns by the image's **own present-columns bitmap** (the event's own table ordinal of every value); what cannot be paired has its rows refused and reported rather than read by position, which is what used to key a document on a neighbour's column and let a delete carry another row's key ([Triggers](reference.md#triggers)) |
| `binlog_row_metadata` | `FULL` (recommended) | the table map then carries the column names, so a DDL of a watched table does not disturb decoding, and the engine can check the written rule row whose `reset_requested` changed by name rather than by position alone. Without it the names come from `information_schema` and a column-count mismatch between the binlog and the catalog stops the rules of that table: `table \`s\`.\`t\` has N columns in the binlog but M in information_schema (a DDL changed it; set binlog_row_metadata=FULL to decode across DDL)` — [reference → Notes](reference.md#notes) |
| `gtid_mode`, `enforce_gtid_consistency` (MySQL, Percona) | `ON` | the exact visibility fence; without them a flush rides the [commit fence](server-setup.md#commit-fence) or waits `LAZYWF_VISIBILITY_DELAY_MS`. Nothing else requires them: a source with GTIDs off streams, saves positions and resets exactly as it always did. What only they make possible is continuing on a **different** server — a promoted replica, a restore — where the saved set proves the new server holds every transaction the instance consumed ([Resuming on another server](reference.md#resuming-on-another-server)) |
| binlog retention (`binlog_expire_logs_seconds`; RDS: `binlog retention hours`) | longer than the longest outage to ride out | a restart that finds its position purged runs every rule's reset steps, and a rule with none says so instead: its row reads `missing: <reason>` naming the position it lost, one WARN says the changes in between are not covered, and its destination stays stale until it has some ([Reset steps](reference.md#reset-steps)) |

The account, with the grants to run once as an admin: [server setup → Account](server-setup.md#account).

| what | needs |
|---|---|
| reading the binlog | `REPLICATION SLAVE, REPLICATION CLIENT` on `*.*` (MariaDB: `BINLOG MONITOR` too); may live on the separate `LAZYWF_BINLOG_*` account |
| its own tables | `SELECT, INSERT, UPDATE, DELETE, CREATE` on the DSN's schema — `CREATE` only matters while the tables are missing, since they are created at start, `lazy_wire_fire_fence` on the first flush, and `lazy_wire_fire_status.binlog_cursor` by an idempotent `ALTER` on an install that predates it; an administrator can create them once and drop the right again. If creation of `lazy_wire_fire_fence` is refused for lack of `CREATE`, the probe or write WARN ends with the advice to grant `CREATE` on the DSN schema to the lazywf account, or to have an administrator create the table there |
| the resume across a moved source | `ALTER` on the DSN's schema, **optional**: without it the instance runs by file and position exactly as before, and one startup `ERROR` names the statement and this grant ([Resuming on another server](reference.md#resuming-on-another-server)) |
| what the rules read | `SELECT` on the source tables — best on the separate `LAZYWF_QUERY_*` account, which then needs nothing more ([query account](server-setup.md#query-account)) |
| anything else | nothing: no admin rights, no trigger privilege, and no write of any kind on the three configuration tables — the engine reads them and writes only its status row and the fence ([the account](server-setup.md#account)) |

### Timeouts, and what a half-open session costs

lazywf's control connection is **bounded**: every statement on it — the config reads, the status
writes, `GET_LOCK` / `IS_USED_LOCK` / `DO RELEASE_LOCK`, the source's clock question — is awaited
under **10 s**, the connection is replaced on the heal path, and a replacement is retried every
**5 s**. It never hangs the node, and a statement that timed out marks nothing
([the control connection](reference.md#the-control-connection)). So what a TCP session that is open
but will never answer costs a running instance is bounded, and it is this:

* at most 10 s of each window of the stream loop per stalled statement, plus a bounded reconnect
  every 5 s while it stays broken — the stream keeps going and `/livez` stays green, so container
  health never sees it. The reconnect itself is bounded and says so: a replacement connect that the
  endpoint accepts and never completes (a peer that is there for TCP and nowhere for MySQL) is one
  WARN per episode — `re-establishing the control connection: no answer within 10s (the endpoint
  accepts the connection and completes no handshake); retrying on the heal cadence, one line per
  episode — the position stays where it is and nothing is fired while the lock is unconfirmed` —
  while a connect the server refuses has been answering all along and is told unthrottled as
  `control connection: <error>; check the database endpoint and retry on the heal cadence`;
* **delivery waits**: while the control plane is stalled, or the lock has been replaced without
  being taken back, a due flush parks and its keys go back to the buffer — nothing is sent, no
  position moves and no strike is counted. It can park at either of the two gate reads, before its
  fence or at the last instant before its first send. A stalled control connection costs latency and
  never costs data;
* **the catalog's answer for a watched table**: a watched table's columns are read on the control
  connection when its `TABLE_MAP` arrives, so a control connection that has died, a right revoked from
  the account, or a statement that never answers leaves that table with no route. Nothing is skipped
  over it: the round ends at that event, the connection is healed, and the same transaction is read
  again from its start — the rows of a table the catalog will not name stay unread, no position passes
  them, and their keys arrive when it answers. The line names the table and the error once per pair
  (`catalog lookup for \`<schema>\`.\`<table>\` failed: <error>: the table cannot route until the catalog
  answers, so its transaction is read again from the boundary`), and that pair is named again only
  after the catalog has answered that table once more; ten attempts at one position are the exit
  (`fatal: processing binlog events keeps failing: …`) rather than let a position stand past rows
  nobody read;
* **the checkout a flush's own statements ask for**: the connection the key queries and the document
  selects take from the query account's pool, and the one the `expect` check takes (that same
  account), are awaited under the same **10 s** as the control statements — a bound nothing else
  carried, because the driver waits on the pool's queue with no timer of its own, so an endpoint that
  accepts sessions and answers none keeps every slot and parks the flush with its keys in its hands. A
  checkout that timed out is the transient outcome the rule already has: the keys go back to the buffer,
  the rule's position does not move and no strike is counted. The WARN names the statement **once per
  stall episode**, until a statement on that role answers again — `a trigger's \`keys_sql\` never got a
  connection within 10s: the endpoint behind it answers nothing (the flush ends as a retry: its keys stay
  in the buffer, the rule's position does not move, and no strike is counted; one line per stall episode,
  so a growing gap here is the outage, not the number of flushes); restore or inspect the query role` — and `a document \`select\`` and
  `the \`expect\` check` name themselves the same way. What an operator reads is the gap between these
  lines, not the retries, which the flush's own `flush failed: …` line already counts. One statement of
  that account stands outside both bounds: a reset batch's key snapshot, which no delivery waits on
  ([Reset steps](reference.md#reset-steps));
* **a statement of the query account that goes quiet while it runs** is a **different fault** from that
  checkout stall, and it has its own watchdog: after **10 s** with no answer the engine asks the same
  role, on a **fresh session of its own account**, one `SELECT 1` with **10 s** to answer. A statement
  that answers within the period costs no asking at all — the probe does not exist until the period has
  passed. Any answer, an **error** included, leaves the statement running, which is what keeps a
  legitimately slow `keys_sql` legal instead of being ruled a stall; silence for the whole of the second
  bound ends the flush as the same retry the bullet above ends with. Neither number is a setting. The
  line is one per episode and it names the second fault, not the first — a server that took the work
  and then said nothing about it, on a role that will not answer a brand-new session either:
  `a trigger's \`keys_sql\` went silent: its statement ran 10s with no answer, and a fresh session of
  the same account got no answer within 10s either (the flush ends as a retry: its keys stay in the
  buffer, the rule's position does not move, and no strike is counted; one line per episode, so a
  growing gap here is the outage, not the number of flushes); restore or inspect the query role`. The verdict drops that statement's
  connection and waits for nothing, so a query the peer is still chewing on costs its own session and
  not the flush. A probe the role answered counts as an answered round trip to the source, so
  `lazywf_source_silence_seconds` falls back while a slow statement is being answered and rises while it
  is not ([Prometheus metrics](reference.md#prometheus-metrics));
* what the session costs the **server** is one connection and one named lock until something ends
  it. Every MySQL connection lazywf makes to its own servers — the control connection, the pool the
  config reads and status writes ride, the query account's pool and the dump connection — is built by
  one function, which asks the kernel for TCP keepalive with a **30 s** idle time unless the DSN
  already sets it (the number and interval of the probes themselves are the OS's own defaults, not
  lazywf's). A node whose peer has vanished is found by those probes. The connection a `sql` target's
  pool opens to *its* server is built separately and carries no keepalive of its own. lazywf sets no
  `wait_timeout` or `net_read_timeout` of its own on any connection, and no `net_write_timeout`
  unless `LAZYWF_NET_WRITE_TIMEOUT_MS` names one — and then as a `SET SESSION` of the **replication**
  connection alone, issued before the dump is requested, never a global and never another connection.
  So those three are the server's values, except the dump connection's `net_write_timeout` where the
  operator named one — and whichever of them ends the session is also what frees the instance lock,
  because the lock is session state
  ([MySQL: server system variables](https://dev.mysql.com/doc/refman/8.4/en/server-system-variables.html),
  [aborted connections](https://dev.mysql.com/doc/refman/8.4/en/communication-errors.html),
  [MariaDB: same](https://mariadb.com/kb/en/server-system-variables/)). `wait_timeout` covers a
  session that is idle; a dump connection the server is busy writing to is ended by
  `net_write_timeout` — the value **that** connection carries, the one `LAZYWF_NET_WRITE_TIMEOUT_MS`
  raises, and what a chosen backpressure pause can outlast (the dump's watchdog, below).

Route the query account through a hop that terminates TCP — a load balancer in front of the role that
runs the configuration's SQL — and those probes watch the **hop**, which answers them whatever the
server behind it is doing. Before these two 10 s bounds nothing else watched a query role that accepted
a request and then went quiet: the driver puts no read timeout on a statement and the pool's queue had
no timer, so on a direct connection the stall lasted until the kernel gave up — about **11 min 45 s**,
the 30 s idle time plus the OS's own probes (Linux's defaults: nine at 75 s) — and behind such a hop it
lasted until something else ended the session, while `/livez` stayed green and the keys sat in the
buffer. The checkout bound and the liveness probe above are what watch that role now, and
`lazywf_source_silence_seconds` is the number that ages while it is silent
([Prometheus metrics](reference.md#prometheus-metrics)).

The binlog dump has its own watchdog, so a frozen stream is found without waiting for the server.
With no complete event and no heartbeat for **max(3 × `LAZYWF_HEARTBEAT_MS`, 15 s)** (15 s by
default), the engine first asks the socket whether it received anything in that window:

* **nothing at all** — the connection is dead: it logs
  `no binlog event or heartbeat for …; reconnecting` and reconnects on the ladder of 500 ms doubling
  to 5 s, at the same instant this watchdog has always fired;
* **bytes** — one event is still arriving. The server sends no heartbeat while it is sending an
  event, so a single event the link cannot carry inside the bound (a row with a large `BLOB`, a whole
  transaction in one compressed payload, a slow cross-region hop) is a slow transfer, not a dead
  connection: the engine logs `no complete binlog event for …, but the binlog socket is still
  receiving: one large event is arriving over a slow link; reading on` and reads on for another bound
  instead of reconnecting in the middle of the event and reading it again from the boundary.

What the bound counts is bytes, not completed events. So a connection that dies **while** bytes were
arriving is noticed within two bounds of its last byte (the bound that saw them re-arms once), and
one that goes quiet while idle within one. The status tick doesn't wait for the event to finish. While its
bytes arrive the event's transaction is open (the GTID event or the table map before the rows opened
it), and the status tick runs inside it: every `LAZYWF_STATUS_MS` the loop asks the instance lock's
question — one `SELECT IS_USED_LOCK` on the control connection, under the same **10 s** bound — and
republishes the figures from memory. The answered question is what puts
`lazywf_source_silence_seconds` back to `0`, so one large event over a slow link keeps this gauge low
for as long as the control connection answers; bytes on the dump socket are no answer, only a round
trip that comes back is, and a value standing above the alert level is a real fault. The lag figures
on `/status` and `/metrics` move on that same tick, aging with the event instead of waiting for it:
the reader's distance is the age of the newest event it has read or of the last heartbeat, whichever
is newer, on the **source's** clock, and the event that opened a half-read transaction carries the
time it was logged — so a group that takes minutes to arrive reads as the time since the source
logged it (`lazywf_binlog_lag_seconds`, `/status` `stream_lag_ms`,
[What to alert on](#what-to-alert-on)). What tells a slow event from a source that stopped answering
is the INFO line above: it comes once per bound for as long as bytes keep arriving. A quiet table is
not a dead stream either: the server sends heartbeats every `LAZYWF_HEARTBEAT_MS`, and they count.

What that watchdog watches is what comes **in**; what the server does with a dump it cannot write
**out** is the server's own decision. When the client stops taking bytes, the server's write blocks,
and the server ends the dump thread once a blocked write has lasted longer than that connection's
`net_write_timeout` (60 s by default on both families). A `LAZYWF_PENDING_BUDGET` pause is exactly
such a stall: the reader stops pulling while its flushes drain. The engine's own watchdog never ends
the stream over such a pause — its silence arm is held while the reader is paused by choice ([the
reader's pause](reference.md#the-readers-pause)) — but the server keeps its own clock, so a pause
that outlasts that value costs the dump thread, and the run pays for a pause it chose with a
reconnect and a re-read from the boundary: what shows there is a stream restart, not a pause.
`LAZYWF_NET_WRITE_TIMEOUT_MS` above the longest pause you expect keeps the stream. It rides every
connect of this loop as `SET SESSION net_write_timeout = ceil(ms/1000)` on the **replication**
connection, issued before the dump is requested, floored at 1 s and rounded up so the server is never
told less than the operator wrote; unset or `0` issues no statement at all. It is a session value of
that connection alone — no global, no other connection. It moves no timer of the engine's own — the
bound above is `LAZYWF_HEARTBEAT_MS`'s alone — and it changes only what the server agrees to wait on
a write this instance will not take.

What an operator sees during an outage of the source comes down to three shapes. The figures are
published from memory and ask no SQL, so their cadence depends only on what the main loop is
waiting on (`LAZYWF_STATUS_MS` is 5 s by default):

| the fault | how often `/status` and `/metrics` move | `lazywf_source_silence_seconds` | is anything sent? |
|---|---|---|---|
| the source **refuses** connections (the host is gone) | every `LAZYWF_STATUS_MS` | climbs, without a pause | nothing: flushes are held back with their keys in memory (`lazywf_pending_keys` grows) and no position is confirmed |
| the source **accepts** connections and **answers nothing** | once per turn of the main loop, and a turn is now the one control statement it waits on: about **10 s** apart, that statement's bound rather than a length the outage has of its own. The dump connect holds no turn any more — the loop beats, publishes and honours a stop while it waits | climbs, without a pause | the same |
| only the **control connection hangs**, the dump keeps talking | on the `LAZYWF_STATUS_MS` cadence; the first publish waits out the turn already running when the gate parked (about **10 s**), later gaps reach about **14 s** | stays low — the live dump keeps answering, and a binlog item is an answer | nothing until the lock is confirmed again; the reader reads on, so the held backlog keeps growing |

In the first two shapes `lazywf_source_silence_seconds` is the signal to alert on: it is computed
**when read**, from the stamp of the last answered round trip, so it climbs straight through the
gaps in the published figures. In all three shapes nothing is confirmed either: a
`lazy_wire_fire_status` row moves only when its content changes, between transactions, on a control
connection that answers the lock question — so during an outage its `lag_ms` is the value at the
last write. When the source answers again, the held keys fire and the rows catch up on the next
writes.

## What to alert on

Everything below exists today, on `/metrics` (with `LAZYWF_METRICS_ADDR` set; the same
`LAZYWF_HEALTH_TOKEN` gates it as `/status` does) and on `/status`
([Prometheus metrics](reference.md#prometheus-metrics), [Status](reference.md#status)). Both
listeners speak plain HTTP with no TLS: expose them internally.

| signal | where | alert when |
|---|---|---|
| `lazywf_source_lag_seconds{rule}` | `/metrics`; `/status` `source_lag_seconds` | above your delivery SLO for longer than you accept. This is the per-rule number to alert on: it is measured on the **source's** clock, and it ages when a slow target holds the rule back even while the stream is current. It is `0` only when the stream is proven at the source's head, so **non-zero alone is not a fault** — do not alert on the number simply being above zero |
| `lazywf_binlog_lag_seconds`, `/status` `stream_lag_ms`, status table `lag_ms` | `/metrics`, `/status`, `lazy_wire_fire_status` | the reader's own distance behind the server — the age of the newest event it has read or of the last heartbeat, whichever is newer, on the **source's** clock, and `0` while the dump is proven caught up — and (for `lag_ms`) the age of the oldest change not yet confirmed, on this host's clock and never below the reader's own distance; the instance row's `lag_ms` is the reader's figure in ms. `/status` and `/metrics` carry the live figures, republished every `LAZYWF_STATUS_MS` whatever the control connection is doing; a status-table row moves only when its content — position, reset line or error — changes, between transactions on an answering control connection, so its `lag_ms` is the value at the last write. Watch them next to the per-rule lag to tell a stream that is behind from a rule that is; thresholds are yours. An alert on the live figures now fires through an outage of an **idle** source: the caught-up claim used to survive the round that read it, so the figure kept the `0` of the last live moment for the whole outage, and what an idle source proves is the last heartbeat it sent, which ages from the moment it stops. `source_lag_seconds` is never written to the status table |
| `lazywf_pending_keys{rule}` | `/metrics`; `/status` `pending_keys` | it climbs and never drains, for longer than your SLO: keys are held in memory until a flush's actions met `expect`, so a line that only grows is a rule that is not delivering (a target refusing, a lane held, backoff). They are memory only: a restart replays them |
| `lazywf_backpressure_paused`, `/status` `backpressure` | `/metrics`, `/status` | it stands at `1` while `lazywf_binlog_lag_seconds` grows: the reader has **chosen** to stop pulling, because the keys buffered across the rules passed `LAZYWF_PENDING_BUDGET`, and it resumes on its own once they fall to 90 % of the budget. That is a run applying its own backlog, not a source fault, so what warrants a page is a pause that outlasts your SLO or keeps coming back — and the rule to look at is the one `lazywf_pending_keys{rule}` shows filling. `budget_keys: null` means the budget is off (this instance never pauses by choice), which is not the same answer as `paused: false`. The two surfaces are sampled at different instants — the gauge flips at the pause and the resume themselves, `/status`'s object is the snapshot of the last status publish (`LAZYWF_STATUS_MS`) — so they can disagree for up to that interval, and a `buffered_keys` that reads low (even `0`) during a pause is the flushes draining, not the pause ending. A pause **longer than the dump connection's `net_write_timeout`** ends the server's dump thread, so the run pays for a pause it chose with a reconnect and a re-read from the boundary — what shows up there is a stream restart, never a value in this gauge — and `LAZYWF_NET_WRITE_TIMEOUT_MS` above the longest pause you expect is what keeps the stream ([timeouts and what a half-open session costs](#timeouts-and-what-a-half-open-session-costs), [the reader's pause](reference.md#the-readers-pause)) |
| `lazywf_source_silence_seconds`, `/status` `source_silence_seconds` | `/metrics`, `/status` | it **stands** above about **60 s** for longer than you accept: that is twelve heartbeat periods at the default `LAZYWF_HEARTBEAT_MS` of 5 s, where a stream that is merely frozen is noticed by the reader itself in `max(3 × LAZYWF_HEARTBEAT_MS, 15 s)`, so a number past a minute means the source stopped **answering**, not that it stopped sending. There is no benign way to get there: the tick asks `IS_USED_LOCK` between transactions **and inside an open one**, so while one large event is still arriving over a slow link an answer keeps this age down, and a value that stands means that no connection to the source is answering. This is the age of the last **answered** round trip to the source, and anything the source answers puts it back to `0` — a control statement, the instance-lock ping, a fence step, a key query, a document select, a binlog item off the dump (a **heartbeat** counts: it arrives as an item, so an idle but healthy source keeps the number low), or an answered liveness probe of the query account. It is the signal for the fault the others cannot show, because a peer that accepts connections and serves nothing keeps its saved position (`lazywf_binlog_lag_seconds` ages from the last heartbeat the dump delivered, which says the reader is behind without saying why), makes the retries look like the outage's length (`lazywf_flush_total{outcome="retry"}` grows at the retry cadence) and leaves `/livez` green; which of the three roles — dump, control, query — went deaf is what the two `never got a connection` / `went silent` WARN lines and the probe's debug lines say ([timeouts and what a half-open session costs](#timeouts-and-what-a-half-open-session-costs)). It is also the one source signal that stays meaningful while the reader is **paused by choice**: a `LAZYWF_PENDING_BUDGET` pause stops the dump arm, so the age then runs on the status tick's `IS_USED_LOCK` question (due every `LAZYWF_STATUS_MS`, inside an open transaction as well as outside one) and stands low while the control plane answers — which is how you tell a run working off its own backlog (near `0`) from a source that has gone quiet, something the `backpressure` row above cannot say on its own. Nothing about **targets** ages it: a target refusing keys leaves it at `0` |
| `lazywf_dropped_keys_total{rule,target}` | `/metrics` | **any increase**: a key is dropped only after the fifth genuine refusal of its target, so this is data the target never got. The full key (the rule's rendered key, including a whole row when a key template renders one), the scrubbed refusal reason and the strike count are in the WARN `undelivered key dropped` on the event target `lazywf::undelivered` (one JSON object per drop with `LAZYWF_LOG_FORMAT=json`); the rule's `last_error` keeps its short form with the key cut at 200 characters. The strikes live in memory, so after a restart the same key can be dropped and recorded again (at-least-once): route `lazywf::undelivered` to a durable store, and replay or reset by hand if a target must be made whole ([Undelivered keys](../README.md#undelivered-keys)) |
| `lazywf_flush_total{outcome="refused"}` | `/metrics` | rising while `lazywf_dropped_keys_total` stays flat: a whole flush is being refused, which is a template or a target at fault rather than one bad key |
| `lazywf_binlog_undecodable_total`, `/status` `undecodable` | `/metrics`, `/status` | non-zero **and** `/status` `position` not moving **and** `stream_error` set: the reader is standing on bytes this build cannot decode and waits for a build, not for the source. And when the number stands back at `0` after every restart, next to that ERROR line, what you are alerting on is the crash loop itself |
| `/status` `stream_error` | `/status` (instance only) | it is set while the dump is being kept through a fault whose message says nothing about the position, and it clears when the stream delivers events again. It standing there with `position` not moving is the case to page on |
| `lazywf_statement_events_ignored_total`, `/status` `statement_events_ignored` | `/metrics`, `/status` | **any increase**: a session logged DML in `STATEMENT` format, so its rows are not in the binlog at all and the rules on that table missed those changes until the target is rebuilt. The WARN names the table; the fix is the application's session, then a reset of the rules on it |
| `lazywf_binlog_incidents_total`, `/status` `binlog_incidents` | `/metrics`, `/status` | **any increase**: the source wrote an INCIDENT event after changing data it could not log, so changes may be missing from the binlog. lazywf ends the transaction group at the INCIDENT and applies the keys it read before it, but it does not reset rules or re-send targets because the keys of the lost changes are unknown. The WARN gives the position and, when there is one, the GTID. Check the source's error log and, if a target must be made whole, request a reset of the affected rule by changing `reset_requested` ([Reset steps](reference.md#reset-steps)) |
| `lazy_wire_fire_status` `last_error`, `last_error_at`, `reset_state` | SQL, `/status` `last_error`, `reset` | `last_error_at` recent and moving; `reset_state` standing at `running: …` past the time your steps should take, or at `missing: …`, which means continuity was lost and the rule has no reset steps — its destination stays stale until it has some |
| `lazy_wire_fire_status` `updated_at` | SQL | **not a liveness signal on its own, and never alert on its age alone**: it is the time the row last **changed** ([Status](reference.md#status)), and a healthy idle instance changes nothing, so a stamp hours old is what a quiet instance looks like — the rewrite every 30 s that used to keep it fresh whatever had changed is gone ([Upgrading to 0.5.0](../README.md#upgrading-to-050)). What to alert on instead is above (`source_lag_seconds`, `stream_lag_ms`, `pending_keys`, `source_silence_seconds`) and below (`/livez`, `/readyz`), with the instance lock's lines ([how a standby takes over](#how-a-standby-takes-over)). What this stamp does say is read beside `/status`: `updated_at` old while `/status`'s `position` is **moving** means memory and the table disagree, so read the container's log; `updated_at` recent while nothing moves is an instance that just wrote, which is what it always meant |
| `/livez`, `/readyz` | the health listener | `/livez` 503 means the main loop has not beaten within 60 s. `/readyz` 503 says why in its body: the phase (`starting`, `standby`, `stopping`), with `, binlog not connected` while the dump is down, or `stalled` when the loop has stopped beating — which is how you tell a standby from a node that is not streaming. Both answer only if startup got past the listener's bind: with `LAZYWF_HEALTH_ADDR` set the listener is bound before the binlog is read, and a bind the machine refuses (the port in use, or not permitted) is one ERROR naming the variable, the address and the OS error and **exit 1**, with no retry — so a probe is never answered by whoever else holds the port ([Status](reference.md#status)) |
| `lazywf_build_info{version}` | `/metrics` | a rollout that did not take: the version each scrape reports is the running one (`lazywf --version` for the binary) |

Where a threshold is not given above, it is yours to set: the tool can say how far behind it is, not
how far behind your readers may be.

## Upgrades and restarts

**What survives a restart** is exactly what `lazy_wire_fire_status` holds: each rule's confirmed
binlog position, the instance row (`rule = '*'`) with where the stream resumes, the set of
transactions it consumed through that point (`binlog_cursor`) and the server those positions belong
to, `lag_ms`, `reset_state` and the last error and when. The configuration is rows
in the tool's tables, so it survives too. What does **not** survive: the keys still waiting for a
delivery (memory only), the strikes of a target's refusals (memory only), and the counters `/status`
and `/metrics` report since start. A restart is therefore at-least-once, never at-most-once: the
stream resumes from the lowest saved position, rules ahead skip what they confirmed, and a rule
whose position is gone (purged binlog, a new rule, another server whose GTID state does not cover the
saved set) runs its reset steps
([How it behaves](../README.md#how-it-behaves), [Reset steps](reference.md#reset-steps),
[Resuming on another server](reference.md#resuming-on-another-server)).

**A reset that was interrupted comes back.** A process that dies mid-steps takes that walk up at the
step the rule's `reset_state` line shows: the `running:` line is what says a reset was in flight,
whether it served the operator's `reset_requested` or started on its own (continuity lost, a new
rule), so there is one rule for both — resume at the saved step, on a boot where the rule kept its
binlog position. Nothing clears the request column, so a stamp nobody touched asks for nothing. What
vouches for the two runs being the same reset is the `fp<8 hex>` token in the `running:` line — a
digest of the rule's definition and its target — so editing the rule while the process was down, or a
line an older version wrote without the token, starts the walk at step 1. The new process says
`reset steps resume at step N: the saved run was this def's and the rule kept its position`, and when
the request's own row event replays up behind that run it joins it at that step rather than buying a
second walk ([Reset steps](reference.md#reset-steps)).

**The stop grace.** SIGTERM (or Ctrl-C) logs `shutdown requested`, stops claiming to be ready, and
lets the running flushes and reset batches finish up to `LAZYWF_STOP_GRACE_MS` (10 s by default).
The final position save and the instance-lock release then share **one** 10 s control-statement
bound. The two connection disconnects and the runtime shutdown each have a **2 s** bound, so the
exit tail is at most 6 s with the current constants. End to end, a stop is bounded by the grace plus
that one shared bound plus the exit tail — with the default grace and current constants,
10 s + 10 s + 6 s = 26 s — and nothing more. The child logs `stopped` and exits 0. A source that
answers nothing costs no additional statement bounds: a stop asked while the loop is waiting on the
dump connect, or on a statement of its own, is honoured, and a control plane that cannot answer is
asked neither the final save nor the release — one WARN says
`stopping with the control plane parked: …` and the positions stay where the last successful save
left them. If the shared bound runs out, one WARN says
`the final save did not finish within one control-statement bound; the positions stay at the last
save; the instance lock goes with the socket`, or, when the save finished and only the release did
not, `the final save finished, but DO RELEASE_LOCK did not finish within the remaining
control-statement bound; the positions stay at the last save; the instance lock goes with the
socket`. The positions stay at the last successful save, and the next start resends the keys sent
since (at-least-once, nothing lost). Three things follow:

* supervisors should allow at least `LAZYWF_STOP_GRACE_MS` + 10 s + 6 s: the drain of running
  actions is bounded by the grace, the final save and lock release then share one **10 s**
  control-statement bound, and the two connection disconnects and the runtime shutdown have a **2 s**
  bound each, so the exit tail is at most **6 s** with the current constants. With the defaults, that
  is **10 s + 10 s + 6 s = 26 s**, so for example a Kubernetes `terminationGracePeriodSeconds` of
  **30 s** is suitable. A SIGKILL at only `LAZYWF_STOP_GRACE_MS` can still land while the final save
  or release is running; the next start replays that much more (at-least-once, so nothing is lost —
  but it is sent twice);
* a send already on its way when the stop comes is awaited **inside** the grace, and, when asked, the
  final save and release share their one bound. Where the final save did not finish, the keys that
  went out since the last save are sent again by the next start: the same at-least-once a restart
  always is (above), so a stop through an outage costs a repeat, never a key;
* a stopped node never holds the lock open past its own socket: if the release does not answer — or
  is not asked, because the plane was parked — the lock dies with the session anyway.

An engine that cannot be told to stop does not run at all: a SIGTERM handler that cannot be
registered is a startup failure — `configuration error: registering the SIGTERM handler: <reason>`
and **exit 2**, the code a bad configuration gets. Exit codes are otherwise **0** for a clean stop,
**1** for a fatal engine error (`fatal: …`), for a panicked engine task (`lazywf: the engine task
panicked; see the message above`), for `lazywf healthcheck` when nothing answers `/livez`, and for
`LAZYWF_HEALTH_ADDR` or `LAZYWF_METRICS_ADDR` naming an address the machine will not bind, the port
in use or not permitted — a bind taken before the binlog is read, reported as one ERROR naming the
variable, the address and the OS error, with no retry ([Status](reference.md#status)); and **2** for
a bad configuration or an unknown argument ([Operations](../README.md#operations)).

**Rolling a version.** The configuration and the positions are rows, so the smoothest path with a
standby is the standby's own: stop the active with SIGTERM, and the standby is streaming again within
its poll interval. Verify what is running with `lazywf --version` or the `lazywf_build_info{version}`
a scrape reports. After the upgrade, check three things: `undecodable` is still `0`; no rule has
walked into `running: …` on its own, which is what a build that reads the binlog differently looks
like — the rules losing their positions and their reset steps starting, or their `reset_state` going
to `missing: …` where a rule has none; and the rules' positions are moving.

Three upgrade hazards are worth knowing before you start:

* **every `LAZYWF_*` setting is read once, at start.** Rules, triggers and targets change without a
  restart; the environment does not. `LAZYWF_ALLOWED_HOSTS` in particular is applied when a target
  is built, so widening it takes a restart, after which the rule resumes from its confirmed
  position ([Upgrading to 0.3.0](../README.md#upgrading-to-030)).
* **the tool's tables are created, never migrated.** A build that needs a column an existing
  `lazy_wire_fire_*` table does not have fails at start, naming the table it could not read
  (`reading lazy_wire_fire_rule: …` with the server's own "Unknown column" text), and there is no
  migration step to run: either add the column the release names, or stay on the version the tables
  were made for. The policy, and what a release may change without a major version, is in
  [compatibility](compatibility.md#the-control-schema-migration-policy).
* **a rollback is a configuration decision too.** A row an older build cannot read does not stop it:
  that rule keeps its triggers, so its keys go on being marked and nothing is lost, and it fires
  nothing until its row parses — the reason shows only as that rule's `error` in `/status`. The rule's
  `name` is its key, so there is no older row beside it to fall back to: keep the definitions the
  previous version understood outside the table (the SQL you apply, or a dump taken before the
  upgrade) and put them back when you roll back.

Finally, do not add columns to the tool's own tables. They are the engine's, and one part of the
stream loop reads `lazy_wire_fire_rule`'s row image by column **position**: the `name` and
`reset_requested` of a written row, at the positions the tool's own `CREATE TABLE` gave them, with an
image of any other column count not read at all. So a hand-added column costs one thing, silently: a
`reset_requested` raised again while a finished reset is still waiting to clear its flag is not
remembered, and the clear then erases that second ask — the rule runs its reset once where the
operator asked twice, and nothing complains. The four names, and the `lazy_wire_fire_` prefix, are
also registered as reserved, so the `lazyview` dependency's view planner refuses them as view
sources: these tables are the engine's, not a source to build on. Ask for what you need instead of
changing them.
