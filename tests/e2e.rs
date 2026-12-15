//! End to end: a MySQL-family server (`LAZYWF_TEST_DSN`), the engine in-process, and HTTP,
//! Redis and S3 targets. `make servers test-e2e`.

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::*;
use mysql_async::prelude::*;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;

const BULK: &str = "POST /orders/_bulk HTTP/1.1
Content-Type: application/x-ndjson

{{#each docs}}{{#if (eq op \"delete\")}}{\"delete\":{\"_id\":\"{{key}}\"}}
{{else}}{\"update\":{\"_id\":\"{{key}}\"}}
{\"doc\":{{json doc}},\"doc_as_upsert\":true}
{{/if}}{{/each}}";

/// The last document each key received in `_bulk` bodies (`None`: deleted).
fn last_docs(reqs: &[Req]) -> std::collections::BTreeMap<String, Option<Value>> {
    let mut out = std::collections::BTreeMap::new();
    for r in reqs {
        let lines = r.ndjson();
        let mut i = 0;
        while i < lines.len() {
            if let Some(d) = lines[i].get("delete") {
                out.insert(d["_id"].as_str().unwrap().to_string(), None);
                i += 1;
            } else {
                let id = lines[i]["update"]["_id"].as_str().unwrap().to_string();
                out.insert(id, Some(lines[i + 1]["doc"].clone()));
                i += 2;
            }
        }
    }
    out
}

async fn order_rule(db: &Db, mock: &Mock) {
    db.target(
        "search",
        "http",
        &mock.url(),
        Some("JSON_CONTAINS(body, 'false', '$.errors')"),
        "{}",
    )
    .await;
    let selects = json!([
        "SELECT o.id AS _key, o.status AS status, o.total AS `amount.total`, c.name AS `customer.name`, \
         IF(o.status = 'cancelled', 'delete', NULL) AS _op \
         FROM orders o LEFT JOIN customers c ON c.id = o.customer_id WHERE o.id IN (:keys)",
        "SELECT o.id AS _key, t.tag AS `tags[]` FROM orders o LEFT JOIN order_tags t ON t.order_id = o.id \
         WHERE o.id IN (:keys) ORDER BY t.tag"
    ]);
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, selects, template, debounce_ms, max_delay_ms) VALUES ('orders', 'search', ?, ?, 500, 2000)",
        (selects.to_string(), BULK),
    )
    .await;
    db.trigger("orders", "orders", Some("{{new.id}}"), None)
        .await;
    db.trigger("orders", "order_tags", Some("{{new.order_id}}"), None)
        .await;
    db.trigger(
        "orders",
        "customers",
        None,
        Some("SELECT id AS _key FROM orders WHERE customer_id = :new.id"),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn documents_follow_the_rows() {
    let root = need_db!();
    let db = Db::fresh(&root, "docs").await;
    shop(&db).await;
    let mock = Mock::start().await;
    mock.respond(|_| (200, r#"{"errors":false,"items":[]}"#.into()));
    order_rule(&db, &mock).await;
    let inst = Instance::ready(config(&db, &[])).await;

    db.exec("INSERT INTO customers VALUES (1, 'Ann'), (2, 'Bob')")
        .await;
    db.exec("INSERT INTO orders VALUES (10, 1, 'new', 12.50), (11, 2, 'new', 3.00)")
        .await;
    db.exec("INSERT INTO order_tags VALUES (10, 'gift'), (10, 'express')")
        .await;
    let docs = wait_for(
        Duration::from_secs(15),
        "documents for 10 and 11",
        || async {
            let d = last_docs(&mock.requests());
            let ok = d
                .get("10")
                .cloned()
                .flatten()
                .is_some_and(|v| v["tags"] == json!(["express", "gift"]))
                && d.get("11").cloned().flatten().is_some();
            ok.then_some(d)
        },
    )
    .await;
    assert_eq!(
        serde_json::to_string(&docs["10"]).unwrap(),
        r#"{"status":"new","amount":{"total":12.50},"customer":{"name":"Ann"},"tags":["express","gift"]}"#
    );
    assert_eq!(docs["11"].as_ref().unwrap()["tags"], json!([]));
    let r = &mock.requests()[0];
    assert_eq!(
        (r.method.as_str(), r.path.as_str()),
        ("POST", "/orders/_bulk")
    );
    assert_eq!(r.header("content-type"), Some("application/x-ndjson"));
    assert_eq!(r.header("host"), Some(mock.addr.to_string().as_str()));

    // A change in a related table reaches the orders through keys_sql (after the trailing
    // fires of the inserts are done).
    inst.quiet().await;
    mock.clear();
    db.exec("UPDATE customers SET name = 'Ann B' WHERE id = 1")
        .await;
    wait_for(
        Duration::from_secs(10),
        "order 10 with the new customer name",
        || async {
            let d = last_docs(&mock.requests());
            d.get("10")
                .cloned()
                .flatten()
                .filter(|v| v["customer"]["name"] == "Ann B")
        },
    )
    .await;
    assert!(
        !last_docs(&mock.requests()).contains_key("11"),
        "order 11 belongs to another customer"
    );

    // A burst of changes to one key fires it once (or twice with a trailing fire). On a
    // loaded host the 30 commits can take longer than the debounce, which adds fires.
    inst.quiet().await;
    mock.clear();
    // On one connection: a burst, not 30 logins (those alone can outlast the debounce).
    let mut c = db.conn().await;
    let started = std::time::Instant::now();
    for i in 0..30 {
        c.query_drop(format!("UPDATE orders SET total = {i} WHERE id = 11"))
            .await
            .unwrap();
    }
    let burst = started.elapsed();
    c.disconnect().await.ok();
    let d = wait_for(
        Duration::from_secs(10),
        "the burst to settle on 29",
        || async {
            let d = last_docs(&mock.requests());
            d.get("11")
                .cloned()
                .flatten()
                .filter(|v| serde_json::to_string(&v["amount"]["total"]).unwrap() == "29.00")
        },
    )
    .await;
    assert_eq!(
        d["amount"]["total"].to_string(),
        "29.00",
        "DECIMAL stays exact"
    );
    sleep_ms(500).await;
    let fires = mock
        .requests()
        .iter()
        .filter(|r| r.body.contains("\"_id\":\"11\""))
        .count();
    let allowed = 3 + burst.as_millis() as usize / 500;
    assert!(
        fires <= allowed,
        "30 updates in {burst:?} fired {fires} times"
    );

    // `_op`: cancelled orders and orders gone are deleted.
    inst.quiet().await;
    mock.clear();
    db.exec("UPDATE orders SET status = 'cancelled' WHERE id = 11")
        .await;
    db.exec("DELETE FROM orders WHERE id = 10").await;
    wait_for(Duration::from_secs(10), "deletes", || async {
        let d = last_docs(&mock.requests());
        (d.get("10") == Some(&None) && d.get("11") == Some(&None)).then_some(())
    })
    .await;

    // The status row catches up with the stream.
    wait_for(Duration::from_secs(10), "status position", || async {
        let (f, p, reset, err) = db.status("orders").await?;
        let (sf, sp, _, _) = db.status("*").await?;
        (!f.is_empty() && (f.clone(), p) >= (sf, sp) && err.is_none()).then_some(reset)
    })
    .await;
    assert!(db
        .status("orders")
        .await
        .unwrap()
        .2
        .starts_with("missing: first start"));
    inst.stop().await;
}

/// Where the server's binlog has reached *at this moment*. Other sessions (the engine's status
/// writes, the tests running in parallel on this server) append to the same binlog, so this is a
/// bound, never the start or end of someone else's transaction: use it as a lower bound after the
/// writes you care about (the `>= after` pattern), or read the real position back afterwards, as
/// [`xa_group_start`] does.
async fn binlog_end(db: &Db) -> (String, u64) {
    let mut c = db.conn().await;
    let (major, minor, _) = c.server_version();
    let q = if major > 8 || (major == 8 && minor >= 2) && major < 10 {
        "SHOW BINARY LOG STATUS"
    } else {
        "SHOW MASTER STATUS"
    };
    let row: mysql_async::Row = match c.query_first(q).await {
        Ok(Some(r)) => r,
        _ => c.query_first("SHOW MASTER STATUS").await.unwrap().unwrap(),
    };
    c.disconnect().await.ok();
    (
        row.get::<String, _>(0).unwrap(),
        row.get::<u64, _>(1).unwrap(),
    )
}

/// Where the prepared XA transaction `xid` begins in the binlog: the position a rule holding one
/// of its unflushed keys must stay at or below, and where a restart has to resume to see the
/// PREPARE at all. A [`binlog_end`] snapshot taken before `XA START` is only a lower bound for
/// it: another session — the engine's own status write, or one of the tests running in parallel
/// on this server — can commit between the two, and then the XA's group starts that much later
/// and the engine holds the floor at *that* position. `None`: no `XA PREPARE`/`XA START` of `xid`
/// in the events after `from`, or that group is not in the window at all.
async fn xa_group_start(db: &Db, from: &(String, u64), xid: &str) -> Option<(String, u64)> {
    let hex: String = xid.bytes().map(|b| format!("{b:02x}")).collect();
    let needle_hex = format!("X'{hex}'").to_uppercase();
    let needle_prepare = format!("XA PREPARE '{xid}'").to_uppercase();
    let needle_start = format!("XA START '{xid}'").to_uppercase();
    let mut c = db.conn().await;
    let rows: Vec<mysql_async::Row> = c
        .query(format!(
            "SHOW BINLOG EVENTS IN '{}' FROM {} LIMIT 10000",
            from.0.replace('\'', "''"),
            from.1
        ))
        .await
        .unwrap_or_else(|e| panic!("SHOW BINLOG EVENTS from {from:?}: {e}"));
    c.disconnect().await.ok();
    // What the engine pins is the transaction *boundary* it was holding when `XA START` arrived:
    // the end of the last event that closed a transaction before it (`end_txn` in the engine, fed by
    // `Xid`, `COMMIT`/`ROLLBACK`, a bare statement, `XA END`/`XA PREPARE`), which is exactly where
    // the XA's group begins. So walk the same way instead of looking for a group opener: which
    // event opens a group differs per server (`Gtid`, `Anonymous_Gtid` with GTIDs off, `Query
    // BEGIN`), while what closes one does not.
    let mut group = from.1;
    for row in rows {
        let kind: String = row.get(2).expect("Event_type");
        let info: String = row.get(5).unwrap_or_default();
        let up = info.to_uppercase();
        let ours =
            up.contains(&needle_hex) || up.contains(&needle_prepare) || up.contains(&needle_start);
        if ours {
            return Some((from.0.clone(), group));
        }
        if kind == "Xid"
            || kind.eq_ignore_ascii_case("XA_prepare")
            || (kind == "Query" && !up.starts_with("BEGIN"))
        {
            group = row.get(4).expect("End_log_pos");
        }
    }
    None
}

/// The server's own clock as a `TIMESTAMP(3)` literal, so a status row can be asked whether the
/// engine wrote it after a given moment without comparing two machines' clocks.
async fn server_now(db: &Db) -> String {
    let mut c = db.conn().await;
    let row: mysql_async::Row = c
        .query_first("SELECT DATE_FORMAT(CURRENT_TIMESTAMP(3), '%Y-%m-%d %H:%i:%s.%f')")
        .await
        .unwrap()
        .expect("CURRENT_TIMESTAMP");
    c.disconnect().await.ok();
    row.get::<String, _>(0).unwrap()
}

/// `(file, pos, reset_state, last_error)` of a rule's status row, once the engine has *written* it
/// after `written_after` (the server's clock from [`server_now`]). `status::write` stamps
/// `updated_at = NOW(3)` on every write and `persist` rewrites a row whose position has moved, so
/// this cannot hand back a row left over from an earlier persist.
async fn status_row(
    db: &Db,
    rule: &str,
    written_after: &str,
) -> Option<(String, u64, String, Option<String>)> {
    let mut c = db.conn().await;
    let r = c
        .exec_first(
            "SELECT binlog_file, binlog_pos, reset_state, last_error FROM lazy_wire_fire_status \
             WHERE rule = ? AND updated_at > ?",
            (rule, written_after),
        )
        .await
        .unwrap();
    c.disconnect().await.ok();
    r
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failures_retry_and_hold_the_position() {
    let root = need_db!();
    let db = Db::fresh(&root, "retry").await;
    shop(&db).await;
    let down = Mock::start().await;
    down.respond(|_| (503, "unavailable".into()));
    let up = Mock::start().await;
    db.target("down", "http", &down.url(), None, "{}").await;
    db.target("up", "http", &up.url(), None, "{}").await;
    for (rule, target) in [("a", "down"), ("b", "up")] {
        db.exec_params(
            "INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES (?, ?, 'POST /hook HTTP/1.1\n\n{{join keys \",\"}}', 100)",
            (rule, target),
        )
        .await;
        db.trigger(rule, "orders", Some("{{new.id}}"), None).await;
    }
    let inst = Instance::ready(config(&db, &[])).await;
    db.exec("INSERT INTO orders VALUES (1, 1, 'new', 1)").await;
    // The insert ended before this point (the binlog is shared with other tests).
    let after = binlog_end(&db).await;
    db.tick().await;
    wait_for(
        Duration::from_secs(10),
        "retries on the failing target",
        || async { (down.requests().len() >= 3).then_some(()) },
    )
    .await;
    wait_for(Duration::from_secs(10), "the working rule", || async {
        up.requests().iter().any(|r| r.body == "1").then_some(())
    })
    .await;
    wait_for(
        Duration::from_secs(10),
        "rule b past the insert",
        || async {
            let (bf, bp, _, _) = db.status("b").await?;
            ((bf, bp) >= after).then_some(())
        },
    )
    .await;
    sleep_ms(1000).await;
    let (af, ap, _, err) = db.status("a").await.unwrap();
    assert!((af, ap) < after, "rule a moved past its failing action");
    assert!(err.as_deref().is_some_and(|e| e.contains("503")), "{err:?}");
    let before = after;
    // Pending keys survive a restart: they are read again from the saved position.
    inst.stop().await;
    down.respond(|_| (200, "{}".into()));
    down.clear();
    let inst = Instance::ready(config(&db, &[])).await;
    wait_for(
        Duration::from_secs(10),
        "the key after the restart",
        || async { down.requests().iter().any(|r| r.body == "1").then_some(()) },
    )
    .await;
    wait_for(Duration::from_secs(10), "rule a to catch up", || async {
        let (af, ap, _, _) = db.status("a").await?;
        ((af, ap) > before).then_some(())
    })
    .await;
    inst.stop().await;
}

/// An account with only the documented grants (no SUPER or other admin rights: what Amazon
/// RDS lets the master user create) runs the tool end to end: it creates its tables, takes its
/// lock, streams the binlog, reads, fires and saves its position.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn least_privilege_account() {
    let root = need_db!();
    let db = Db::fresh(&root, "grants").await;
    db.exec("CREATE TABLE orders (id INT PRIMARY KEY, customer_id INT, status VARCHAR(20), total DECIMAL(10,2))")
        .await;
    let mariadb = {
        let mut c = db.conn().await;
        let v: String = c.query_first("SELECT VERSION()").await.unwrap().unwrap();
        c.disconnect().await.ok();
        v.contains("MariaDB")
    };
    let user = "'lwf_least'@'%'";
    db.exec(&format!("DROP USER IF EXISTS {user}")).await;
    db.exec(&format!("CREATE USER {user} IDENTIFIED BY 'least-pw'"))
        .await;
    db.exec(&format!(
        "GRANT REPLICATION SLAVE, REPLICATION CLIENT{} ON *.* TO {user}",
        if mariadb { ", BINLOG MONITOR" } else { "" }
    ))
    .await;
    db.exec(&format!(
        "GRANT SELECT, INSERT, UPDATE, DELETE, CREATE ON `{}`.* TO {user}",
        db.schema
    ))
    .await;
    let (scheme, rest) = root.split_once("://").unwrap();
    let host = rest.rsplit_once('@').map_or(rest, |(_, h)| h);
    let least = Db {
        schema: db.schema.clone(),
        dsn: format!(
            "{scheme}://lwf_least:least-pw@{host}/{}?prefer_socket=false",
            db.schema
        ),
    };
    // The tool's tables do not exist yet: the account creates them.
    let inst = Instance::ready(config(&least, &[])).await;
    let mock = Mock::start().await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    db.exec(
        "INSERT INTO lazy_wire_fire_rule (name, target, selects, template, debounce_ms) VALUES ('o', 'hook', \
         'SELECT id AS _key, status FROM orders WHERE id IN (:keys)', \
         'POST /o HTTP/1.1\n\n{{#each docs}}{{key}}={{doc.status}};{{/each}}', 100)",
    )
    .await;
    db.trigger("o", "orders", Some("{{new.id}}"), None).await;
    // The rule is picked up from its own row events.
    sleep_ms(1500).await;
    db.exec("INSERT INTO orders VALUES (7, 1, 'paid', 3)").await;
    let after = binlog_end(&db).await;
    db.tick().await;
    wait_for(Duration::from_secs(15), "the action", || async {
        mock.requests()
            .iter()
            .any(|r| r.body == "7=paid;")
            .then_some(())
    })
    .await;
    wait_for(Duration::from_secs(10), "the saved position", || async {
        let (f, p, _, _) = db.status("o").await?;
        ((f, p) >= after).then_some(())
    })
    .await;
    inst.stop().await;
    db.exec(&format!("DROP USER {user}")).await;
}

/// The SQL that the configuration defines runs on the query account (`LAZYWF_QUERY_*`), a
/// SELECT-only account with grants on the two source tables alone: a rule's selects and a
/// trigger's `keys_sql` work under it; a select that reads past its grants is refused by the
/// server, and the rule's status names it; lazywf's own tables stay on the main account.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn query_account_runs_the_configured_sql() {
    let root = need_db!();
    let db = Db::fresh(&root, "queryacct").await;
    db.exec("CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(50))")
        .await;
    db.exec("CREATE TABLE secret (id INT PRIMARY KEY)").await;
    db.exec("CREATE TABLE orders (id INT PRIMARY KEY, customer_id INT, status VARCHAR(20))")
        .await;
    let user = "'lwf_query'@'%'";
    db.exec(&format!("DROP USER IF EXISTS {user}")).await;
    db.exec(&format!("CREATE USER {user} IDENTIFIED BY 'query-pw'"))
        .await;
    for table in ["orders", "customers"] {
        db.exec(&format!(
            "GRANT SELECT ON `{}`.`{table}` TO {user}",
            db.schema
        ))
        .await;
    }
    let inst = Instance::ready(config(
        &db,
        &[
            ("LAZYWF_QUERY_USER", "lwf_query"),
            ("LAZYWF_QUERY_PASSWORD", "query-pw"),
        ],
    ))
    .await;
    let mock = Mock::start().await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    let template = "POST /o HTTP/1.1\n\n{{#each docs}}{{key}}={{doc.status}};{{/each}}";
    let good = json!([{"name": "by_id", "sql": "SELECT id AS _key, status FROM orders WHERE id IN (:keys)"}]);
    let refused = json!([{"name": "by_id_locked", "sql": "SELECT id AS _key, status FROM orders WHERE id IN (:keys) AND id IN (SELECT id FROM secret)"}]);
    for (name, selects) in [("good", good), ("locked", refused)] {
        db.exec_params(
            "INSERT INTO lazy_wire_fire_rule (name, target, selects, template, debounce_ms) VALUES (?, 'hook', ?, ?, 100)",
            (name, selects.to_string(), template),
        )
        .await;
    }
    db.trigger("good", "orders", Some("{{new.id}}"), None).await;
    db.trigger(
        "good",
        "customers",
        None,
        Some("SELECT id AS _key FROM orders WHERE customer_id = :new.id"),
    )
    .await;
    db.trigger("locked", "orders", Some("{{new.id}}"), None)
        .await;
    // The rules are picked up from their own row events.
    sleep_ms(1500).await;
    db.exec("INSERT INTO orders VALUES (7, 1, 'paid')").await;
    let after = binlog_end(&db).await;
    db.tick().await;
    wait_for(Duration::from_secs(15), "the select action", || async {
        mock.requests()
            .iter()
            .any(|r| r.body == "7=paid;")
            .then_some(())
    })
    .await;
    // The customer row's keys_sql finds the order: the same action again.
    mock.clear();
    db.exec("INSERT INTO customers VALUES (1, 'ann')").await;
    db.tick().await;
    wait_for(Duration::from_secs(15), "the keys_sql action", || async {
        mock.requests()
            .iter()
            .any(|r| r.body == "7=paid;")
            .then_some(())
    })
    .await;
    // The select reads a table the account has no grant on: the server refuses it, and the
    // status names the select. (A locking read, FOR UPDATE, is refused by MySQL only: MariaDB
    // needs just SELECT for it.)
    wait_for(
        Duration::from_secs(20),
        "the refusal in the status",
        || async {
            let (_, _, _, err) = db.status("locked").await?;
            err.filter(|e| e.contains("by_id_locked") && e.contains("denied"))
                .map(|_| ())
        },
    )
    .await;
    wait_for(Duration::from_secs(10), "the saved position", || async {
        let (f, p, _, _) = db.status("good").await?;
        ((f, p) >= after).then_some(())
    })
    .await;
    inst.stop().await;
    db.exec(&format!("DROP USER {user}")).await;
}

/// A query account that cannot connect stops the start, and the error names the setting, never
/// the password.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn query_account_that_cannot_connect_stops_the_start() {
    let root = need_db!();
    let db = Db::fresh(&root, "queryrefuse").await;
    let cfg = config(
        &db,
        &[
            ("LAZYWF_QUERY_USER", "lwf_nobody"),
            ("LAZYWF_QUERY_PASSWORD", "NOPE-query-7"),
        ],
    );
    // Not `engine::run` awaited directly: this seed's verdict belongs to the query account, and on a
    // box with IO pressure the boot was taken by a stalled control statement instead — the host's
    // answer read as the seed's failure (`tmp/out/lwf-worker-t5-p2/e2e-mysql84-f24.log`, FLAKE-24).
    // `run_until_start_fails` asks the supervisor's question again in that case and only that case.
    let shown = common::run_until_start_fails(cfg).await;
    assert!(shown.contains("LAZYWF_QUERY_"), "{shown}");
    assert!(!shown.contains("NOPE-query-7"), "{shown}");
}
/// `expect` is SQL over the response row: a condition on the body and a header holds the key
/// (and the rule's position) until the target's answer meets it; a condition naming `status`
/// replaces the 2xx default.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn expect_is_sql_over_the_response() {
    let root = need_db!();
    let db = Db::fresh(&root, "expect").await;
    shop(&db).await;
    let store = Mock::start().await;
    store.respond(|_| (200, r#"{"state":"busy"}"#.into()));
    store.headers(|_| vec![("X-Ack".into(), "yes".into())]);
    let gone = Mock::start().await;
    gone.respond(|_| (404, r#"{"found":false}"#.into()));
    db.target(
        "store",
        "http",
        &store.url(),
        Some(
            "JSON_UNQUOTE(JSON_EXTRACT(body, '$.state')) = 'stored' \
             AND JSON_UNQUOTE(JSON_EXTRACT(headers, '$.\"x-ack\"')) = 'yes'",
        ),
        "{}",
    )
    .await;
    db.target(
        "gone",
        "http",
        &gone.url(),
        Some("status IN (200, 404)"),
        "{}",
    )
    .await;
    for (rule, target) in [("a", "store"), ("b", "gone")] {
        db.exec_params(
            "INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES (?, ?, 'POST /hook HTTP/1.1\n\n{{join keys \",\"}}', 100)",
            (rule, target),
        )
        .await;
        db.trigger(rule, "orders", Some("{{new.id}}"), None).await;
    }
    let inst = Instance::ready(config(&db, &[])).await;
    db.exec("INSERT INTO orders VALUES (1, 1, 'new', 1)").await;
    let after = binlog_end(&db).await;
    db.tick().await;
    wait_for(Duration::from_secs(10), "the 404 accepted", || async {
        let (f, p, _, _) = db.status("b").await?;
        ((f, p) >= after).then_some(())
    })
    .await;
    assert_eq!(gone.requests().len(), 1, "an accepted 404 is not retried");
    wait_for(
        Duration::from_secs(10),
        "retries while the body says busy",
        || async { (store.requests().len() >= 2).then_some(()) },
    )
    .await;
    sleep_ms(1000).await;
    let (af, ap, _, err) = db.status("a").await.unwrap();
    assert!((af, ap) < after, "rule a moved past an unmet expect");
    assert!(
        err.as_deref()
            .is_some_and(|e| e.contains("`expect` not met")),
        "{err:?}"
    );
    // Larger than 64 KB: the whole answer reaches the condition.
    let pad = "x".repeat(100_000);
    store.respond(move |_| (200, format!(r#"{{"pad":"{pad}","state":"stored"}}"#)));
    wait_for(
        Duration::from_secs(30),
        "rule a past the insert",
        || async {
            let (f, p, _, _) = db.status("a").await?;
            ((f, p) >= after).then_some(())
        },
    )
    .await;
    inst.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reset_steps_run_in_order() {
    let root = need_db!();
    let db = Db::fresh(&root, "reset").await;
    db.exec("CREATE TABLE items (id INT PRIMARY KEY, title VARCHAR(50))")
        .await;
    db.exec("INSERT INTO items VALUES (1,'a'),(2,'b'),(3,'c'),(4,'d'),(5,'e')")
        .await;
    tables(&db).await;
    let mock = Mock::start().await;
    mock.respond(|r| {
        if r.path.starts_with("/items/_ids") {
            if r.path.contains("after=p1") {
                (200, r#"{"ids":["3","98"],"next":null}"#.into())
            } else {
                (200, r#"{"ids":["1","2","99"],"next":"p1"}"#.into())
            }
        } else {
            (200, "{}".into())
        }
    });
    db.target("idx", "http", &mock.url(), None, "{}").await;
    let steps = json!([
        {"once": true, "template": "DELETE /items/_cache HTTP/1.1\n\n"},
        {"for_each": "snapshot"},
        {"for_each": "stray", "list_template": "GET /items/_ids?after={{reset.next}} HTTP/1.1\n\n",
         "keys": "JSON_EXTRACT(body, '$.ids')", "next": "JSON_EXTRACT(body, '$.next')",
         "template": "POST /items/_strays HTTP/1.1\n\n{{json reset.keys}}"}
    ]);
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, selects, snapshot_keys_sql, template, reset_steps, debounce_ms) \
         VALUES ('items', 'idx', 'SELECT id AS _key, title FROM items WHERE id IN (:keys)', 'SELECT id AS _key FROM items', \
         'POST /items/_bulk HTTP/1.1\n\n{{#each docs}}{{key}}={{doc.title}};{{/each}}', ?, 100)",
        (steps.to_string(),),
    )
    .await;
    db.trigger("items", "items", Some("{{new.id}}"), None).await;
    let inst = Instance::ready(config(&db, &[])).await;
    let order = wait_for(Duration::from_secs(15), "the three steps", || async {
        let reqs = mock.requests();
        let once = reqs
            .iter()
            .position(|r| r.method == "DELETE" && r.path == "/items/_cache")?;
        let bulk = reqs
            .iter()
            .position(|r| r.path == "/items/_bulk" && r.body.contains("5=e"))?;
        let stray = reqs.iter().position(|r| r.path == "/items/_strays")?;
        Some((once, bulk, stray, reqs[stray].body.clone()))
    })
    .await;
    assert!(order.0 < order.1 && order.1 < order.2, "{order:?}");
    let strays: Vec<String> = serde_json::from_str(&order.3).unwrap();
    assert_eq!(strays, vec!["98".to_string(), "99".to_string()]);
    wait_for(Duration::from_secs(5), "reset done", || async {
        db.status("items")
            .await
            .filter(|s| s.2.starts_with("done"))
            .map(|_| ())
    })
    .await;

    // On request, the steps run again. The stamp is the operator's own — the engine reads the
    // write that changed `reset_requested` and never writes the column, so it stands as it was
    // written, which is also how the operator sees when they asked.
    mock.clear();
    db.exec(
        "UPDATE lazy_wire_fire_rule SET reset_requested = '2026-01-02 03:04:05.000006' \
         WHERE name = 'items'",
    )
    .await;
    wait_for(Duration::from_secs(15), "the requested reset", || async {
        let asked: Vec<Option<String>> = db
            .query(
                "SELECT CAST(reset_requested AS CHAR) FROM lazy_wire_fire_rule \
                 WHERE name = 'items'",
            )
            .await;
        let reqs = mock.requests();
        (asked == vec![Some("2026-01-02 03:04:05.000006".to_string())]
            && reqs.iter().any(|r| r.path == "/items/_strays"))
        .then_some(())
    })
    .await;
    inst.stop().await;
}

/// The Redis rules against one server: a document per key (SET / DEL) and the
/// clear-by-tag script in the Cm_Cache_Backend_Redis layout.
async fn redis_rules(
    root: &str,
    name: &str,
    endpoint: &str,
    username: Option<&str>,
    password: &str,
) {
    use lazy_wire_fire::targets::redis::{Client, RedisAddr, Reply};
    use lazy_wire_fire::tls::TlsSpec;
    let db = Db::fresh(root, name).await;
    db.exec("CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(50), active TINYINT)")
        .await;
    tables(&db).await;
    let pw_var = format!("LWF_TEST_{}_PW", name.to_uppercase());
    std::env::set_var(&pw_var, password);
    let redis = Client::new(
        RedisAddr::parse(endpoint).unwrap(),
        &TlsSpec::parse(None).unwrap(),
        username.map(str::to_string),
        Some(password.into()),
    )
    .unwrap();
    let t = Duration::from_secs(3);
    let cmd = |a: &[&str]| a.iter().map(|s| s.as_bytes().to_vec()).collect::<Vec<_>>();
    redis.command(&cmd(&["FLUSHDB"]), t).await.unwrap();
    // A tagged cache entry in the Cm_Cache_Backend_Redis layout.
    redis
        .command(&cmd(&["SADD", "zc:ti:app_TAG_1", "e1"]), t)
        .await
        .unwrap();
    redis
        .command(&cmd(&["HSET", "zc:k:e1", "d", "x"]), t)
        .await
        .unwrap();

    let mut vars = json!({"password": format!("env://{pw_var}"), "prefix": "app_"});
    if let Some(u) = username {
        vars["username"] = json!(u);
    }
    // SET answers OK, DEL a count, EVAL nil: `text` holds the first two, NULL the last.
    db.target(
        "cache",
        "redis",
        endpoint,
        Some("text IS NULL OR text = 'OK' OR text REGEXP '^[0-9]+$'"),
        &vars.to_string(),
    )
    .await;
    db.exec(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms) VALUES ('docs', 'cache', 'key', \
         'SELECT id AS _key, name, IF(active, NULL, ''delete'') AS _op FROM customers WHERE id IN (:keys)', \
         '{{#each docs}}{{#if (eq op \"delete\")}}DEL {{redis_quote target.vars.prefix key}}{{else}}SET {{redis_quote target.vars.prefix key}} {{redis_quote (json doc)}}{{/if}}{{/each}}', 100)",
    )
    .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES ('tags', 'cache', ?, 100)",
        ("EVAL \"for _,t in ipairs(ARGV) do local ids=redis.call('SMEMBERS','zc:ti:'..t) for _,i in ipairs(ids) do redis.call('DEL','zc:k:'..i) end redis.call('DEL','zc:ti:'..t) redis.call('SREM','zc:tags',t) end\" 0 {{#each keys}}{{target.vars.prefix}}{{upper (replace this \"[^A-Za-z0-9_]\" \"_\")}} {{/each}}",),
    )
    .await;
    db.trigger("docs", "customers", Some("{{new.id}}"), None)
        .await;
    db.trigger("tags", "customers", Some("tag-{{new.id}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;

    db.exec("INSERT INTO customers VALUES (1, 'Ann \"A\"', 1), (2, 'Bob', 1)")
        .await;
    let v = wait_for(Duration::from_secs(10), "SET app_1", || async {
        match redis.command(&cmd(&["GET", "app_1"]), t).await.ok()? {
            Reply::Bulk(Some(b)) => Some(String::from_utf8(b).unwrap()),
            _ => None,
        }
    })
    .await;
    assert_eq!(
        serde_json::from_str::<Value>(&v).unwrap(),
        json!({"name": "Ann \"A\""})
    );
    wait_for(
        Duration::from_secs(10),
        "the tagged entry cleared",
        || async {
            let r = redis
                .command(&cmd(&["EXISTS", "zc:k:e1", "zc:ti:app_TAG_1"]), t)
                .await
                .ok()?;
            (r == Reply::Int(0)).then_some(())
        },
    )
    .await;
    db.exec("UPDATE customers SET active = 0 WHERE id = 2")
        .await;
    wait_for(Duration::from_secs(10), "DEL app_2", || async {
        let r = redis.command(&cmd(&["EXISTS", "app_2"]), t).await.ok()?;
        (r == Reply::Int(0)
            && redis.command(&cmd(&["EXISTS", "app_1"]), t).await.ok()? == Reply::Int(1))
        .then_some(())
    })
    .await;
    inst.stop().await;
}

/// Redis 7, password `AUTH`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn redis_target() {
    let root = need_db!();
    redis_rules(&root, "redis", "127.0.0.1:34379/5", None, "redispw").await;
}

/// Valkey 8 with an ACL user (`AUTH user password`); its default user is off.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn valkey_target() {
    let root = need_db!();
    redis_rules(
        &root,
        "valkey",
        "127.0.0.1:34380/2",
        Some("lazywf"),
        "valkeypw",
    )
    .await;
}

// ——— the verdict one Redis reply earns its key —————————————————————————————————————————
//
// A Redis action is one command, so the reply IS the answer about that key: the target's `expect`
// judges it and nothing else. What the reply positively says decides the verdict — a reply the
// check will not have is that key's refusal, and its neighbours of the same flush are delivered
// and never sent again; a reply the check cannot be answered for at all (the database itself
// refuses the comparison) is nobody's refusal: the key waits, is sent again, and lands once the
// check can be answered. A DB of its own (`/7`, `/8`) keeps these tests off the keys `redis_rules`
// flushes.

/// A reply the target's `expect` will not have is that key's refusal alone: the keys whose
/// replies the check accepted are delivered once and never sent again, only the key whose command
/// answered wrongly is struck until it is dropped, and `last_error` says which command on which
/// endpoint, with the check that would not have it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn redis_an_expect_the_reply_will_not_vouch_for_is_refused_alone() {
    use lazy_wire_fire::targets::redis::{Client, RedisAddr, Reply};
    use lazy_wire_fire::tls::TlsSpec;
    let root = need_db!();
    let db = Db::fresh(&root, "redis_expect_verdict").await;
    db.exec("CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(50))")
        .await;
    tables(&db).await;
    let endpoint = "127.0.0.1:34379/7";
    std::env::set_var("LWF_TEST_RWD_PW", "redispw");
    let redis = Client::new(
        RedisAddr::parse(endpoint).unwrap(),
        &TlsSpec::parse(None).unwrap(),
        None,
        Some("redispw".into()),
    )
    .unwrap();
    let t = Duration::from_secs(3);
    let cmd = |a: &[&str]| a.iter().map(|s| s.as_bytes().to_vec()).collect::<Vec<_>>();
    // This test owns DB 7, so it starts from empty: a CI job that runs the suite against two
    // servers on one redis container (the "+ targets" job) would otherwise read the PREVIOUS leg's
    // `rwd:seen` counter and documents here, and "sent five times" would be true before the key
    // had been sent once.
    redis.command(&cmd(&["FLUSHDB"]), t).await.unwrap();

    // `SET` answers `OK`, so those keys pass. Key 2 pushes onto a list, which answers a COUNT: the
    // answer is about that command, the check will not have it, and the list counts the attempts.
    db.target(
        "cache",
        "redis",
        endpoint,
        Some("text = 'OK'"),
        &json!({"password": "env://LWF_TEST_RWD_PW"}).to_string(),
    )
    .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms) \
         VALUES ('rwd_docs', 'cache', 'key', ?, ?, 100)",
        (
            "SELECT id AS _key, name FROM customers WHERE id IN (:keys)",
            r#"{{#each docs}}{{#if (eq key "2")}}LPUSH rwd:seen 2{{else}}SET rwd:{{key}} {{redis_quote (json doc)}}{{/if}}{{/each}}"#,
        ),
    )
    .await;
    db.trigger("rwd_docs", "customers", Some("{{new.id}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;
    let start = binlog_end(&db).await;

    db.exec("INSERT INTO customers (id, name) VALUES (1,'Ann'),(2,'Bob'),(3,'Cy')")
        .await;
    let err = wait_for(
        Duration::from_secs(90),
        "key 2 refused by `expect` and dropped",
        || async {
            let (f, p, _, last) = db.status("rwd_docs").await?;
            let last = last?;
            (last.contains("key `2` refused 5 times, dropped") && (f, p) >= start).then_some(last)
        },
    )
    .await;
    // The verdict names the item: the command, the endpoint, and the check that was not met.
    assert!(
        err.contains("LPUSH on redis://127.0.0.1:34379/7: "),
        "{err}"
    );
    assert!(err.contains("`expect` not met"), "{err}");
    assert!(err.contains("text = 'OK'"), "{err}");
    // …and it is about key 2 only: the other two keys are nowhere in the drop line.
    assert!(!err.contains("key `1`"), "{err}");
    assert!(!err.contains("key `3`"), "{err}");

    // The keys whose replies the check accepted are in Redis, once, with their documents.
    for (k, name) in [("1", "Ann"), ("3", "Cy")] {
        let v = wait_for(Duration::from_secs(15), &format!("SET rwd:{k}"), || async {
            match redis
                .command(&cmd(&["GET", &format!("rwd:{k}")]), t)
                .await
                .ok()?
            {
                Reply::Bulk(Some(b)) => Some(String::from_utf8(b).unwrap()),
                _ => None,
            }
        })
        .await;
        assert_eq!(
            serde_json::from_str::<Value>(&v).unwrap(),
            json!({"name": name})
        );
    }
    // A refused key is sent again on every attempt, so its command ran on the server each time:
    // the refusal is the ANSWER's verdict on the record, not a send that was skipped.
    let attempts = wait_for(Duration::from_secs(15), "key 2 sent five times", || async {
        match redis.command(&cmd(&["LLEN", "rwd:seen"]), t).await.ok()? {
            Reply::Int(n) if n >= 5 => Some(n),
            _ => None,
        }
    })
    .await;
    assert_eq!(attempts, 5, "one refusal per attempt, no more");
    inst.stop().await;
}

/// A reply the check cannot be answered for at all — the comparison itself fails in the database,
/// over that reply's own text — is not that key's refusal: the key waits, is sent again, and is
/// delivered once the check can be answered. Nothing is struck and nothing is dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn redis_a_reply_the_expect_cannot_be_answered_for_waits_and_lands() {
    use lazy_wire_fire::targets::redis::{Client, RedisAddr, Reply};
    use lazy_wire_fire::tls::TlsSpec;
    let root = need_db!();
    let db = Db::fresh(&root, "redis_expect_error").await;
    db.exec("CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(50))")
        .await;
    tables(&db).await;
    let endpoint = "127.0.0.1:34379/8";
    std::env::set_var("LWF_TEST_RWE_PW", "redispw");
    let redis = Client::new(
        RedisAddr::parse(endpoint).unwrap(),
        &TlsSpec::parse(None).unwrap(),
        None,
        Some("redispw".into()),
    )
    .unwrap();
    let t = Duration::from_secs(3);
    let cmd = |a: &[&str]| a.iter().map(|s| s.as_bytes().to_vec()).collect::<Vec<_>>();
    // This test owns DB 8: empty at the start, so a job that runs the suite against two servers on
    // one redis container cannot read the previous leg's counter or documents here.
    redis.command(&cmd(&["FLUSHDB"]), t).await.unwrap();
    // The script answers the bulk `(` (and notes that it ran): a `(` is no regular expression, so
    // the check below cannot be answered for that reply.
    redis.command(&cmd(&["DEL", "rwe:seen"]), t).await.unwrap();
    let seen = || async {
        match redis.command(&cmd(&["LLEN", "rwe:seen"]), t).await.ok()? {
            Reply::Int(n) => Some(n),
            _ => None,
        }
    };

    // `text IS NULL` covers the sample row of the load-time check; `^[A-Z0-9]+$` is what an `OK`
    // answer satisfies; the last term asks MySQL to match an empty string against the reply AS A
    // PATTERN — which for the `(` of key 2 the database itself refuses, so the check cannot be
    // answered for that reply. `COALESCE(NULLIF(…, ''), '^$')` keeps the load-time check of the
    // sample row (whose `text` is empty) answerable: an empty reply is matched as `^$`, not as the
    // empty pattern MySQL refuses with "Illegal argument to a regular expression".
    db.target(
        "cache",
        "redis",
        endpoint,
        Some(
            "text IS NULL OR text REGEXP '^[A-Z0-9]+$' \
             OR '' NOT REGEXP COALESCE(NULLIF(JSON_UNQUOTE(text), ''), '^$')",
        ),
        &json!({"password": "env://LWF_TEST_RWE_PW"}).to_string(),
    )
    .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms) \
         VALUES ('rwe_docs', 'cache', 'key', ?, ?, 100)",
        (
            "SELECT id AS _key, name FROM customers WHERE id IN (:keys)",
            r#"{{#each docs}}{{#if (eq key "2")}}EVAL "redis.call('LPUSH','rwe:seen','2') return '('" 0{{else}}SET rwe:{{key}} {{redis_quote (json doc)}}{{/if}}{{/each}}"#,
        ),
    )
    .await;
    db.trigger("rwe_docs", "customers", Some("{{new.id}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;
    let start = binlog_end(&db).await;

    db.exec("INSERT INTO customers (id, name) VALUES (1,'Ann'),(2,'Bob'),(3,'Cy')")
        .await;
    // The check died over that reply: `last_error` carries the command and the endpoint of the
    // item the check could not be answered for (the wording of the server's own refusal is the
    // database's, so it is not asserted here — it is in the text that is printed with a failure).
    let err = wait_for(
        Duration::from_secs(90),
        "key 2 left waiting by a reply the check cannot answer",
        || async {
            let (_, _, _, last) = db.status("rwe_docs").await?;
            let last = last?;
            (last.contains("EVAL on redis://127.0.0.1:34379/8") && last.contains("`expect`"))
                .then_some(last)
        },
    )
    .await;
    assert!(err.contains("EVAL on redis://127.0.0.1:34379/8"), "{err}");
    assert!(err.contains("`expect`"), "{err}");
    // It waits: the key is sent again and again rather than refused, so nothing of it is given up.
    let before = wait_for(
        Duration::from_secs(30),
        "key 2 sent more than once",
        || async {
            let n = seen().await?;
            (n >= 2).then_some(n)
        },
    )
    .await;
    assert!(before >= 2, "the unjudgeable key was sent {before} times");
    let dropped = warn_lines(&["undelivered", "rwe_docs"]);
    assert!(
        dropped.is_empty(),
        "an unjudgeable reply dropped a key: {dropped:?}"
    );

    // The neighbours of the flush are not held hostage by it: their replies answered, their
    // documents are in Redis.
    for (k, name) in [("1", "Ann"), ("3", "Cy")] {
        let v = wait_for(Duration::from_secs(15), &format!("SET rwe:{k}"), || async {
            match redis
                .command(&cmd(&["GET", &format!("rwe:{k}")]), t)
                .await
                .ok()?
            {
                Reply::Bulk(Some(b)) => Some(String::from_utf8(b).unwrap()),
                _ => None,
            }
        })
        .await;
        assert_eq!(
            serde_json::from_str::<Value>(&v).unwrap(),
            json!({"name": name})
        );
    }

    // And the wait was the whole of it: once the check can be answered again, the key that was
    // waiting goes through and the position moves on.
    db.exec("UPDATE lazy_wire_fire_target SET `expect` = 'text IS NOT NULL' WHERE name = 'cache'")
        .await;
    let (_, _, _, last) = wait_for(
        Duration::from_secs(60),
        "the waiting key delivered once the check answers",
        || async {
            let s = db.status("rwe_docs").await?;
            ((s.0.clone(), s.1) >= (start.0.clone(), start.1) && seen().await? > before)
                .then_some(s)
        },
    )
    .await;
    assert!(
        !last.as_deref().unwrap_or("").contains("refused 5 times"),
        "the waiting key was given up after all: {last:?}"
    );
    inst.stop().await;
}

/// A TCP stand-in in front of a Redis: `cut` aborts the live connections and refuses new ones
/// until `heal`, so the engine sees its connection drop, as it does when Redis restarts.
struct Flaky {
    port: u16,
    down: std::sync::Arc<std::sync::atomic::AtomicBool>,
    refused: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    live: std::sync::Arc<std::sync::Mutex<Vec<tokio::task::AbortHandle>>>,
    /// Set: the answers to requests the engine writes *from here on* are swallowed — the
    /// request reaches the target, its reply never comes back. Bytes the engine had already
    /// written keep their answers, so an engine that is fully caught up is not forced into
    /// anything. `heal` and `cut` clear it.
    hold: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl Flaky {
    async fn start(upstream: &'static str) -> Flaky {
        use std::sync::atomic::Ordering::SeqCst;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let f = Flaky {
            port: listener.local_addr().unwrap().port(),
            down: Default::default(),
            refused: Default::default(),
            live: Default::default(),
            hold: Default::default(),
        };
        let (down, refused, live, hold) = (
            f.down.clone(),
            f.refused.clone(),
            f.live.clone(),
            f.hold.clone(),
        );
        tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            while let Ok((client, _)) = listener.accept().await {
                if down.load(SeqCst) {
                    refused.fetch_add(1, SeqCst);
                    continue; // the socket closes here: the engine reads end of stream
                }
                let hold = hold.clone();
                let task = tokio::spawn(async move {
                    if let Ok(server) = tokio::net::TcpStream::connect(upstream).await {
                        // A hand-rolled pump rather than `copy_bidirectional`, for one reason: the
                        // s2c direction must be able to swallow bytes mid-session while c2s keeps
                        // flowing, so a reply can die although its request really was delivered.
                        // Both halves live in this one task (a `select!` over the two reads, never
                        // one read after the other: bytes must move the instant they arrive): `cut`
                        // aborts the task and every socket of the session closes with it, so the
                        // engine reads the EOF its retry waits on.
                        let (mut cr, mut cw) = client.into_split();
                        let (mut sr, mut sw) = server.into_split();
                        let mut buf = vec![0u8; 8 * 1024];
                        let mut sbuf = vec![0u8; 8 * 1024];
                        // Was the last client chunk one the engine wrote while held? Then the
                        // answer coming back for it is the answer the fault owes, and it is lost.
                        let mut during = false;
                        // Has this session been answered once? A session that never was is still
                        // handshaking, and swallowing its very first reply would hang the engine
                        // before it ever wrote the flush the fault is about.
                        let mut answered = false;
                        loop {
                            tokio::select! {
                                r = cr.read(&mut buf) => {
                                    match r {
                                        Ok(0) | Err(_) => break,
                                        Ok(n) => {
                                            during = hold.load(SeqCst);
                                            if sw.write_all(&buf[..n]).await.is_err() {
                                                break;
                                            }
                                        }
                                    }
                                }
                                r = sr.read(&mut sbuf) => {
                                    match r {
                                        Ok(0) | Err(_) => break,
                                        Ok(n) => {
                                            if during && answered && hold.load(SeqCst) {
                                                continue; // the reply of a held request is lost
                                            }
                                            if cw.write_all(&sbuf[..n]).await.is_err() {
                                                return;
                                            }
                                            answered = true;
                                        }
                                    }
                                }
                            }
                        }
                    }
                });
                live.lock().unwrap().push(task.abort_handle());
            }
        });
        f
    }

    /// Swallow the answers to every request the engine writes from now on (its bytes still
    /// reach the target): the shape of an outage that starts between a request and its reply,
    /// which is what leaves a flush owed at a later `cut` — and, waited behind a
    /// flushed-and-acked point, forces that owed flush to be exactly the change written next.
    fn hold_s2c(&self) {
        self.hold.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    fn cut(&self) {
        self.down.store(true, std::sync::atomic::Ordering::SeqCst);
        self.hold.store(false, std::sync::atomic::Ordering::SeqCst);
        for h in self.live.lock().unwrap().drain(..) {
            h.abort();
        }
    }

    fn heal(&self) {
        self.down.store(false, std::sync::atomic::Ordering::SeqCst);
        self.hold.store(false, std::sync::atomic::Ordering::SeqCst);
    }

    fn refused(&self) -> usize {
        self.refused.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// One stream entry: its id and fields.
type Entry = (String, std::collections::BTreeMap<String, String>);

fn bulk(r: &lazy_wire_fire::targets::redis::Reply) -> String {
    match r {
        lazy_wire_fire::targets::redis::Reply::Bulk(Some(b)) => {
            String::from_utf8(b.clone()).unwrap()
        }
        other => panic!("not a bulk string: {other:?}"),
    }
}

/// `XRANGE` reply as entries, in stream order.
fn stream_entries(reply: lazy_wire_fire::targets::redis::Reply) -> Vec<Entry> {
    use lazy_wire_fire::targets::redis::Reply;
    let Reply::Array(Some(list)) = reply else {
        panic!("XRANGE reply: {reply:?}")
    };
    list.iter()
        .map(|e| {
            let Reply::Array(Some(parts)) = e else {
                panic!("stream entry: {e:?}")
            };
            let Reply::Array(Some(fields)) = &parts[1] else {
                panic!("stream fields: {:?}", parts[1])
            };
            let map = fields
                .chunks(2)
                .map(|kv| (bulk(&kv[0]), bulk(&kv[1])))
                .collect();
            (bulk(&parts[0]), map)
        })
        .collect()
}

/// The entries of a stream, once there are at least `n`.
async fn entries_at_least(redis: &lazy_wire_fire::targets::redis::Client, n: usize) -> Vec<Entry> {
    let t = Duration::from_secs(3);
    wait_for(
        Duration::from_secs(30),
        &format!("{n} stream entries"),
        || async {
            let r = redis
                .command(
                    &[
                        b"XRANGE".to_vec(),
                        b"orders:changes".to_vec(),
                        b"-".to_vec(),
                        b"+".to_vec(),
                    ],
                    t,
                )
                .await
                .ok()?;
            let e = stream_entries(r);
            (e.len() >= n).then_some(e)
        },
    )
    .await
}

/// A stream entry as (key, op, document).
fn change(f: &std::collections::BTreeMap<String, String>) -> (String, String, Value) {
    (
        f["key"].clone(),
        f["op"].clone(),
        serde_json::from_str(&f["doc"]).unwrap(),
    )
}

/// The redis kind as a stream producer: one `XADD` per changed key (its key, op and JSON
/// document) to `orders:changes` on db 6. A dropped connection is retried, and the entry arrives.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn redis_stream_target() {
    let root = need_db!();
    use lazy_wire_fire::targets::redis::{Client, RedisAddr};
    use lazy_wire_fire::tls::TlsSpec;
    let db = Db::fresh(&root, "redis_stream").await;
    db.exec("CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(20), qty INT)")
        .await;
    tables(&db).await;
    let proxy = Flaky::start("127.0.0.1:34379").await;
    let pw_var = "LWF_TEST_REDIS_STREAM_PW";
    std::env::set_var(pw_var, "redispw");
    let direct = Client::new(
        RedisAddr::parse("127.0.0.1:34379/6").unwrap(),
        &TlsSpec::parse(None).unwrap(),
        None,
        Some("redispw".into()),
    )
    .unwrap();
    let t = Duration::from_secs(3);
    direct.command(&[b"FLUSHDB".to_vec()], t).await.unwrap();

    let vars = json!({"password": format!("env://{pw_var}")});
    db.target(
        "stream",
        "redis",
        &format!("127.0.0.1:{}/6", proxy.port),
        None,
        &vars.to_string(),
    )
    .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms) VALUES ('changes', 'stream', 'key', ?, ?, 100)",
        (
            "SELECT id AS _key, sku, qty, NULL AS _op FROM orders WHERE id IN (:keys)",
            "{{#each docs}}XADD orders:changes * key {{redis_quote key}} op {{op}} doc {{redis_quote (json doc)}}{{/each}}",
        ),
    )
    .await;
    db.trigger("changes", "orders", Some("{{new.id}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;

    // Two inserts in one transaction: one entry per key, in no fixed order.
    db.exec("INSERT INTO orders VALUES (1, 'A-1', 3), (2, 'B-2', 1)")
        .await;
    let first = entries_at_least(&direct, 2).await;
    let mut got: Vec<_> = first.iter().map(|(_, f)| change(f)).collect();
    got.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        got,
        vec![
            ("1".into(), "upsert".into(), json!({"sku": "A-1", "qty": 3})),
            ("2".into(), "upsert".into(), json!({"sku": "B-2", "qty": 1})),
        ]
    );

    // Each later change, waited for, is one more entry. And before the fault is arranged, the
    // engine must be provably caught up: `/status` — not the stream — is the witness that the
    // entries so far are *acked*, because XRANGE sees an entry as soon as Redis stores it,
    // which is before the reply of its XADD reaches the engine.
    db.exec("UPDATE orders SET qty = 4 WHERE id = 1").await;
    let s = entries_at_least(&direct, 3).await;
    assert_eq!(s.len(), 3);
    assert_eq!(
        change(&s[2].1),
        ("1".into(), "upsert".into(), json!({"sku": "A-1", "qty": 4}))
    );
    inst.quiet().await;

    // The arrangement that makes the owed flush deterministic (FLAKE-30): with every answer
    // swallowed from here on, the key-2 delete is really delivered to Redis — the direct
    // XRANGE sees it — and really never confirmed to the engine. The cut below therefore
    // always finds that flush owed: the race #312 bounded by luck happens on every run.
    proxy.hold_s2c();
    db.exec("DELETE FROM orders WHERE id = 2").await;
    let s = entries_at_least(&direct, 4).await;
    assert_eq!(s.len(), 4);
    assert_eq!(
        (change(&s[3].1).0, change(&s[3].1).1),
        ("2".into(), "delete".into())
    );
    let del2 = change(&s[3].1);

    // Redis drops every connection and refuses new ones, and lazywf is at-least-once: the
    // flush whose reply died is owed, and its retry re-appends the entry once Redis answers
    // (the FLAKE-28 shape: 6 entries, not 5). Nothing may land while Redis is cut off: a
    // re-send needs a connection, every new one is refused, and the key-3 change — inserted
    // after the cut — has not been sent and cannot be. The whole tail past the settled four
    // is therefore the owed delete exactly once and then the key-3 change exactly once, in
    // that order (one lane carries one flush at a time, so the retry of the owed flush is
    // sent before the key-3 flush begins): any second copy of anything, stray entry or wrong
    // content fails here.
    proxy.cut();
    db.exec("INSERT INTO orders VALUES (3, 'C-3', 7)").await;
    wait_for(Duration::from_secs(30), "a refused connection", || async {
        (proxy.refused() >= 1).then_some(())
    })
    .await;
    let c3 = || {
        (
            "3".to_string(),
            "upsert".to_string(),
            json!({"sku": "C-3", "qty": 7}),
        )
    };
    let while_cut = entries_at_least(&direct, 0).await;
    assert_eq!(
        while_cut.len(),
        4,
        "nothing may land past the four settled entries while Redis is cut off (a re-send \
         needs a connection, and new ones are refused): {:?}",
        while_cut.iter().map(|(_, f)| change(f)).collect::<Vec<_>>()
    );
    proxy.heal();
    let s = wait_for(
        Duration::from_secs(30),
        "the owed delete re-appended and the key-3 entry",
        || async {
            let s = entries_at_least(&direct, 0).await;
            (s.len() >= 6).then_some(s)
        },
    )
    .await;
    let tail: Vec<_> = s.iter().skip(4).map(|(_, f)| change(f)).collect();
    eprintln!("forced owed tail: {tail:?}");
    assert_eq!(
        tail,
        vec![del2, c3()],
        "after the heal the lane re-sends the flush it owed at the cut — the key-2 delete, \
         once — and then the key-3 change, once: {tail:?}"
    );
    inst.stop().await;
}

/// Tag-based purging through a real Varnish (`LAZYWF_TEST_VARNISH`, compose profile
/// `varnish`; its backend is this test on 127.0.0.1:34682): pages tagged with a changed key are
/// banned, other pages stay cached.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn varnish_purges_by_tag() {
    let root = need_db!();
    let Ok(varnish) = std::env::var("LAZYWF_TEST_VARNISH") else {
        return eprintln!("LAZYWF_TEST_VARNISH not set: skipping");
    };
    use lazy_wire_fire::http::{BaseUrl, Client, RawRequest};
    use lazy_wire_fire::tls::TlsSpec;
    let backend = Mock::start_on(34682).await;
    backend.respond(|r| (200, format!("page {}", r.path)));
    backend.headers(|r| {
        let n = r.path.trim_start_matches("/p/").to_string();
        vec![
            ("X-Cache-Tags".into(), format!("item_{n},group_9")),
            ("Cache-Control".into(), "public, max-age=3600".into()),
        ]
    });
    let base = BaseUrl::parse(&varnish).unwrap();
    let client = Client::new(base.clone(), &TlsSpec::parse(Some("disabled")).unwrap()).unwrap();
    let get = |path: &str| {
        let mut r = RawRequest::parse(&format!("GET {path} HTTP/1.1\n\n"))
            .unwrap()
            .unwrap();
        r.set_header("Host", base.host_header());
        r
    };
    let hits = |b: &Mock, path: &str| b.requests().iter().filter(|r| r.path == path).count();

    let db = Db::fresh(&root, "varnish").await;
    db.exec("CREATE TABLE stock (product_id INT PRIMARY KEY, qty INT)")
        .await;
    db.exec("INSERT INTO stock VALUES (1, 5), (2, 5)").await;
    tables(&db).await;
    db.target("varnish", "http", &varnish, None, "{}").await;
    let steps = json!([{"once": true, "template": "PURGE / HTTP/1.1\nHost: {{endpoint.host}}\nX-Cache-Tags-Pattern: .*\n"}]);
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, reset_steps, batch_max_bytes, debounce_ms) VALUES ('purge', 'varnish', ?, ?, 7000, 100)",
        (
            "PURGE / HTTP/1.1\nHost: {{endpoint.host}}\nX-Cache-Tags-Pattern: {{#each keys}}((^|,){{regex_escape this}}(,|$)){{#unless @last}}|{{/unless}}{{/each}}\n",
            steps.to_string(),
        ),
    )
    .await;
    db.trigger("purge", "stock", Some("item_{{new.product_id}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;
    // The first start purges everything once.
    wait_for(Duration::from_secs(10), "the first-start purge", || async {
        db.status("purge")
            .await
            .filter(|s| s.2.starts_with("done"))
            .map(|_| ())
    })
    .await;
    for path in ["/p/1", "/p/2", "/p/1", "/p/2"] {
        let r = client
            .send(&get(path), Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(r.status, 200);
    }
    assert_eq!(
        (hits(&backend, "/p/1"), hits(&backend, "/p/2")),
        (1, 1),
        "pages are cached"
    );

    db.exec("UPDATE stock SET qty = 0 WHERE product_id = 1")
        .await;
    wait_for(Duration::from_secs(10), "page 1 purged", || async {
        client
            .send(&get("/p/1"), Duration::from_secs(5))
            .await
            .ok()?;
        (hits(&backend, "/p/1") >= 2).then_some(())
    })
    .await;
    client
        .send(&get("/p/2"), Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(hits(&backend, "/p/2"), 1, "page 2 is still cached");
    inst.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s3_target() {
    use aws_credential_types::Credentials;
    use lazy_wire_fire::http::{BaseUrl, Client, RawRequest};
    use lazy_wire_fire::tls::TlsSpec;
    let root = need_db!();
    let db = Db::fresh(&root, "s3").await;
    db.exec("CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(50))")
        .await;
    tables(&db).await;
    std::env::set_var("LWF_TEST_S3_AK", "lazywfaccess");
    std::env::set_var("LWF_TEST_S3_SK", "lazywfsecret");
    let creds = Credentials::new("lazywfaccess", "lazywfsecret", None, None, "e2e");
    let client = Client::new(
        BaseUrl::parse("http://127.0.0.1:34070").unwrap(),
        &TlsSpec::parse(None).unwrap(),
    )
    .unwrap();
    let bucket = format!("lwf{}", common::run_suffix());
    let s3 = |method: &str, path: String| {
        let mut r = RawRequest::parse(&format!("{method} {path} HTTP/1.1\n\n"))
            .unwrap()
            .unwrap();
        lazy_wire_fire::aws::sign(
            &mut r,
            "127.0.0.1:34070",
            "",
            "us-east-1",
            "s3",
            &creds,
            lazy_wire_fire::time::unix_now(),
        )
        .unwrap();
        r
    };
    let made = client
        .send(&s3("PUT", format!("/{bucket}")), Duration::from_secs(5))
        .await
        .unwrap();
    assert!(
        made.status == 200,
        "create bucket: {} {}",
        made.status,
        made.body_snippet()
    );

    db.target(
        "store",
        "http.s3",
        "",
        Some("status IN (200, 204)"),
        &json!({"bucket": bucket, "region": "us-east-1", "endpoint": "http://127.0.0.1:34070", "path_style": true,
                "access_key_ref": "env://LWF_TEST_S3_AK", "secret_key_ref": "env://LWF_TEST_S3_SK"})
        .to_string(),
    )
    .await;
    db.exec(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms) VALUES ('export', 'store', 'key', \
         'SELECT c.id AS _key, c.name FROM customers c WHERE c.id IN (:keys)', \
         '{{#each docs}}{{#if (eq op \"delete\")}}DELETE /customers/{{key}}.json HTTP/1.1\n\n{{else}}PUT /customers/{{key}}.json HTTP/1.1\nContent-Type: application/json\n\n{{json doc}}{{/if}}{{/each}}', 100)",
    )
    .await;
    db.exec("UPDATE lazy_wire_fire_rule SET selects = CONCAT(selects, '; SELECT id AS _key, IF(COUNT(*) = 0, ''delete'', NULL) AS _op FROM customers WHERE id IN (:keys) GROUP BY id') WHERE name = 'export'").await;
    db.trigger("export", "customers", Some("{{new.id}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;
    db.exec("INSERT INTO customers VALUES (7, 'Ann'), (8, 'Bob')")
        .await;
    for (id, name) in [(7, "Ann"), (8, "Bob")] {
        let body = wait_for(Duration::from_secs(10), "the object", || async {
            let r = client
                .send(
                    &s3("GET", format!("/{bucket}/customers/{id}.json")),
                    Duration::from_secs(5),
                )
                .await
                .ok()?;
            (r.status == 200).then(|| String::from_utf8(r.body).unwrap())
        })
        .await;
        assert_eq!(
            serde_json::from_str::<Value>(&body).unwrap(),
            json!({"name": name})
        );
    }
    db.exec("DELETE FROM customers WHERE id = 7").await;
    wait_for(Duration::from_secs(10), "the object deleted", || async {
        let r = client
            .send(
                &s3("GET", format!("/{bucket}/customers/7.json")),
                Duration::from_secs(5),
            )
            .await
            .ok()?;
        (r.status == 404).then_some(())
    })
    .await;
    inst.stop().await;
    // The bucket outlives this process on the shared versitygw container (the two halves of
    // `make test-e2e-all` answer to one and the same one), so the test empties and deletes it:
    // object 7 is already gone (the rule's delete, waited for above), a second DELETE of it is
    // the idempotent 204 S3 promises. These calls sit after the last assertion, so a refusal
    // fails the run without hiding a real failure; a run that died before here still leaves the
    // bucket, and it is the unique name (`run_suffix()`) that keeps that from breaking the next
    // run — the `409 BucketAlreadyExists` of 2026-11-29.
    for id in [7, 8] {
        let r = client
            .send(
                &s3("DELETE", format!("/{bucket}/customers/{id}.json")),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
        assert!(
            (200..300).contains(&r.status),
            "delete object {id}: {} {}",
            r.status,
            r.body_snippet()
        );
    }
    let gone = client
        .send(&s3("DELETE", format!("/{bucket}")), Duration::from_secs(5))
        .await
        .unwrap();
    assert!(
        (200..300).contains(&gone.status),
        "delete bucket: {} {}",
        gone.status,
        gone.body_snippet()
    );
}

/// An http target whose template sends the document as a YAML body (`{{yaml doc}}`, with the
/// `Content-Type` set by the template): the receiver parses the body back to the document.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn yaml_body_over_http() {
    let root = need_db!();
    let db = Db::fresh(&root, "yaml").await;
    db.exec("CREATE TABLE items (id INT PRIMARY KEY, sku VARCHAR(20), qty INT, price DECIMAL(10,1), active INT, note VARCHAR(200), gone DATE)")
        .await;
    tables(&db).await;
    let mock = Mock::start().await;
    mock.respond(|_| (200, "{}".into()));
    db.target("yamlhook", "http", &mock.url(), None, "{}").await;
    db.exec(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms) \
         VALUES ('y', 'yamlhook', 'key', \
         'SELECT id AS _key, sku, qty, price, active, note, gone FROM items WHERE id IN (:keys)', \
         '{{#each docs}}POST /items/{{key}} HTTP/1.1\nContent-Type: application/yaml\n\n{{yaml doc}}{{/each}}', 100)",
    )
    .await;
    db.trigger("y", "items", Some("{{new.id}}"), None).await;
    let inst = Instance::ready(config(&db, &[])).await;
    // A string a YAML reader would resolve as a date, one with a colon, and one whose line
    // breaks, `---` and `key: value` would start a new key, a new document or a new header of
    // the request if the helper let them through raw.
    db.exec("INSERT INTO items VALUES (1, 'sku: 1', 3, 12.5, 1, 'line1\\n---\\ninjected: yes\\nGET /evil HTTP/1.1', '2026-11-07')")
        .await;
    wait_for(Duration::from_secs(15), "the yaml body", || async {
        (!mock.requests().is_empty()).then_some(())
    })
    .await;
    let r = &mock.requests()[0];
    assert_eq!((r.method.as_str(), r.path.as_str()), ("POST", "/items/1"));
    assert_eq!(r.header("content-type"), Some("application/yaml"));
    assert_eq!(r.header("injected"), None);
    assert_eq!(
        r.yaml(),
        json!({
            "sku": "sku: 1",
            "qty": 3,
            "price": 12.5,
            "active": 1,
            "note": "line1\n---\ninjected: yes\nGET /evil HTTP/1.1",
            "gone": "2026-11-07"
        })
    );
    inst.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn xa_fires_only_after_commit() {
    let root = need_db!();
    {
        // A failed earlier run may have left its XA transactions prepared (they outlive the
        // connection) and holding locks.
        let mut c = mysql_async::Conn::new(
            mysql_async::Opts::from_url(&format!("{root}/?prefer_socket=false")).unwrap(),
        )
        .await
        .unwrap();
        for x in ["lwf1", "lwf2"] {
            let _ = c.query_drop(format!("XA ROLLBACK '{x}'")).await;
        }
        c.disconnect().await.ok();
    }
    let db = Db::fresh(&root, "xa").await;
    shop(&db).await;
    let mock = Mock::start().await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    db.exec("INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES ('o', 'hook', 'POST /k HTTP/1.1\n\n{{join keys \",\"}}', 50)").await;
    db.trigger("o", "orders", Some("{{new.id}}"), None).await;
    let inst = Instance::ready(config(&db, &[])).await;
    let mut c = db.conn().await;
    for q in [
        "XA START 'lwf1'",
        "INSERT INTO orders VALUES (21, 1, 'x', 1)",
        "XA END 'lwf1'",
        "XA PREPARE 'lwf1'",
    ] {
        c.query_drop(q).await.unwrap();
    }
    // MariaDB keeps a prepared XA transaction attached to its connection: one each.
    let mut c2 = db.conn().await;
    for q in [
        "XA START 'lwf2'",
        "INSERT INTO orders VALUES (22, 1, 'x', 1)",
        "XA END 'lwf2'",
        "XA PREPARE 'lwf2'",
    ] {
        c2.query_drop(q).await.unwrap();
    }
    sleep_ms(1500).await;
    assert!(
        mock.requests().is_empty(),
        "prepared XA work fired: {:?}",
        mock.requests()
    );
    c2.query_drop("XA ROLLBACK 'lwf2'").await.unwrap();
    c.query_drop("XA COMMIT 'lwf1'").await.unwrap();
    c.query_drop("INSERT INTO orders VALUES (23, 1, 'x', 1)")
        .await
        .unwrap();
    wait_for(Duration::from_secs(10), "the committed keys", || async {
        let all: Vec<String> = mock
            .requests()
            .iter()
            .flat_map(|r| r.body.split(',').map(str::to_string).collect::<Vec<_>>())
            .collect();
        (all.contains(&"21".to_string()) && all.contains(&"23".to_string())).then_some(all)
    })
    .await;
    sleep_ms(300).await;
    assert!(
        !mock
            .requests()
            .iter()
            .any(|r| r.body.split(',').any(|k| k == "22")),
        "rolled back XA work fired"
    );
    c.disconnect().await.ok();
    c2.disconnect().await.ok();
    inst.stop().await;
}

/// The XA floor across a restart: an XA that starts before a plain transaction but commits
/// after it must keep the rule's saved position at its start while its keys are unflushed —
/// or the restart resumes past its COMMIT and the keys are lost (the core's `pin` is what
/// keeps the floor the minimum, `apply` in `src/engine.rs`). Two things are read back rather
/// than assumed: the XA's start, from the binlog ([`xa_group_start`]) because the snapshot
/// before `XA START` is only a lower bound once other sessions write to this server; and the
/// saved position, from a status row written after both keys were refused ([`status_row`])
/// because until the engine has applied the XA's rows the buffer holds only the later key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn xa_committed_after_a_later_transaction_keeps_its_floor_across_a_restart() {
    let root = need_db!();
    {
        // A failed earlier run may have left 'lwf3' prepared on the shared server.
        let mut c = mysql_async::Conn::new(
            mysql_async::Opts::from_url(&format!("{root}/?prefer_socket=false")).unwrap(),
        )
        .await
        .unwrap();
        let _ = c.query_drop("XA ROLLBACK 'lwf3'").await;
        c.disconnect().await.ok();
    }
    let db = Db::fresh(&root, "xafloor").await;
    shop(&db).await;
    let mock = Mock::start().await;
    // Nothing may be confirmed while the keys are pending: every flush is refused, so the
    // saved position is the pinned floor alone (like `failures_retry_and_hold_the_position`).
    mock.respond(|_| (500, "unavailable".into()));
    db.target("hook", "http", &mock.url(), None, "{}").await;
    db.exec("INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES ('o', 'hook', 'POST /k HTTP/1.1\n\n{{join keys \",\"}}', 100)").await;
    db.trigger("o", "orders", Some("{{new.id}}"), None).await;
    let inst = Instance::ready(config(&db, &[])).await;
    sleep_ms(300).await;
    // The XA opens first, so its start is the position the floor must stay at. This snapshot is
    // a lower bound for it only; the real one comes from the binlog after the COMMIT below.
    let xa_at = binlog_end(&db).await;
    let mut c = db.conn().await;
    for q in [
        "XA START 'lwf3'",
        "INSERT INTO orders VALUES (31, 1, 'x', 1)",
        "XA END 'lwf3'",
        "XA PREPARE 'lwf3'",
    ] {
        c.query_drop(q).await.unwrap();
    }
    // A filler transaction of its own, so the plain transaction's group does not begin right after
    // the XA's. (`shop` fills no tables, so the UPDATE this test used to run here matched no rows
    // and wrote nothing to the binlog at all. `order_tags` has no rule, so it marks no keys.)
    db.exec("INSERT INTO order_tags VALUES (31, 'filler')")
        .await;
    let plain_at = binlog_end(&db).await;
    assert!(xa_at < plain_at, "the filler must move the position");
    db.exec("INSERT INTO orders VALUES (32, 1, 'n', 1)").await;
    c.query_drop("XA COMMIT 'lwf3'").await.unwrap();
    // The flush is refused and both keys stay pending, so the rule's saved position must hold at
    // the XA's start — not climb to the plain transaction's. Both keys have to have reached the
    // target first: the XA's rows arrive with its COMMIT, and until the engine has applied them
    // the buffer holds only the plain key, whose origin is legitimately above the XA's start.
    wait_for(
        Duration::from_secs(15),
        "both keys refused at the target",
        || async {
            let keys: Vec<String> = mock
                .requests()
                .iter()
                .flat_map(|r| r.body.split(',').map(|k| k.trim().to_string()))
                .collect();
            (keys.iter().any(|k| k == "31") && keys.iter().any(|k| k == "32")).then_some(())
        },
    )
    .await;
    // Then the status row the engine wrote *after* that moment. The XA's re-pin moves the position
    // and `persist` rewrites a row whose position has moved, so this is the floor with the XA's key
    // in the buffer — not the row the first refused flush left behind (the old test slept 600 ms
    // and read whatever was there, which is why it hid the order of these two events).
    let after = server_now(&db).await;
    let (f, p, ..) = wait_for(
        Duration::from_secs(30),
        "the refused flush in the status row, rewritten after the XA landed",
        || async {
            status_row(&db, "o", &after)
                .await
                .filter(|(_, _, _, e)| e.as_deref().is_some_and(|e| e.contains("500")))
        },
    )
    .await;
    // The XA's own start, read back from the binlog: `xa_at` is only a lower bound, because
    // another session can commit between the snapshot and `XA START` (the engine's status
    // write, or a test running in parallel on this server), and then the XA's group starts
    // that much later — and holding the floor there is right, not a climb past it.
    let xa_start = xa_group_start(&db, &xa_at, "lwf3")
        .await
        .unwrap_or_else(|| panic!("no XA PREPARE for 'lwf3' in the binlog after {xa_at:?}"));
    assert!(
        xa_at <= xa_start && xa_start < plain_at,
        "the XA's group must begin between {xa_at:?} (taken before XA START) and {plain_at:?} \
         (taken before the plain transaction), got {xa_start:?}"
    );
    assert!(
        (f.clone(), p) <= xa_start,
        "the rule position climbed past the XA start while its keys are unflushed: \
         saved ({f},{p}), xa start {xa_start:?}"
    );
    // Restart with the target still down, then let it through: a resume point above the
    // XA start would skip its PREPARE/COMMIT and lose key 31 forever.
    inst.stop().await;
    mock.clear(); // only deliveries after the restart may be seen
    let inst = Instance::ready(config(&db, &[])).await;
    mock.respond(|_| (200, r#"{"errors":false}"#.into()));
    wait_for(
        Duration::from_secs(15),
        "both keys after the restart",
        || async {
            let all: Vec<String> = mock
                .requests()
                .iter()
                .flat_map(|r| r.body.split(',').map(str::to_string).collect::<Vec<_>>())
                .collect();
            (all.contains(&"31".to_string()) && all.contains(&"32".to_string())).then_some(all)
        },
    )
    .await;
    c.disconnect().await.ok();
    inst.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ddl_resets_and_rules_change_live() {
    let root = need_db!();
    let db = Db::fresh(&root, "live").await;
    shop(&db).await;
    let mock = Mock::start().await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    let steps = json!([{"once": true, "template": "PURGE /all HTTP/1.1\n\n"}]).to_string();
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, reset_steps, debounce_ms) VALUES ('o', 'hook', \
         'POST /k HTTP/1.1\n\n{{join keys \",\"}}', ?, 50)",
        (steps,),
    )
    .await;
    db.trigger("o", "orders", Some("{{new.id}}"), None).await;
    let inst = Instance::ready(config(&db, &[])).await;
    // First start: the reset ran once.
    wait_for(Duration::from_secs(10), "the first-start reset", || async {
        mock.requests()
            .iter()
            .any(|r| r.method == "PURGE")
            .then_some(())
    })
    .await;
    mock.clear();
    db.exec("TRUNCATE TABLE orders").await;
    wait_for(
        Duration::from_secs(10),
        "the reset after TRUNCATE",
        || async {
            mock.requests()
                .iter()
                .any(|r| r.method == "PURGE")
                .then_some(())
        },
    )
    .await;

    // A rule added while running fires, a changed template is used right away.
    db.exec("INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES ('c', 'hook', 'POST /customers HTTP/1.1\n\n{{join keys}}', 50)").await;
    db.trigger("c", "customers", Some("cust-{{new.id}}"), None)
        .await;
    db.exec("UPDATE lazy_wire_fire_rule SET template = 'POST /k2 HTTP/1.1\n\n{{join keys \",\"}}' WHERE name = 'o'").await;
    // Both config writes are in the engine before the rows go in: each rule's own row moved past
    // them, which is the proof the reload those writes armed has run (see `wait_rule_past`). The
    // fixed 500 ms this used to sleep is shorter than a poll on a loaded box, and a flush that
    // beats the reload answers the rows with the OLD template — the keys are consumed, `/k2`
    // never arrives, and the wait below is the thing that fails for a cause it says nothing about.
    let edited_at = binlog_end(&db).await;
    db.tick().await;
    wait_rule_past(&db, "o", &edited_at).await;
    // The new rule's row exists only once a reload has added it: the same wait is what proves
    // `c` is loaded, rather than arriving in the same race as the rows.
    wait_rule_past(&db, "c", &edited_at).await;
    mock.clear();
    db.exec("INSERT INTO customers VALUES (5, 'Eve')").await;
    db.exec("INSERT INTO orders VALUES (31, 5, 'new', 1)").await;
    wait_for(Duration::from_secs(10), "both rules", || async {
        let r = mock.requests();
        (r.iter()
            .any(|r| r.path == "/customers" && r.body == "cust-5")
            && r.iter().any(|r| r.path == "/k2" && r.body == "31"))
        .then_some(())
    })
    .await;
    inst.stop().await;
}

/// The route cache (the hot-path audit's finding 8) must not turn a live rule edit into the
/// old world: the rebuild that carries the edit drops the built routes, so the next event of
/// the table is answered by the rule as it is now — its template, then its key — and not by
/// what the first event was routed with. A cache that survived the edit would keep every
/// following row on `/o1`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_live_rule_edit_is_answered_by_the_new_route_not_the_cached_one() {
    let root = need_db!();
    let db = Db::fresh(&root, "rtedit").await;
    shop(&db).await;
    let mock = Mock::start().await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    db.exec("INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES ('o', 'hook', 'POST /o1 HTTP/1.1\n\n{{join keys \",\"}}', 50)").await;
    db.trigger("o", "orders", Some("{{new.id}}"), None).await;
    let inst = Instance::ready(config(&db, &[])).await;
    // The route is built here, once; the events that follow are answered from the cache.
    db.exec("INSERT INTO orders VALUES (1, 1, 'new', 1)").await;
    wait_for(Duration::from_secs(10), "the first route", || async {
        (fired(&mock.requests(), "/o1") == ["1"]).then_some(())
    })
    .await;

    // Edit the template while the engine is running.
    db.exec("UPDATE lazy_wire_fire_rule SET template = 'POST /o2 HTTP/1.1\n\n{{join keys \",\"}}' WHERE name = 'o'").await;
    db.exec("INSERT INTO orders VALUES (2, 1, 'new', 2)").await;
    wait_for(Duration::from_secs(10), "the edited template", || async {
        (fired(&mock.requests(), "/o2") == ["2"]).then_some(())
    })
    .await;
    // And the route that edit built is the one kept: a following event of the same table is
    // answered by it too, not re-read back onto the old template.
    db.exec("UPDATE orders SET total = 3 WHERE id = 2").await;
    wait_for(
        Duration::from_secs(10),
        "the rebuilt route kept",
        || async {
            (fired(&mock.requests(), "/o2")
                .iter()
                .filter(|k| *k == "2")
                .count()
                >= 2)
                .then_some(())
        },
    )
    .await;
    let r = mock.requests();
    assert_eq!(
        fired(&r, "/o1"),
        ["1"],
        "the edit reached some events and not others: {r:?}"
    );

    // Edit the key the same way: the trigger row changes, so what the route marks changes.
    db.exec("UPDATE lazy_wire_fire_trigger SET `key` = 'x_{{new.id}}' WHERE rule = 'o' AND source_table = 'orders'")
        .await;
    db.exec("INSERT INTO orders VALUES (3, 1, 'new', 3)").await;
    wait_for(Duration::from_secs(10), "the edited key", || async {
        (fired(&mock.requests(), "/o2").contains(&"x_3".to_string())).then_some(())
    })
    .await;
    inst.stop().await;
}

/// An `ALTER` that adds a column to a watched table has to reach both caches before the first
/// row of the new shape: the layout (so the new column can be named at all) and the route
/// beside it (so the columns a `Watched` decodes are not the ones of the table before it).
/// The second rule keys on the column the `ALTER` adds — a route built while the table had
/// four columns can never produce its key. And the pinned backstop message ("... in the
/// binlog but ...") stays silent: the rows never arrived at a layout that lagged them, which
/// is what dropping the route together with the layout is for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_alter_mid_run_rebuilds_the_route_and_the_rule_keeps_decoding() {
    let root = need_db!();
    let db = Db::fresh(&root, "altd").await;
    shop(&db).await;
    let mock = Mock::start().await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    db.exec("INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES ('o', 'hook', 'POST /o HTTP/1.1\n\n{{join keys \",\"}}', 50)").await;
    db.trigger("o", "orders", Some("{{new.id}}"), None).await;
    db.exec("INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES ('nt', 'hook', 'POST /nt HTTP/1.1\n\n{{join keys \",\"}}', 50)").await;
    db.trigger("nt", "orders", Some("n_{{new.note}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;
    db.exec("INSERT INTO orders VALUES (1, 1, 'new', 1)").await;
    wait_for(
        Duration::from_secs(10),
        "the rule on the plain table",
        || async { (fired(&mock.requests(), "/o") == ["1"]).then_some(()) },
    )
    .await;

    // The `ALTER` mid-run, then a row of the new shape on both rules.
    db.exec("ALTER TABLE orders ADD COLUMN note VARCHAR(20)")
        .await;
    db.exec("INSERT INTO orders VALUES (2, 1, 'new', 2, 'hi')")
        .await;
    wait_for(
        Duration::from_secs(10),
        "the new shape on the plain rule",
        || async { (fired(&mock.requests(), "/o").contains(&"2".to_string())).then_some(()) },
    )
    .await;
    wait_for(
        Duration::from_secs(10),
        "the column the ALTER added",
        || async { (fired(&mock.requests(), "/nt").contains(&"n_hi".to_string())).then_some(()) },
    )
    .await;

    // The layout behind the rows moved once, with the `ALTER`, and the rows never outran it:
    // the backstop that names such a lag has nothing to say about this schema.
    let stale: Vec<String> = warnings()
        .into_iter()
        .filter(|l| l.contains(&db.schema) && l.contains("in the binlog but"))
        .collect();
    assert!(
        stale.is_empty(),
        "the layout lagged the binlog across the ALTER: {stale:?}"
    );
    // And an added column is not a dropped or replaced table: no continuity was lost, so no
    // reset reason appeared on either rule. The rows are the engine's to write when its loop
    // tick comes (status::write rides the persist deadline, and a busy shared server can push
    // that tick out), so poll for both before unwrapping either — the pattern of the
    // virtual-column test beside this one.
    let resets = wait_for(
        Duration::from_secs(15),
        "the status rows of both rules",
        || async {
            let mut got = Vec::new();
            for name in ["o", "nt"] {
                let (_, _, reset, _) = db.status(name).await?;
                got.push((name, reset));
            }
            Some(got)
        },
    )
    .await;
    for (name, reset) in resets {
        assert!(
            reset.starts_with("missing: first start"),
            "the {name} rule lost continuity across the ALTER: {reset}"
        );
    }
    inst.stop().await;
}

/// Editing a rule rebuilds the routes of its tables, and a rebuild re-runs every check the first
/// build ran and rebuilds every list they produced — including the per-trigger read lists a short
/// row image is judged against. A route that came back without them would refuse every short row it
/// cannot judge, and the rule that reads only real columns would stop marking after an edit: that is
/// what this pins, on the servers that run short, where the lists are asked at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rule_edit_keeps_the_reads_a_short_image_is_judged_against() {
    /// The keys every request carried in its `X-Keys` header.
    fn keys(m: &Mock) -> std::collections::BTreeSet<String> {
        m.requests()
            .iter()
            .filter_map(|r| r.header("x-keys"))
            .flat_map(|k| k.split('|').map(str::to_string))
            .collect()
    }

    /// The rule's row of `/status`, once the engine has written one. A key reaching the target and
    /// the status row being written are separate ticks (the row rides the persist deadline, and a
    /// busy shared server pushes that tick out), so a test that reads the row right after a key
    /// arrived must poll for it — the pattern of the test above this one.
    async fn status_of(db: &Db, rule: &'static str) -> (String, u64, String, Option<String>) {
        wait_for(
            Duration::from_secs(15),
            "the rule's row of /status",
            || async { db.status(rule).await },
        )
        .await
    }

    let root = need_db!();
    let db = Db::fresh(&root, "vnores").await;
    db.exec(
        "CREATE TABLE items (id INT PRIMARY KEY, price INT, price_x2 INT AS (price * 2) VIRTUAL, \
         name VARCHAR(50), stock INT)",
    )
    .await;
    tables(&db).await;

    // Which world this server is in, from its own wire (as the virtual-column test does): an
    // UPDATE image that holds fewer than the five named columns is one that omits the VIRTUAL.
    let facts = wire_facts(&db, "items", 2, || async {
        db.exec("INSERT INTO items (id, price, name, stock) VALUES (1, 5, 'probe', 3)")
            .await;
        db.exec("UPDATE items SET stock = 9 WHERE id = 1").await;
    })
    .await;
    for line in &facts {
        println!("vnores {line}");
    }
    let short = facts.iter().any(|l| {
        l.starts_with("Update") && l.contains("value(s)") && !l.contains("row image 5 value(s)")
    });

    let mock = Mock::start().await;
    mock.respond(|_| (200, "{}".into()));
    db.target("hook", "http", &mock.url(), None, "{}").await;
    db.exec(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES \
         ('v', 'hook', 'PURGE /keys HTTP/1.1\nHost: {{endpoint.host}}\nX-Keys: \
          {{#each keys}}{{this}}{{#unless @last}}|{{/unless}}{{/each}}\n', 100)",
    )
    .await;
    db.trigger("v", "items", Some("{{new.name}}"), None).await;
    // The rule that reads the VIRTUAL column itself: the one rule here whose rows a short image
    // cannot answer, so it is the one whose refusal the rebuild has to keep reporting.
    db.exec(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES \
         ('g', 'hook', 'PURGE /keys HTTP/1.1\nHost: {{endpoint.host}}\nX-Keys: \
          {{#each keys}}{{this}}{{#unless @last}}|{{/unless}}{{/each}}\n', 100)",
    )
    .await;
    db.trigger("g", "items", Some("px_{{new.price_x2}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;
    db.exec("INSERT INTO items (id, price, name, stock) VALUES (2, 7, 'gadget', 4)")
        .await;
    db.exec("UPDATE items SET stock = 5 WHERE id = 2").await;
    let got = wait_for(
        Duration::from_secs(15),
        "the name of the row, on either kind of server",
        || async {
            let got = keys(&mock);
            (got.contains("gadget") && got.contains("px_14")).then_some(got)
        },
    )
    .await;
    assert!(
        got.contains("gadget") && got.contains("px_14"),
        "a rule that reads real columns did not mark from a complete or paired image: {got:?}"
    );
    // Nothing is refused at load: the rule that reads a column behind the VIRTUAL one reports
    // nothing, because the image's own names tell it where that column's value is.
    let s = status_of(&db, "v").await;
    assert!(
        s.3.is_none(),
        "the rule that reads real columns reports {:?}",
        s.3
    );
    if short {
        // The UPDATE of `stock` could not be answered for the rule on the VIRTUAL column, and that
        // refusal is on the rule the moment the row is read.
        wait_for(
            Duration::from_secs(15),
            "the refusal on the status",
            || async {
                let s = db.status("g").await?;
                (s.3.as_deref()
                    .is_some_and(|e| e.contains("price_x2") && e.contains("came up short")))
                .then_some(())
            },
        )
        .await;
    }

    // The edit: the rule's routes are dropped and built again. The rebuilt route must carry the read
    // lists its triggers were judged by — a rebuild that lost them would refuse every short row
    // (`'bolt'` below would never mark) — and must keep reporting the refusal of the row it cannot
    // answer, rather than remembering it as a rule that was never refused.
    db.exec(
        "UPDATE lazy_wire_fire_rule SET template = 'PURGE /keys2 HTTP/1.1\nHost: {{endpoint.host}}\nX-Keys: \
          {{#each keys}}{{this}}{{#unless @last}}|{{/unless}}{{/each}}\n' WHERE name = 'v'",
    )
    .await;
    db.exec("UPDATE items SET stock = 6 WHERE id = 2").await;
    db.exec("INSERT INTO items (id, price, name, stock) VALUES (3, 2, 'bolt', 1)")
        .await;
    let got = wait_for(
        Duration::from_secs(15),
        "the name of the row after the rebuild",
        || async {
            let got = keys(&mock);
            (got.contains("bolt")).then_some(got)
        },
    )
    .await;
    assert!(
        got.contains("gadget"),
        "the rebuild lost the keys of the rows it can read: {got:?}"
    );
    let s = status_of(&db, "v").await;
    assert!(s.3.is_none(), "the rebuilt route reports {:?}", s.3);
    if short {
        let err = status_of(&db, "g")
            .await
            .3
            .expect("the rebuilt route still says why the row is refused");
        assert!(
            err.contains("price_x2"),
            "the refusal after the edit says {err}"
        );
        // and still nothing of a refused row reaches the target. What a positional read of that
        // UPDATE image would have handed the trigger is the value of the column standing where
        // `price_x2` would have been — the row's own `name` — so `px_gadget` is the key that proves
        // the row was read by position. It never arrives. `px_4` does, from the INSERT of the row
        // after the rebuild: an INSERT image holds every column, so the same rule keeps keying the
        // rows it can read. The refusal is about a row, not about the rule.
        inst.quiet().await;
        let got = keys(&mock);
        assert!(
            !got.iter().any(|k| k.starts_with("px_gadget")),
            "a refused row was read by position and keyed under its name: {got:?}"
        );
        assert!(
            got.contains("px_4"),
            "the refusal of one row silenced the rule for its readable inserts too: {got:?}"
        );
    } else {
        wait_for(
            Duration::from_secs(15),
            "the generated value of the new row",
            || async { keys(&mock).contains("px_4").then_some(()) },
        )
        .await;
        let s = status_of(&db, "g").await;
        assert!(
            s.3.is_none(),
            "the rule that reads the column reports {:?}",
            s.3
        );
    }
    inst.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rule_enabled_again_replays_what_it_missed() {
    let root = need_db!();
    let db = Db::fresh(&root, "reenable").await;
    shop(&db).await;
    let mock = Mock::start().await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    let steps = json!([{"once": true, "template": "PURGE /all HTTP/1.1\n\n"}]).to_string();
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, reset_steps, debounce_ms) VALUES ('o', 'hook', \
         'POST /o HTTP/1.1\n\n{{join keys \",\"}}', ?, 50)",
        (steps,),
    )
    .await;
    db.trigger("o", "orders", Some("{{new.id}}"), None).await;
    db.exec("INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES ('c', 'hook', 'POST /c HTTP/1.1\n\n{{join keys \",\"}}', 50)").await;
    db.trigger("c", "customers", Some("{{new.id}}"), None).await;
    let inst = Instance::ready(config(&db, &[])).await;
    wait_for(Duration::from_secs(10), "the first-start reset", || async {
        mock.requests()
            .iter()
            .any(|r| r.method == "PURGE")
            .then_some(())
    })
    .await;
    db.exec("INSERT INTO customers VALUES (1, 'a')").await;
    db.exec("INSERT INTO orders VALUES (1, 1, 'n', 1)").await;
    wait_for(Duration::from_secs(10), "both rules", || async {
        let r = mock.requests();
        (fired(&r, "/o") == ["1"] && fired(&r, "/c") == ["1"]).then_some(())
    })
    .await;
    inst.quiet().await;

    // Disabled: its changes stay in the binlog, the other rule goes on.
    db.exec("UPDATE lazy_wire_fire_rule SET enabled = 0 WHERE name = 'o'")
        .await;
    wait_for(Duration::from_secs(10), "the rule disabled", || async {
        inst.health.status()["rules"]
            .get("o")
            .is_none()
            .then_some(())
    })
    .await;
    mock.clear();
    db.exec("INSERT INTO orders VALUES (2, 1, 'n', 1)").await;
    db.exec("UPDATE orders SET total = 2 WHERE id = 2").await;
    db.exec("INSERT INTO orders VALUES (3, 1, 'n', 1)").await;
    db.exec("INSERT INTO customers VALUES (2, 'b')").await;
    wait_for(Duration::from_secs(10), "the other rule", || async {
        (fired(&mock.requests(), "/c") == ["2"]).then_some(())
    })
    .await;
    assert!(
        fired(&mock.requests(), "/o").is_empty(),
        "fired while disabled"
    );

    // Enabled again: it replays what it missed instead of resetting, and the other rule does not
    // fire again for what it already read.
    db.exec("UPDATE lazy_wire_fire_rule SET enabled = 1 WHERE name = 'o'")
        .await;
    wait_for(Duration::from_secs(15), "the replayed keys", || async {
        let o = fired(&mock.requests(), "/o");
        (o.contains(&"2".to_string()) && o.contains(&"3".to_string())).then_some(())
    })
    .await;
    inst.quiet().await;
    let r = mock.requests();
    assert!(!r.iter().any(|r| r.method == "PURGE"), "a reset ran: {r:?}");
    assert!(
        !fired(&r, "/o").contains(&"1".to_string()),
        "order 1 was confirmed before the rule was disabled: {r:?}"
    );
    assert_eq!(fired(&r, "/c"), ["2"], "the other rule fired again");
    let (_, _, reset_state, _) = db.status("o").await.unwrap();
    assert!(
        !reset_state.starts_with("pending") && !reset_state.starts_with("running"),
        "{reset_state}"
    );
    inst.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn online_schema_change_keeps_continuity() {
    let root = need_db!();
    let db = Db::fresh(&root, "osc").await;
    shop(&db).await;
    let mock = Mock::start().await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    let steps = json!([{"once": true, "template": "PURGE /all HTTP/1.1\n\n"}]).to_string();
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, reset_steps, debounce_ms) VALUES ('o', 'hook', \
         'POST /o HTTP/1.1\n\n{{join keys \",\"}}', ?, 50)",
        (steps,),
    )
    .await;
    db.trigger("o", "orders", Some("{{new.id}}"), None).await;
    db.exec("INSERT INTO orders VALUES (1, 1, 'n', 1), (2, 1, 'n', 1)")
        .await;
    let inst = Instance::ready(config(&db, &[])).await;
    wait_for(Duration::from_secs(10), "the first-start reset", || async {
        mock.requests()
            .iter()
            .any(|r| r.method == "PURGE")
            .then_some(())
    })
    .await;
    inst.quiet().await;
    mock.clear();

    // As gh-ost does it: a copy created LIKE the table, altered, filled, kept current, swapped in.
    db.exec("CREATE TABLE _orders_gho LIKE orders").await;
    db.exec("ALTER TABLE _orders_gho ADD COLUMN note VARCHAR(20) NULL")
        .await;
    db.exec("INSERT INTO _orders_gho (id, customer_id, status, total) SELECT id, customer_id, status, total FROM orders").await;
    // What the server was STARTED with, never a `SET GLOBAL`: the two metadata settings make two
    // different promises of this cut-over, and the matrix runs both — `docker-compose.test.yml`
    // gives `--binlog-row-metadata=FULL` to `mysql80` and `mysql80-noorder` and leaves it at the
    // default everywhere else. A server without the variable answers like MINIMAL.
    let mut control = db.conn().await;
    let meta: Option<String> = control
        .query_first("SELECT @@GLOBAL.binlog_row_metadata")
        .await
        .ok()
        .flatten();
    control.disconnect().await.ok();
    let full = meta.as_deref() == Some("FULL");
    let how = if full {
        "at once"
    } else {
        "once the copy phase has been read"
    };
    eprintln!(
        "osc: binlog_row_metadata={} → cutting over {how}",
        meta.as_deref().unwrap_or("?")
    );
    db.exec("UPDATE orders SET total = 5 WHERE id = 1").await;
    db.exec("UPDATE _orders_gho SET total = 5 WHERE id = 1")
        .await;
    // The gate, and why it belongs to MINIMAL alone. The Notes of `docs/reference.md`: under the
    // default metadata "names come from `information_schema` and a column-count mismatch resets
    // the rules of that table", and `binlog_row_metadata=FULL` is the recommendation — with FULL a
    // row image names its own columns (`rows::layout_from_names`), so *when* the engine reads an
    // event cannot change what it says, and this cut-over has to keep continuity with the `RENAME`
    // landing wherever it lands. Under MINIMAL the names come from the `information_schema` read
    // taken when the event is PROCESSED (`rows::Catalog::layout`), and the layout of `orders` is
    // still cold at this update — the instance started after rows 1 and 2 were inserted and its
    // first-start reset is a plain SQL scan — so a `RENAME` that lands first puts the 4-column
    // event of the old table against the 5-column copy that is `orders` by then, and the engine's
    // answer to a layout that disagrees with the event is the honest one: drop the rows,
    // `LayoutMismatch`, lose the rule's continuity, run its reset steps. That is a reset and a lost
    // key — the opposite of what this test is about — paid for by the test running ahead of the
    // stream. Nor does waiting indulge the engine: gh-ost keeps a copy current for as long as the
    // live table is in service and swaps only what its tracker has applied, so a real run leaves it
    // no such choice; this test, writing eight statements in a row, can leave it one. The key of
    // the copy phase is the harness's own condition for "the engine has read it": a fire can only
    // follow a decoded row.
    if !full {
        wait_for(
            Duration::from_secs(10),
            "the change during the copy (the update of order 1 on the old table), before the swap",
            || async {
                fired(&mock.requests(), "/o")
                    .contains(&"1".to_string())
                    .then_some(())
            },
        )
        .await;
    }
    db.exec("RENAME TABLE orders TO _orders_del, _orders_gho TO orders")
        .await;
    db.exec("INSERT INTO orders (id, customer_id, status, total, note) VALUES (3, 1, 'n', 1, 'x')")
        .await;
    // The two keys are waited for on either line, each with its own allowance rather than a
    // deadline shared with the other: a slow first one used to leave the second almost nothing,
    // and the message said only that the pair did not arrive. On a MINIMAL server the first of
    // these has already been satisfied by the wait above.
    wait_for(
        Duration::from_secs(10),
        "the change during the copy (the update of order 1 on the old table)",
        || async {
            fired(&mock.requests(), "/o")
                .contains(&"1".to_string())
                .then_some(())
        },
    )
    .await;
    wait_for(
        Duration::from_secs(10),
        "the insert after the swap (order 3 in the table that was swapped in)",
        || async {
            fired(&mock.requests(), "/o")
                .contains(&"3".to_string())
                .then_some(())
        },
    )
    .await;
    inst.quiet().await;
    let r = mock.requests();
    assert!(!r.iter().any(|r| r.method == "PURGE"), "a reset ran: {r:?}");
    assert!(
        !fired(&r, "/o").contains(&"2".to_string()),
        "an unchanged row fired: {r:?}"
    );

    // A table swapped in that is not such a copy may hold other rows: the rule resets.
    mock.clear();
    db.exec("CREATE TABLE orders_rebuilt (id INT PRIMARY KEY, customer_id INT, status VARCHAR(20), total DECIMAL(10,2), note VARCHAR(20))").await;
    db.exec("RENAME TABLE orders TO orders_before, orders_rebuilt TO orders")
        .await;
    wait_for(
        Duration::from_secs(10),
        "the reset after a swap",
        || async {
            mock.requests()
                .iter()
                .any(|r| r.method == "PURGE")
                .then_some(())
        },
    )
    .await;
    inst.stop().await;
}

/// What the binlog really carries for `table` and what lazywf's layout makes of it: the table
/// map's column count and optional metadata names (only with `binlog_row_metadata=FULL`), the
/// number of values in each row image, and the named object the engine's own [`Catalog`] would
/// name them with. `writes` runs between reading the start position and connecting the reader, so
/// the events it produces are the ones read back — no timing involved. Every line is one
/// `println!` of the test output, so the servers of the matrix can be compared from the job log.
async fn wire_facts<F, Fut>(db: &Db, table: &str, events: usize, writes: F) -> Vec<String>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    use lazy_wire_fire::rows::Catalog;
    use lazyview::source::Item;

    let mut out = Vec::new();
    let mut control = db.conn().await;
    let info = lazyview::binlog::server_info(&mut control).await.unwrap();
    let meta: Option<String> = control
        .query_first("SELECT @@GLOBAL.binlog_row_metadata")
        .await
        .unwrap();
    let from = lazyview::binlog::current_position(&mut control)
        .await
        .unwrap();
    let listed: Vec<(String,)> = control
        .exec(
            "SELECT CAST(COLUMN_NAME AS CHAR) FROM information_schema.COLUMNS \
             WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION",
            (db.schema.clone(), table.to_string()),
        )
        .await
        .unwrap();
    control.disconnect().await.ok();
    let listed = listed
        .into_iter()
        .map(|(n,)| n)
        .collect::<Vec<_>>()
        .join(",");
    out.push(format!(
        "{:?} {} binlog_row_metadata={} information_schema=[{}]",
        info.flavor,
        info.version,
        meta.as_deref().unwrap_or("?"),
        listed,
    ));

    // The start position is the one read above, so the writes happen after it and their events
    // are streamed back from the file: no timing involved.
    let mut reader = lazyview::binlog::BinlogReader::connect(
        lazyview::binlog::replica_opts(&db.dsn).unwrap(),
        test_server_id(),
        info.flavor,
        &from,
        Duration::from_secs(1),
    )
    .await
    .unwrap();
    writes().await;
    let mut catalog = Catalog::default();
    let until = std::time::Instant::now() + deadline(Duration::from_secs(30));
    let mut seen = 0;
    while seen < events && std::time::Instant::now() < until {
        let item = match tokio::time::timeout(Duration::from_secs(10), reader.next()).await {
            Ok(Ok(Some(i))) => i,
            Ok(Ok(None)) => break,
            Ok(Err(e)) => panic!("reading the binlog of `{table}`: {e:#}"),
            Err(_) => break, // an idle stretch: the events we want were committed already
        };
        let (kind, table_id, event) = match item {
            Item::Rows {
                table_id,
                kind,
                event,
            } => (kind, table_id, event),
            _ => continue,
        };
        let Some(tme) = reader.table_map(table_id) else {
            continue;
        };
        if tme.database_name().as_ref() != db.schema || tme.table_name().as_ref() != table {
            continue; // another session's table on this shared server
        }
        seen += 1;
        let rows = reader.decoded_rows(table_id, &event).unwrap();
        let (before, after) = rows.rows[0].clone();
        let image = after.as_ref().or(before.as_ref());
        // The event's own answer of which column each value of the image is (lazyview #612): the
        // table ordinals its present-columns bitmap sets, which is what `ImageMap::of` pairs by. An
        // image that runs short lists them with the gap in it, so the canary line below says which
        // column this server left out of it.
        let ordinals = if after.is_some() {
            rows.after.as_ref()
        } else {
            rows.before.as_ref()
        }
        .map(|c| c.ordinals().to_vec())
        .unwrap_or_default();
        let names = lazy_wire_fire::rows::table_map_names(tme);
        let facts = lazy_wire_fire::rows::MapFacts::of(tme);
        let mut control = db.conn().await;
        let layout = catalog
            .layout(&mut control, &db.schema, table, Some(&facts))
            .await;
        control.disconnect().await.ok();
        out.push(format!(
            "{kind:?}: table map {} columns, metadata names [{}], row image {} value(s), \
             image ordinals [{}], layout {}",
            tme.columns_count(),
            names.unwrap_or_default().join(","),
            image.map(|r| r.len()).unwrap_or(0),
            ordinals
                .iter()
                .map(u16::to_string)
                .collect::<Vec<_>>()
                .join(","),
            match &layout {
                Ok(l) => format!("[{}]", l.names.join(",")),
                Err(e) => format!("ERROR {e:#}"),
            },
        ));
        if let Ok(l) = &layout {
            for (what, row) in [("before", &before), ("after", &after)] {
                if let Some(r) = row {
                    out.push(format!("{kind:?} {what}: {}", l.object(r)));
                }
            }
        }
    }
    reader.close().await.unwrap();
    out
}

/// A `VIRTUAL` generated column is stored nowhere, and some servers leave it out of the UPDATE and
/// DELETE row images while the table map and `information_schema` still list it (measured: MariaDB
/// 11.4.13, 11.8.9, 12.3.3 omit it and 11.4.14 onward writes it; lazyview's reader learning to
/// decode those images is lazyview #7). Which of the two worlds a run is in comes from the printed
/// wire facts, never from the version string, and the engine decides the same way — from the image's
/// own column names. So on BOTH servers:
///
/// * a rule that reads real columns marks the same keys with the row's own values, whether those
///   columns stand before the gap or behind it (a positional read could not reach the ones behind);
/// * a rule that reads the generated column itself marks what the image holds: on a server that
///   writes it, everything; on one that omits it, its INSERT rows (an INSERT image is complete) and
///   nothing for its UPDATE and DELETE rows, which are refused one row at a time with the reason on
///   `/status`;
/// * a short image whose gap is NOT the table's generated columns is refused too — its row path is
///   pinned by `an_unaccountable_short_image_refuses_its_row` and its server side by
///   `a_minimal_row_image_refuses_its_rows`.
///
/// Nothing here is refused at load time any more: the rules below are the same rules on every
/// server, and what differs is only what a row's image can answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn virtual_generated_column_between_real_columns() {
    let root = need_db!();
    let db = Db::fresh(&root, "vcol").await;
    db.exec(
        "CREATE TABLE items (id INT PRIMARY KEY, price INT, price_x2 INT AS (price * 2) VIRTUAL, \
         name VARCHAR(50), stock INT)",
    )
    .await;
    // The same shape with the VIRTUAL column last: everything a rule reads stands before it.
    db.exec(
        "CREATE TABLE kept (id INT PRIMARY KEY, name VARCHAR(50), stock INT, \
         note VARCHAR(60) AS (CONCAT(name, '/', stock)) VIRTUAL)",
    )
    .await;
    // And the same shape read through a Handlebars key, which takes the whole row at once and so
    // cannot be checked column by column.
    db.exec(
        "CREATE TABLE wide (id INT PRIMARY KEY, name VARCHAR(50), stock INT, \
         note VARCHAR(60) AS (CONCAT(name, '/', stock)) VIRTUAL)",
    )
    .await;
    tables(&db).await;

    /// The keys of every action the mock has seen, from the header the template renders.
    fn keys(m: &Mock) -> std::collections::BTreeSet<String> {
        m.requests()
            .iter()
            .filter_map(|r| r.header("x-keys"))
            .flat_map(|k| k.split('|').map(str::to_string))
            .collect()
    }
    async fn keys_until(
        m: &Mock,
        want: &[&str],
        what: &'static str,
    ) -> std::collections::BTreeSet<String> {
        let wanted: std::collections::BTreeSet<String> =
            want.iter().map(|k| k.to_string()).collect();
        wait_for(Duration::from_secs(15), what, || async {
            let got = keys(m);
            wanted.iter().all(|k| got.contains(k)).then_some(got)
        })
        .await
    }

    // The wire first: what the server writes and what the engine's catalog would name it with.
    // Row 1 belongs to the probe; the rules below work on rows 2 and 3.
    let facts = wire_facts(&db, "items", 3, || async {
        db.exec("INSERT INTO items (id, price, name, stock) VALUES (1, 5, 'thing', 3)")
            .await;
        db.exec("UPDATE items SET stock = 9 WHERE id = 1").await;
        db.exec("DELETE FROM items WHERE id = 1").await;
    })
    .await;
    for line in &facts {
        println!("vcol {line}");
    }
    let kept_facts = wire_facts(&db, "kept", 3, || async {
        db.exec("INSERT INTO kept (id, name, stock) VALUES (1, 'probe', 1)")
            .await;
        db.exec("UPDATE kept SET stock = 2 WHERE id = 1").await;
        db.exec("DELETE FROM kept WHERE id = 1").await;
    })
    .await;
    for line in &kept_facts {
        println!("vcol {line}");
    }

    let images: Vec<&String> = facts.iter().filter(|l| l.contains("value(s)")).collect();
    assert_eq!(
        images.len(),
        3,
        "the wire facts, one line per row event:\n{}",
        facts.join("\n")
    );
    // Whatever an image carries, the table map names all five columns and the layout the engine
    // reads is the table `information_schema` describes. That is the whole difficulty: nothing in the
    // layout or the table map says the image holds four values, so the count of the image ITSELF is
    // what [`crate::rows::ImageMap`] measures, and the image's own column names are what pairs its
    // values to columns.
    for line in &images {
        for want in [
            "table map 5 columns",
            "layout [id,price,price_x2,name,stock]",
        ] {
            assert!(
                line.contains(want),
                "no `{want}` in {line}\nthe wire facts:\n{}",
                facts.join("\n")
            );
        }
    }
    // An INSERT image carries the VIRTUAL column on every server; only UPDATE and DELETE run short.
    assert!(
        images
            .iter()
            .any(|l| l.starts_with("Insert") && l.contains("row image 5 value(s)")),
        "the insert image does not carry the VIRTUAL column:\n{}",
        facts.join("\n")
    );
    // Which of the two worlds this server is in, from its own wire rather than its version string:
    // the same question [`crate::rows::ImageMap::of`] asks of the event, asked here of the printed
    // facts so the expectations below can say which read the server owes.
    let short = images
        .iter()
        .any(|l| l.starts_with("Update") && !l.contains("row image 5 value(s)"));
    if short {
        // What a positional read of this image would have handed out, and the reason the pairing
        // exists: `l.object` is the read BY INDEX, so the column behind the gap wears its
        // neighbour's value and the last column has no value at all. Every key the engine builds
        // below comes from the PAIRED read, and none of this reaches it.
        for want in [r#""price_x2":"thing""#, r#""stock":null"#] {
            assert!(
                facts
                    .iter()
                    .any(|l| l.contains("Update after") && l.contains(want)),
                "the update's after-image does not show {want}\nthe wire facts:\n{}",
                facts.join("\n")
            );
        }
    } else {
        for line in &images {
            assert!(
                line.contains("row image 5 value(s)"),
                "this server writes the VIRTUAL column, so no image is short: {line}\n{}",
                facts.join("\n")
            );
        }
        // And the names the catalog gives the values are their own: the VIRTUAL column holds what the
        // server computed, the real columns around it hold what was written.
        for want in [
            r#""id":1"#,
            r#""price":5"#,
            r#""price_x2":10"#,
            r#""name":"thing""#,
            r#""stock":9"#,
        ] {
            assert!(
                facts
                    .iter()
                    .any(|l| l.contains("Update after") && l.contains(want)),
                "the update's after-image does not name {want}\nthe wire facts:\n{}",
                facts.join("\n")
            );
        }
    }
    // The table whose reads all stand before the VIRTUAL column: four columns named, and the image
    // holds the three the rule reads on every server.
    for line in kept_facts
        .iter()
        .filter(|l| l.contains("value(s)") && l.contains("table map"))
    {
        assert!(
            line.contains("table map 4 columns") && line.contains("layout [id,name,stock,note]"),
            "the kept table's facts: {line}\n{}",
            kept_facts.join("\n")
        );
    }

    let mock = Mock::start().await;
    mock.respond(|_| (200, "{}".into()));
    db.target("hook", "http", &mock.url(), None, "{}").await;
    db.exec(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES \
         ('items', 'hook', 'PURGE /keys HTTP/1.1\nHost: {{endpoint.host}}\nX-Keys: \
          {{#each keys}}{{this}}{{#unless @last}}|{{/unless}}{{/each}}\n', 200)",
    )
    .await;
    // A key from a column after the virtual one, and a `changed_columns` trigger on another
    // column after it.
    db.trigger("items", "items", Some("{{new.name}}"), None)
        .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_trigger (rule, source_table, `on`, changed_columns, `key`) \
         VALUES ('items', 'items', 'update', 'stock', 's_{{new.id}}')",
        (),
    )
    .await;
    // The rule that reads only columns before the VIRTUAL column of its table.
    db.exec(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES \
         ('kept', 'hook', 'PURGE /keys HTTP/1.1\nHost: {{endpoint.host}}\nX-Keys: \
          {{#each keys}}{{this}}{{#unless @last}}|{{/unless}}{{/each}}\n', 200)",
    )
    .await;
    db.trigger("kept", "kept", Some("k_{{new.name}}"), None)
        .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_trigger (rule, source_table, `on`, changed_columns, `key`) \
         VALUES ('kept', 'kept', 'update', 'stock', 'n_{{new.id}}')",
        (),
    )
    .await;
    // A Handlebars key: a template of its own per line, rendered from the whole row.
    db.exec(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES \
         ('tpl', 'hook', 'PURGE /keys HTTP/1.1\nHost: {{endpoint.host}}\nX-Keys: \
          {{#each keys}}{{this}}{{#unless @last}}|{{/unless}}{{/each}}\n', 200)",
    )
    .await;
    db.trigger(
        "tpl",
        "wide",
        Some("{{#if new.name}}t_{{new.id}}{{else}}t_0{{/if}}"),
        None,
    )
    .await;
    // The rule that reads the generated column ITSELF. It is not refused at load on any server
    // either: on one whose images hold the column it keys on the value the server computed, and on
    // one that leaves the column out it still keys its INSERTs (an INSERT image holds everything)
    // and gives up only the rows whose image cannot answer — which is what the end of this test
    // tells apart.
    db.exec(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES \
         ('gen', 'hook', 'PURGE /keys HTTP/1.1\nHost: {{endpoint.host}}\nX-Keys: \
          {{#each keys}}{{this}}{{#unless @last}}|{{/unless}}{{/each}}\n', 200)",
    )
    .await;
    db.trigger("gen", "items", Some("px_{{new.price_x2}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;

    // The status row, so a later failure's log already carries what the rule itself says.
    println!("vcol status at start: {:?}", db.status("items").await);

    // Rows 2 and 3 of both tables (the probes' row 1 is deleted).
    mock.clear();
    db.exec(
        "INSERT INTO items (id, price, name, stock) VALUES (2, 7, 'gadget', 4), (3, 1, 'bolt', 8)",
    )
    .await;
    db.exec("INSERT INTO kept (id, name, stock) VALUES (2, 'alpha', 5), (3, 'beta', 6)")
        .await;
    db.exec("INSERT INTO wide (id, name, stock) VALUES (2, 'gamma', 7), (3, 'delta', 9)")
        .await;

    // Every rule that reads a REAL column marks its keys on every server: the values it reads are in
    // the image wherever the run happens, and on a server that runs short they are the row's own
    // values — `name` and `stock` stand behind the VIRTUAL column, and a read by their index would
    // have handed the engine `price_x2`'s neighbour instead.
    let got = keys_until(
        &mock,
        &["k_alpha", "k_beta", "gadget", "bolt"],
        "the names of both tables' rows",
    )
    .await;
    assert!(
        !got.contains("5") && !got.contains("6") && !got.contains("4") && !got.contains("8"),
        "the stock values reached the keys: {got:?}"
    );
    // The generated column's own value, from an image that is complete on every server: the inserts
    // of rows 2 and 3 (prices 7 and 1) key under what the server computed. The set is kept: the mock
    // is cleared twice below, and the last part of the test asks again whether a short image refused
    // the whole rule rather than its unreadable rows — which is a question about THESE requests.
    let inserted = keys_until(
        &mock,
        &["px_14", "px_2"],
        "the generated value of both inserts",
    )
    .await;

    // `stock` changes: the `changed_columns` trigger marks its key — a comparison reads BOTH images
    // of the row, so on a server that runs short the row is only readable because the pairing knows
    // which value of each image is `stock`.
    inst.quiet().await;
    mock.clear();
    db.exec("UPDATE items SET stock = 12 WHERE id = 2").await;
    db.exec("UPDATE kept SET stock = 12 WHERE id = 2").await;
    db.exec("UPDATE wide SET stock = 12 WHERE id = 2").await;
    keys_until(&mock, &["n_2", "s_2"], "the stock change of both rows").await;

    // The Handlebars key names the two columns it reads (`name` and `id`), so a short image answers
    // it too: a template is judged by what its tags name, and only a template that takes the row
    // itself has to be refused (see `a_short_image_refuses_a_key_that_renders_the_whole_row`).
    keys_until(&mock, &["t_2"], "the Handlebars key of the changed row").await;

    // `stock` unchanged: that trigger marks nothing (the other one does, which is how we know the
    // update was read at all).
    inst.quiet().await;
    mock.clear();
    db.exec("UPDATE items SET price = 8 WHERE id = 3").await;
    db.exec("UPDATE kept SET name = 'beta2' WHERE id = 3").await;
    keys_until(&mock, &["bolt"], "the price change of row 3").await;
    assert!(
        !keys(&mock).iter().any(|k| k.starts_with("s_")),
        "stock did not change, yet the trigger fired: {:?}",
        keys(&mock)
    );

    // This is where the two servers part, and it is the only place they part: `price` moved, so
    // `price_x2` moved with it, and the rule that keys on the generated column can see that only
    // from an image that holds it. Where the image leaves the column out, the row is refused for
    // that trigger alone — no key, no `keys_sql` lookup, no delete — while every rule above keeps
    // marking, on the same rows, from the same event.
    if short {
        inst.quiet().await;
        assert!(
            !keys(&mock).iter().any(|k| k == "px_16"),
            "the value of a column the image does not carry reached the target: {:?}",
            keys(&mock)
        );
        let err = wait_for(
            Duration::from_secs(15),
            "the refusal of the row that reads the generated column",
            || async { db.status("gen").await.and_then(|s| s.3) },
        )
        .await;
        println!("vcol gen last_error: {err}");
        for want in [
            "came up short",
            "generated column `price_x2`",
            "reads `price_x2`",
        ] {
            assert!(err.contains(want), "the refusal says {err:?}, not `{want}`");
        }
        // The INSERTs of the same rule were read all the same: the refusal is about a row, not
        // about a trigger, and nothing about it is decided before the event arrives. Asked of the
        // requests the inserts made (the mock has been cleared since), so the answer is about the
        // rows and not about whether a request is still in the log.
        assert!(
            inserted.contains("px_14") && inserted.contains("px_2"),
            "a short image refused the whole rule, not its unreadable rows: {inserted:?}"
        );
    } else {
        keys_until(&mock, &["px_16"], "the moved generated value").await;
    }

    // The rules keep their continuity either way; and no rule that reads only real columns carries
    // a refusal on any server — that is the point of deciding it from the event.
    //
    // What the three assertions below speak of is a rule that has read everything this test wrote
    // and has nothing of its own in flight, so that is what is waited for: the engine's own
    // confirmed position passing this test's last write, behind a `tick` of a table of its own.
    // It used to be the `lag_ms` column turning positive, and that column is not that claim:
    // `Engine::rule_lag_ms` is the AGE OF THE RULE'S OWN PENDING MARKS, floored at 0 and `max`ed
    // with a stream lag that is 0 whenever the reader has caught up. A rule that has flushed and
    // caught up reports 0 and keeps reporting it while nothing writes, so the wait had no
    // condition to reach — the MariaDB 10.6 leg under load ran out its allowance there
    // (FLAKE-21) while the row beside it was already saying everything the assert reads.
    inst.quiet().await;
    let written = binlog_end(&db).await;
    db.tick().await;
    let status = wait_rule_past(&db, "items", &written).await;
    let (_, _, reset, err) = status;
    assert!(
        reset.starts_with("missing: first start"),
        "the rule lost continuity: {reset}"
    );
    assert!(err.is_none(), "the rule reports {err:?} (reset {reset:?})");
    // The rule that reads the columns before the VIRTUAL one never carries a refusal, on any
    // server. Polled to a written position first, so the assertion below is about an answer and not
    // about a status row the persist tick has not written yet.
    let kept = wait_rule_past(&db, "kept", &written).await;
    assert!(
        kept.3.is_none(),
        "the rule that reads before the VIRTUAL column reports {:?}",
        kept.3
    );
    // The Handlebars rule either: judged by the columns its tags name, it reads the same values on
    // both servers and says nothing about either.
    let tpl = wait_rule_past(&db, "tpl", &written).await;
    assert!(tpl.3.is_none(), "the Handlebars rule reports {:?}", tpl.3);
    inst.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn batches_split_and_go_to_every_endpoint() {
    let root = need_db!();
    let db = Db::fresh(&root, "split").await;
    shop(&db).await;
    let (m1, m2) = (Mock::start().await, Mock::start().await);
    db.target(
        "purge",
        "http",
        &format!("{}, {}", m1.url(), m2.url()),
        None,
        "{}",
    )
    .await;
    db.exec(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, batch_max_bytes, debounce_ms) VALUES ('p', 'purge', \
         'PURGE / HTTP/1.1\nHost: {{endpoint.host}}\nX-Tags: {{#each keys}}{{this}}{{#unless @last}}|{{/unless}}{{/each}}\n', 160, 100)",
    )
    .await;
    db.trigger("p", "orders", Some("a_{{new.id}}\nb_{{new.id}}"), None)
        .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_trigger (rule, source_table, `on`, changed_columns, `key`) VALUES ('p', 'customers', 'update', 'name', 'c_{{new.id}}')",
        (),
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;
    db.exec("INSERT INTO customers VALUES (1, 'x')").await; // not an update: no key
    let values: Vec<String> = (1..=30).map(|i| format!("({i}, 1, 'n', 1)")).collect();
    db.exec(&format!("INSERT INTO orders VALUES {}", values.join(",")))
        .await;
    let tags = |m: &Mock| -> std::collections::BTreeSet<String> {
        m.requests()
            .iter()
            .filter_map(|r| r.header("x-tags").map(str::to_string))
            .flat_map(|t| t.split('|').map(str::to_string).collect::<Vec<_>>())
            .collect()
    };
    wait_for(
        Duration::from_secs(10),
        "60 tags on both endpoints",
        || async { (tags(&m1).len() == 60 && tags(&m2).len() == 60).then_some(()) },
    )
    .await;
    assert!(m1.requests().len() > 1, "split into several actions");
    for r in m1.requests() {
        let size = format!(
            "PURGE / HTTP/1.1\nHost: {}\nX-Tags: {}\n",
            r.header("host").unwrap(),
            r.header("x-tags").unwrap()
        )
        .len();
        assert!(size <= 160, "{size} bytes");
    }
    assert!(!tags(&m1).contains("c_1"));
    db.exec("UPDATE customers SET name = 'x' WHERE id = 1")
        .await; // no change of `name`: no key
    db.exec("UPDATE customers SET name = 'y' WHERE id = 1")
        .await;
    wait_for(Duration::from_secs(10), "the customer tag", || async {
        tags(&m1).contains("c_1").then_some(())
    })
    .await;
    inst.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bounded_delay_while_keys_keep_changing() {
    let root = need_db!();
    let db = Db::fresh(&root, "delay").await;
    shop(&db).await;
    let mock = Mock::start().await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    db.trigger("o", "orders", Some("{{new.id}}"), None).await;
    let inst = Instance::ready(config(&db, &[])).await;
    // What keeps the batch waiting instead of firing at the first quiet moment: the key changes
    // faster than the debounce window expires, so the window keeps restarting and the batch goes
    // out at the cap. The three numbers have to keep that relation at any load, so they are
    // derived from one measured quantity.
    //
    // The cadence of a DB call of this harness, measured with the engine already up and polling,
    // which is the load the loop below will run under: four writes to a table no batch is
    // watching, and the widest of those gaps. The debounce is four measured cadences (never under
    // the 1 s the test always used), the interval between key changes half the debounce, the cap a
    // debounce and a half. On an idle host, where a write costs a couple of hundred milliseconds,
    // that is the 1 s debounce and the 1.5 s cap the test always had and a change every 500 ms; on
    // a host where one write costs a second, all three stretch together instead of walking into
    // each other. The bound the test measures against is `max_delay_ms` plus the widest interval
    // the loop itself saw between two of its key changes plus one scaled second, for the reason
    // spelled out where the bound is built.
    let mut cadence = Duration::ZERO;
    for i in 0..4u32 {
        let since = std::time::Instant::now();
        db.exec(&format!(
            "INSERT INTO customers (id, name) VALUES ({}, 'c')",
            100 + i
        ))
        .await;
        cadence = cadence.max(since.elapsed());
    }
    let debounce_ms = (4 * cadence.as_millis() as u64).max(1000);
    let every_ms = (debounce_ms / 2).max(1);
    let max_delay_ms = debounce_ms + debounce_ms / 2;
    db.exec(&format!(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms, max_delay_ms) \
         VALUES ('o', 'hook', 'POST /k HTTP/1.1\n\n{{{{join keys}}}}', {debounce_ms}, {max_delay_ms})"
    ))
    .await;
    // The delay is measured between two clock points of this test: the instant before the write
    // that queues the first key, and the instant the mock received the fire. Not the instant the
    // loop below happened to look at the mock: that one is a poll late at best, and a whole
    // round trip of the UPDATE late when the host is busy.
    let t0 = std::time::Instant::now();
    db.exec("INSERT INTO orders VALUES (1, 1, 'n', 0)").await;
    // What the fire may take: the cap the rule promises, plus the host's share of this very
    // measurement. The engine counts `max_delay` from the instant IT marked the first key
    // (`Buffer::due` is `min(last + debounce, first + max_delay)` with both stamps taken while
    // marking), and that instant is this test's write plus the commit, the binlog, and the
    // engine being scheduled at all — none of which this test can promise to be quick. The loop
    // measures exactly that path: `gap` is the widest interval it saw between two of its own key
    // changes, so one of those is a write of this harness and the host around it, under this
    // run's load rather than an assumed one. The bound grows with it, for the same reason the
    // debounce, the interval and the cap above do. It cannot stretch into what the test is for:
    // a batch that ignores its cap keeps waiting for a quiet moment, the loop stops changing the
    // key at the bound, and the fire that never comes is the failure. Measured on MySQL 8.4 over
    // 15 runs, the fire landed 0.04-0.48 s after `max_delay` while the same runs' `gap` was
    // 0.55-1.56 s: the lag follows the host, and one fixed second was the only term that did not.
    let allowed = |seen: Duration| {
        Duration::from_millis(max_delay_ms) + seen + deadline(Duration::from_secs(1))
    };
    let mut first;
    let mut gap = Duration::ZERO;
    let mut gap_at_fire: Option<Duration> = None;
    let mut prev = t0;
    // The instants at which this test changed the key: the insert that queued it, then every
    // update below. The premise check further down names the one the batch was built on.
    let mut changes: Vec<std::time::Instant> = vec![std::time::Instant::now()];
    let mut i = 0;
    loop {
        db.exec(&format!("UPDATE orders SET total = {i} WHERE id = 1"))
            .await;
        let now = std::time::Instant::now();
        gap = gap.max(now.duration_since(prev));
        prev = now;
        changes.push(now);
        i += 1;
        first = mock.arrived("/k");
        if first.is_some() && gap_at_fire.is_none() {
            // The allowance is the traffic the batch lived through, not the intervals the loop
            // went on measuring after the answer had already arrived.
            gap_at_fire = Some(gap);
        }
        // The key keeps changing until the fire has been seen (and five times at least, so the
        // window is a moving one): when it arrives, the key was still moving, which is what the
        // test is named for. Past the bound it stops, and the `no fire` expect below is the
        // failure of a rule that never released the batch.
        if i >= 5 && (first.is_some() || t0.elapsed() > allowed(gap)) {
            break;
        }
        sleep_ms(every_ms).await;
    }
    let at = first.expect("no fire while the key kept changing");
    let gap_used = gap_at_fire.unwrap_or(gap);
    let bound = allowed(gap_used);
    let delay = at
        .checked_duration_since(t0)
        .expect("the fire arrived before the write that queued it");
    // The change of the key that the batch was built on: the last one this test made at or before
    // the instant the mock received the fire.
    let containing = changes
        .iter()
        .rfind(|when| **when <= at)
        .copied()
        .expect("the fire arrived before any change this test made");
    let since_change = at.duration_since(containing);
    eprintln!(
        "first fire {delay:?} after the write (bound {bound:?} = max_delay {max_delay_ms} ms + \
         the {gap_used:?} this run waits between key changes + the host's own slack), key changed \
         at most every {gap:?}, debounce {debounce_ms} ms, the batch's own change was \
         {since_change:?} old"
    );
    assert!(
        delay <= bound,
        "first fire after {delay:?}, the bound is {bound:?} (max_delay {max_delay_ms} ms + the \
         {gap_used:?} between this run's own key changes + the host's own slack)"
    );
    // The premise of the name, checked rather than assumed: the fire is tied to a change this test
    // made, and that change was still inside the debounce window when the fire arrived. If it were
    // older than the window, the batch would have sat idle and this run would be measuring some
    // other rule's timing, not a key that kept changing. The allowance is one change interval:
    // these are the client's own instants, and the engine sees a change only when it polls it, so
    // its view of the window trails this record by up to the interval between changes (`gap`, the
    // widest the loop actually saw). That interval is derived from the same measured cadence as the
    // debounce for the same reason: on a host where a write costs a second, a fixed interval would
    // let the window expire mid-change and the test would be measuring something else again.
    assert!(
        since_change < Duration::from_millis(debounce_ms) + gap,
        "the change the batch was built on was {since_change:?} old when the fire arrived, longer \
         than the debounce of {debounce_ms} ms plus the widest gap between changes ({gap:?}): the \
         key had stopped moving, so this run measures a batch that sat idle rather than one whose \
         key kept changing (cadence was {cadence:?})"
    );
    inst.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_copy_stands_by_and_takes_over() {
    let root = need_db!();
    let db = Db::fresh(&root, "standby").await;
    shop(&db).await;
    let mock = Mock::start().await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    db.exec("INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES ('o', 'hook', 'POST /k HTTP/1.1\n\n{{join keys \",\"}}', 50)").await;
    db.trigger("o", "orders", Some("{{new.id}}"), None).await;
    let a = Instance::ready(config(&db, &[])).await;
    let b = Instance::start(config(&db, &[]));
    sleep_ms(1500).await;
    assert!(!b.health.is_ready(), "two active copies");
    db.exec("INSERT INTO orders VALUES (1, 1, 'n', 1)").await;
    wait_for(Duration::from_secs(10), "the active copy", || async {
        mock.requests().iter().any(|r| r.body == "1").then_some(())
    })
    .await;
    a.stop().await;
    wait_for(
        Duration::from_secs(15),
        "the standby to take over",
        || async { b.health.is_ready().then_some(()) },
    )
    .await;
    db.exec("INSERT INTO orders VALUES (2, 1, 'n', 1)").await;
    wait_for(Duration::from_secs(10), "the new active copy", || async {
        mock.requests()
            .iter()
            .any(|r| r.body.split(',').any(|k| k == "2"))
            .then_some(())
    })
    .await;
    b.stop().await;
}

/// `cargo test --test e2e throughput -- --ignored --nocapture`
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn throughput() {
    let root = need_db!();
    let db = Db::fresh(&root, "bulk").await;
    shop(&db).await;
    let mock = Mock::start().await;
    mock.respond(|_| (200, r#"{"errors":false}"#.into()));
    order_rule(&db, &mock).await;
    db.exec("UPDATE lazy_wire_fire_rule SET batch_max_keys = 1000 WHERE name = 'orders'")
        .await;
    let inst = Instance::ready(config(&db, &[])).await;
    let n = 50_000;
    db.exec("INSERT INTO customers VALUES (1, 'Ann')").await;
    let t0 = std::time::Instant::now();
    db.exec(&format!(
        "INSERT INTO orders WITH RECURSIVE s(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM s WHERE i < 999) \
         SELECT a.i * 1000 + b.i + 1, 1, 'new', b.i FROM s a, s b WHERE a.i < {}",
        n / 1000
    ))
    .await;
    let written = t0.elapsed();
    wait_for(Duration::from_secs(120), "every order", || async {
        (last_docs(&mock.requests()).len() >= n).then_some(())
    })
    .await;
    let total = t0.elapsed();
    eprintln!(
        "{n} rows in one transaction: written in {written:?}, all fired after {total:?} ({} requests)",
        mock.requests().len()
    );
    inst.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn targets_add_their_authentication() {
    let root = need_db!();
    let db = Db::fresh(&root, "auth").await;
    shop(&db).await;
    let mock = Mock::start().await;
    std::env::set_var("LWF_TEST_TOKEN", "t0ken");
    std::env::set_var("LWF_TEST_HEADER_KEY", "k3y");
    let dir = std::env::current_dir().unwrap().join("tmp/out/secrets");
    std::fs::create_dir_all(&dir).unwrap();
    let secret = dir.join("basic-pw");
    std::fs::write(&secret, "s3cret\n").unwrap();
    // `file:` references must lie in a secret directory.
    std::env::set_var("LAZYWF_SECRET_DIRS", dir.display().to_string());
    let file_ref = format!("file://{}", secret.display());
    let url = format!("{}/base", mock.url());
    db.target(
        "basic",
        "http.basic",
        &url,
        None,
        &json!({"username": "u", "password": file_ref}).to_string(),
    )
    .await;
    db.target(
        "bearer",
        "http.bearer",
        &url,
        None,
        r#"{"token": "env://LWF_TEST_TOKEN"}"#,
    )
    .await;
    db.target(
        "header",
        "http.header",
        &url,
        None,
        // The secret fields of the http kinds are references only.
        r#"{"header": "X-Api-Key", "value": "env://LWF_TEST_HEADER_KEY", "note": "visible"}"#,
    )
    .await;
    for t in ["basic", "bearer", "header"] {
        db.exec_params(
            "INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES (?, ?, \
             'POST /{{rule}} HTTP/1.1\n\n{{json target.vars}}', 50)",
            (t, t),
        )
        .await;
        db.trigger(t, "orders", Some("{{new.id}}"), None).await;
    }
    let inst = Instance::ready(config(&db, &[])).await;
    db.exec("INSERT INTO orders VALUES (1, 1, 'n', 1)").await;
    let reqs = wait_for(Duration::from_secs(10), "three requests", || async {
        let r = mock.requests();
        (r.len() >= 3).then_some(r)
    })
    .await;
    let get = |p: &str| {
        reqs.iter()
            .find(|r| r.path == p)
            .unwrap_or_else(|| panic!("no {p}: {reqs:?}"))
    };
    // base64("u:s3cret")
    assert_eq!(
        get("/base/basic").header("authorization"),
        Some("Basic dTpzM2NyZXQ=")
    );
    assert_eq!(
        get("/base/bearer").header("authorization"),
        Some("Bearer t0ken")
    );
    assert_eq!(get("/base/header").header("x-api-key"), Some("k3y"));
    // Credentials never reach templates.
    assert_eq!(get("/base/basic").body, r#"{"username":"u"}"#);
    assert_eq!(get("/base/bearer").body, "{}");
    assert_eq!(
        get("/base/header").body,
        r#"{"header":"X-Api-Key","note":"visible"}"#
    );
    inst.stop().await;
}

/// Signing of the http kinds: the Standard Webhooks scheme and the GitHub-style header. The
/// Mock is the receiver: it verifies the signature of each request and refuses the wrong
/// secret with a 401, so the mis-signed rule is held back as any other refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn webhooks_signed_and_verified_by_the_receiver() {
    let root = need_db!();
    let db = Db::fresh(&root, "sign").await;
    shop(&db).await;
    // The spec's published test secret (its reference libraries pin the same one in their
    // tests): the Mock verifies against its key. The wrong one decodes to another key.
    use base64::Engine as _;
    const STD_SECRET: &str = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw";
    const WRONG_SECRET: &str = "whsec_9m8ZK5oW1xQeVbTcDrYfGhJkLnMoPqRsUvWxYz012345";
    let key = base64::engine::general_purpose::STANDARD
        .decode("MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw")
        .unwrap();
    const HMAC_KEY: &str = "0123456789012345678901234567890123456789012345678901234567890123";
    std::env::set_var("LWF_E2E_SIGN_STD", STD_SECRET);
    std::env::set_var("LWF_E2E_SIGN_HMAC", HMAC_KEY);
    std::env::set_var("LWF_E2E_SIGN_WRONG", WRONG_SECRET);
    let mock = Mock::start().await;
    mock.respond(move |req| {
        let key = base64::engine::general_purpose::STANDARD
            .decode("MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw")
            .unwrap();
        let ok = match req.path.as_str() {
            "/std" | "/wrong" => req.standard_ok(&key),
            "/hmac" => req.hmac_ok(HMAC_KEY.as_bytes(), "x-signature-256", "sha256="),
            _ => false,
        };
        if ok {
            (200, "{}".into())
        } else {
            (401, "invalid signature".into())
        }
    });
    db.target(
        "sign-std",
        "http",
        &mock.url(),
        None,
        r#"{"sign": "standard", "sign_secret_ref": "env://LWF_E2E_SIGN_STD"}"#,
    )
    .await;
    db.target(
        "sign-hmac",
        "http",
        &mock.url(),
        None,
        r#"{"sign": "hmac", "sign_secret_ref": "env://LWF_E2E_SIGN_HMAC"}"#,
    )
    .await;
    db.target(
        "sign-wrong",
        "http",
        &mock.url(),
        None,
        r#"{"sign": "standard", "sign_secret_ref": "env://LWF_E2E_SIGN_WRONG"}"#,
    )
    .await;
    for (rule, target, path) in [
        ("sign-std", "sign-std", "/std"),
        ("sign-hmac", "sign-hmac", "/hmac"),
        ("sign-wrong", "sign-wrong", "/wrong"),
    ] {
        db.exec_params(
            "INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES (?, ?, ?, 50)",
            (rule, target, &format!("POST {path} HTTP/1.1\n\n{{{{join keys \",\"}}}}")),
        )
        .await;
        db.trigger(rule, "orders", Some("{{new.id}}"), None).await;
    }
    let inst = Instance::ready(config(&db, &[])).await;
    db.exec("INSERT INTO orders VALUES (1, 1, 'new', 1)").await;
    let after = binlog_end(&db).await;
    db.tick().await;
    wait_for(Duration::from_secs(10), "the signed requests", || async {
        let r = mock.requests();
        (r.iter()
            .any(|r| r.path == "/std" && r.header("webhook-signature").is_some())
            && r.iter()
                .any(|r| r.path == "/hmac" && r.header("x-signature-256").is_some()))
        .then_some(())
    })
    .await;
    // The Mock accepted them: it answers 200 only when the signature verifies.
    let reqs = mock.requests();
    let std = reqs.iter().find(|r| r.path == "/std").unwrap();
    assert_eq!(
        std.header("webhook-signature"),
        std.standard_signature(&key).as_deref()
    );
    assert!(std
        .header("webhook-timestamp")
        .unwrap()
        .parse::<u64>()
        .is_ok());
    // The second insert: the ids stay unique per request.
    db.exec("INSERT INTO orders VALUES (2, 1, 'new', 2)").await;
    wait_for(
        Duration::from_secs(10),
        "the second standard request",
        || async {
            let got = mock
                .requests()
                .iter()
                .filter(|r| r.path == "/std")
                .map(|r| r.header("webhook-id").unwrap().to_string())
                .collect::<Vec<_>>();
            (got.len() >= 2 && got[0] != got[1]).then_some(())
        },
    )
    .await;
    wait_for(
        Duration::from_secs(10),
        "the two signed rules past the inserts",
        || async {
            // A status row appears only once the rule has something to record: a missing row
            // waits for the next poll, as for the other rules' positions.
            let (b1, p1, _, e1) = db.status("sign-std").await?;
            let (b2, p2, _, e2) = db.status("sign-hmac").await?;
            (((b1, p1) > after && e1.is_none()) && ((b2, p2) > after && e2.is_none())).then_some(())
        },
    )
    .await;
    // The wrong secret: the Mock refused it, and lazywf's rule sees the refusal.
    wait_for(
        Duration::from_secs(10),
        "the mis-signed request",
        || async {
            mock.requests()
                .iter()
                .any(|r| r.path == "/wrong")
                .then_some(())
        },
    )
    .await;
    sleep_ms(1000).await;
    let (bf, bp, _, err) = db.status("sign-wrong").await.unwrap();
    assert!(
        (bf, bp) < after,
        "the mis-signed rule moved past its failing action"
    );
    assert!(err.as_deref().is_some_and(|e| e.contains("401")), "{err:?}");
    inst.stop().await;
}

/// One search engine of the OpenSearch / Elasticsearch family.
struct Search {
    name: &'static str,
    url: String,
    /// The target's `tls` column.
    tls: Option<String>,
    kind: &'static str,
    vars: Value,
    /// `Authorization` for the test's own calls.
    auth: Option<String>,
    /// How strays are paged: `search_after` sorted by `_id`, or a scroll (Elasticsearch 8
    /// refuses to sort on `_id` by default).
    scroll: bool,
}

async fn search_count(
    client: &lazy_wire_fire::http::Client,
    req: impl Fn(&str, &str, &str) -> lazy_wire_fire::http::RawRequest,
    index: &str,
    q: &str,
) -> Option<u64> {
    let t = Duration::from_secs(10);
    client
        .send(&req("POST", &format!("/{index}/_refresh"), ""), t)
        .await
        .ok()?;
    let r = client
        .send(&req("POST", &format!("/{index}/_search?size=0"), q), t)
        .await
        .ok()?;
    let v: Value = serde_json::from_slice(&r.body).ok()?;
    v["hits"]["total"]["value"].as_u64()
}

/// The re-sync in place against a real engine: upserts and deletes through `_bulk`, strays
/// paged through the index.
async fn search_resync(root: &str, e: Search) {
    use lazy_wire_fire::http::{BaseUrl, Client, RawRequest};
    use lazy_wire_fire::tls::TlsSpec;
    let base = BaseUrl::parse(&e.url).unwrap();
    // The test's own calls skip certificate checks; the target is verified as configured.
    let tls = TlsSpec::parse(Some(if base.secure { "required" } else { "disabled" })).unwrap();
    let client = Client::new(base.clone(), &tls).unwrap();
    let host = base.host_header();
    let auth = e.auth.clone();
    let call = move |method: &str, path: &str, body: &str| {
        let mut r = RawRequest::parse(&format!(
            "{method} {path} HTTP/1.1\nContent-Type: application/json\n\n{body}"
        ))
        .unwrap()
        .unwrap();
        r.set_header("Host", host.clone());
        if let Some(a) = &auth {
            r.set_header("Authorization", a.clone());
        }
        r
    };
    // A passing health check does not mean the cluster takes index calls yet (CI run
    // 41748509714): wait for yellow first, bounded by the engine's own 60 s.
    let health = client
        .send(
            &call(
                "GET",
                "/_cluster/health?wait_for_status=yellow&timeout=60s",
                "",
            ),
            Duration::from_secs(70),
        )
        .await
        .unwrap();
    assert_eq!(health.status, 200, "{}: {}", e.name, health.body_snippet());
    let index = format!("lwf_items_{}_{}", e.name, common::run_suffix());
    let t = Duration::from_secs(10);
    // The index admin calls and the setup documents get more than the per-call 10 s.
    let admin = Duration::from_secs(60);
    client
        .send(&call("DELETE", &format!("/{index}"), ""), admin)
        .await
        .unwrap();
    // number_of_replicas 0: the single-node cluster can never host the replica, so it would sit
    // unassigned for the whole test (the cluster's yellow status is already waited for above).
    let r = client
        .send(
            &call(
                "PUT",
                &format!("/{index}"),
                r#"{"settings":{"number_of_replicas":0},"mappings":{"properties":{"title":{"type":"keyword"}}}}"#,
            ),
            admin,
        )
        .await
        .unwrap();
    assert_eq!(r.status, 200, "{}: {}", e.name, r.body_snippet());
    // Strays and a stale document, as an index left behind would have them.
    for (id, title) in [("5000", "stray"), ("5001", "stray"), ("1", "stale")] {
        client
            .send(
                &call(
                    "PUT",
                    &format!("/{index}/_doc/{id}?refresh=true"),
                    &format!(r#"{{"title":"{title}"}}"#),
                ),
                admin,
            )
            .await
            .unwrap();
    }

    let db = Db::fresh(root, &format!("search_{}", e.name)).await;
    db.exec("CREATE TABLE items (id INT PRIMARY KEY, title VARCHAR(50))")
        .await;
    // ids 1..999 and 1001..1999: two listing pages of 1000.
    db.exec(
        "INSERT INTO items WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 999) \
         SELECT a.i * 1000 + b.i, CONCAT('item ', a.i * 1000 + b.i) FROM s a JOIN s b WHERE a.i < 2 AND b.i <= 999 \
         UNION ALL SELECT b.i, CONCAT('item ', b.i) FROM s b",
    )
    .await;
    let n: Vec<u64> = db.query("SELECT COUNT(*) FROM items").await;
    tables(&db).await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_target (name, kind, endpoints, tls, expect, vars) VALUES ('os', ?, ?, ?, 'JSON_CONTAINS(body, ''false'', ''$.errors'')', ?)",
        (e.kind, &e.url, e.tls.clone(), e.vars.to_string()),
    )
    .await;
    let list = if e.scroll {
        "{{#if reset.next}}POST /_search/scroll HTTP/1.1\nContent-Type: application/json\n\n{\"scroll\":\"1m\",\"scroll_id\":{{json reset.next}}}{{else}}POST /{{vars.index}}/_search?scroll=1m HTTP/1.1\nContent-Type: application/json\n\n{\"size\":1000,\"_source\":false,\"sort\":[\"_doc\"]}{{/if}}"
    } else {
        "POST /{{vars.index}}/_search HTTP/1.1\nContent-Type: application/json\n\n{\"size\":1000,\"_source\":false,\"sort\":[{\"_id\":\"asc\"}]{{#if reset.next}},\"search_after\":{{json reset.next}}{{/if}}}"
    };
    let next = if e.scroll {
        "JSON_EXTRACT(body, '$._scroll_id')"
    } else {
        "JSON_EXTRACT(body, '$.hits.hits[last].sort')"
    };
    let steps = json!([
        {"for_each": "snapshot"},
        {"for_each": "stray", "list_template": list, "keys": "JSON_EXTRACT(body, '$.hits.hits[*]._id')", "next": next}
    ]);
    let template = "POST /{{vars.index}}/_bulk HTTP/1.1\nContent-Type: application/x-ndjson\n\n{{#each docs}}{{#if (eq op \"delete\")}}{\"delete\":{\"_id\":{{json key}}}}\n{{else}}{\"update\":{\"_id\":{{json key}}}}\n{\"doc\":{{json doc}},\"doc_as_upsert\":true}\n{{/if}}{{/each}}";
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, selects, snapshot_keys_sql, template, reset_steps, vars, debounce_ms) \
         VALUES ('items', 'os', 'SELECT id AS _key, title, NULL AS _op FROM items WHERE id IN (:keys)', 'SELECT id AS _key FROM items', ?, ?, ?, 100)",
        (template, steps.to_string(), json!({"index": index}).to_string()),
    )
    .await;
    db.trigger("items", "items", Some("{{new.id}}"), None).await;
    let inst = Instance::ready(config(&db, &[])).await;
    wait_for(Duration::from_secs(60), "the re-synced index", || async {
        let total = search_count(&client, &call, &index, r#"{"track_total_hits":true}"#).await?;
        let strays = search_count(
            &client,
            &call,
            &index,
            r#"{"query":{"term":{"title":"stray"}}}"#,
        )
        .await?;
        let stale = search_count(
            &client,
            &call,
            &index,
            r#"{"query":{"term":{"title":"stale"}}}"#,
        )
        .await?;
        (total == n[0] && strays == 0 && stale == 0).then_some(())
    })
    .await;
    wait_for(Duration::from_secs(10), "reset done", || async {
        db.status("items")
            .await
            .filter(|s| s.2.starts_with("done"))
            .map(|_| ())
    })
    .await;

    db.exec("UPDATE items SET title = 'renamed' WHERE id = 5")
        .await;
    db.exec("DELETE FROM items WHERE id = 6").await;
    wait_for(Duration::from_secs(10), "incremental changes", || async {
        let renamed = search_count(
            &client,
            &call,
            &index,
            r#"{"query":{"term":{"title":"renamed"}}}"#,
        )
        .await?;
        let total = search_count(&client, &call, &index, r#"{"track_total_hits":true}"#).await?;
        (renamed == 1 && total == n[0] - 1).then_some(())
    })
    .await;
    inst.stop().await;
    client
        .send(&call("DELETE", &format!("/{index}"), ""), t)
        .await
        .ok();
}

/// `LAZYWF_TEST_OPENSEARCH=http://127.0.0.1:34200` (compose profile `search`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn search_opensearch() {
    let root = need_db!();
    let Ok(url) = std::env::var("LAZYWF_TEST_OPENSEARCH") else {
        return eprintln!("LAZYWF_TEST_OPENSEARCH not set: skipping");
    };
    search_resync(
        &root,
        Search {
            name: "os",
            url,
            tls: None,
            kind: "http",
            vars: json!({}),
            auth: None,
            scroll: false,
        },
    )
    .await;
}

/// `LAZYWF_TEST_ES7=http://127.0.0.1:34207`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn search_elasticsearch7() {
    let root = need_db!();
    let Ok(url) = std::env::var("LAZYWF_TEST_ES7") else {
        return eprintln!("LAZYWF_TEST_ES7 not set: skipping");
    };
    search_resync(
        &root,
        Search {
            name: "es7",
            url,
            tls: None,
            kind: "http",
            vars: json!({}),
            auth: None,
            scroll: false,
        },
    )
    .await;
}

/// `LAZYWF_TEST_ES8=https://127.0.0.1:34202`, `LAZYWF_TEST_ES8_CA=<http_ca.crt>`: security on,
/// basic auth from an `env:` reference, the cluster's private CA (`verify-ca`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn search_elasticsearch8() {
    let root = need_db!();
    let (Ok(url), Ok(ca)) = (
        std::env::var("LAZYWF_TEST_ES8"),
        std::env::var("LAZYWF_TEST_ES8_CA"),
    ) else {
        return eprintln!("LAZYWF_TEST_ES8 / LAZYWF_TEST_ES8_CA not set: skipping");
    };
    std::env::set_var("LWF_TEST_ES_PW", "elasticpw");
    search_resync(
        &root,
        Search {
            name: "es8",
            url,
            tls: Some(json!({"mode": "verify-ca", "ca": ca}).to_string()),
            kind: "http.basic",
            vars: json!({"username": "elastic", "password": "env://LWF_TEST_ES_PW"}),
            auth: Some("Basic ZWxhc3RpYzplbGFzdGljcHc=".into()),
            scroll: true,
        },
    )
    .await;
}

/// Row values written by an attacker: quotes and newlines in string keys, CR-LF in values that
/// land in a header, a document the target refuses. Nothing breaks out, the refused key is
/// isolated and dropped after STRIKES refusals, the rest goes through.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hostile_values_stay_contained() {
    let root = need_db!();
    let db = Db::fresh(&root, "hostile").await;
    db.exec("CREATE TABLE notes (id VARCHAR(64) PRIMARY KEY, title VARCHAR(200))")
        .await;
    tables(&db).await;
    let mock = Mock::start().await;
    mock.respond(|r| {
        if r.body.contains("poison") {
            (400, r#"{"error":"bad document"}"#.into())
        } else {
            (200, "{}".into())
        }
    });
    db.target("hook", "http", &mock.url(), None, "{}").await;
    let template = "POST /notes/_bulk HTTP/1.1\nX-Titles: {{#each docs}}{{doc.title}};{{/each}}\nContent-Type: application/x-ndjson\n\n{{#each docs}}{\"update\":{\"_id\":{{json key}}}}\n{\"doc\":{{json doc}}}\n{{/each}}";
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, selects, template, debounce_ms) \
         VALUES ('n', 'hook', 'SELECT id AS _key, title FROM notes WHERE id IN (:keys)', ?, 100)",
        (template,),
    )
    .await;
    db.trigger("n", "notes", Some("{{new.id}}"), None).await;
    let inst = Instance::ready(config(&db, &[])).await;
    db.exec_params(
        "INSERT INTO notes VALUES (?, 'quote'), (?, 'newline in the key'), ('ok1', ?), ('poison', 'refused'), ('ok2', 'fine')",
        ("a\"b\"}},{\"delete\":{\"_id\":\"ok2\"}}", "line\nbreak", "x\r\nX-Evil: 1"),
    )
    .await;
    let start = binlog_end(&db).await;
    let ids = wait_for(Duration::from_secs(15), "the harmless keys", || async {
        let mut ids = std::collections::BTreeSet::new();
        for r in mock
            .requests()
            .iter()
            .filter(|r| !r.body.contains("poison"))
        {
            for line in r.ndjson() {
                if let Some(id) = line["update"]["_id"].as_str() {
                    ids.insert(id.to_string());
                }
                assert!(
                    line.get("delete").is_none(),
                    "a key broke out of its JSON string: {line}"
                );
            }
        }
        (ids.len() >= 3).then_some(ids)
    })
    .await;
    let expected: std::collections::BTreeSet<String> =
        ["a\"b\"}},{\"delete\":{\"_id\":\"ok2\"}}", "ok1", "ok2"]
            .iter()
            .map(|s| s.to_string())
            .collect();
    assert_eq!(ids, expected, "keys reached the target intact and alone");
    for r in mock.requests() {
        assert!(
            r.header("x-evil").is_none(),
            "a value added a header: {r:?}"
        );
    }
    // The refused key is dropped after its strikes, the position moves on.
    let err = wait_for(
        Duration::from_secs(30),
        "the poison key dropped",
        || async {
            let (f, p, _, err) = db.status("n").await?;
            let err = err?;
            (err.contains("`poison` refused") && (f, p) >= start).then_some(err)
        },
    )
    .await;
    assert!(err.contains("bad document"), "{err}");
    let poison_tries = mock
        .requests()
        .iter()
        .filter(|r| r.body.contains("poison"))
        .count();
    assert!(
        (5..=7).contains(&poison_tries),
        "poison sent {poison_tries} times"
    );
    assert!(
        !mock.requests().iter().any(|r| r.body.contains("line")),
        "a key with a newline was sent"
    );
    inst.stop().await;
}

/// Names an attacker could enter: quotes, backslashes, a statement after a `;`.
const HOSTILE_NAMES: [&str; 3] = [
    "O'Brien",
    "x'); DROP TABLE copy; --",
    "back\\slash \\' quote",
];

/// `mysql` and `pgsql` targets: the template renders one statement per action; `sql_quote`
/// keeps every value a value.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sql_targets() {
    let root = need_db!();
    let db = Db::fresh(&root, "sqlsrc").await;
    db.exec("CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(100))")
        .await;
    tables(&db).await;
    // MySQL sink: another schema of the same server.
    let sink = Db::fresh(&root, "sqlsink").await;
    sink.exec("CREATE TABLE copy (id INT PRIMARY KEY, name VARCHAR(100), doc JSON)")
        .await;
    let my_host = root
        .trim_start_matches("mysql://")
        .split('@')
        .nth(1)
        .unwrap()
        .to_string();
    db.target(
        "mysink",
        "mysql",
        &format!("{my_host}/lwf_sqlsink"),
        Some("affected_rows != 0"),
        r#"{"username": "root", "password": "env://LWF_TEST_MY_PW"}"#,
    )
    .await;
    std::env::set_var("LWF_TEST_MY_PW", "root");
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, selects, template, debounce_ms) VALUES ('my', 'mysink', \
         'SELECT id AS _key, name, NULL AS _op FROM customers WHERE id IN (:keys)', ?, 100)",
        ("{{#each docs}}{{#if (eq op \"delete\")}}DELETE FROM copy WHERE id = {{sql_quote key}}{{else}}INSERT INTO {{sql_ident \"copy\"}} (id, name, doc) VALUES ({{sql_quote key}}, {{sql_quote doc.name}}, {{sql_quote (json doc)}}) ON DUPLICATE KEY UPDATE name = VALUES(name), doc = VALUES(doc){{/if}}{{/each}}",),
    )
    .await;
    db.exec("UPDATE lazy_wire_fire_rule SET fire_per = 'key' WHERE name = 'my'")
        .await;
    db.trigger("my", "customers", Some("{{new.id}}"), None)
        .await;
    // PostgreSQL sink, if one is up (`postgres` service of the compose file).
    let pg = tokio_postgres::connect(
        "host=127.0.0.1 port=34432 user=postgres password=pgpw dbname=sink",
        tokio_postgres::NoTls,
    )
    .await
    .ok();
    let pg = match pg {
        Some((client, conn)) => {
            tokio::spawn(conn);
            client.batch_execute("DROP TABLE IF EXISTS copy; CREATE TABLE copy (id text PRIMARY KEY, name text, doc jsonb)").await.unwrap();
            std::env::set_var("LWF_TEST_PG_PW", "pgpw");
            db.target(
                "pgsink",
                "pgsql",
                "127.0.0.1:34432/sink",
                None,
                r#"{"username": "postgres", "password": "env://LWF_TEST_PG_PW"}"#,
            )
            .await;
            db.exec_params(
                "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms) VALUES ('pg', 'pgsink', 'key', \
                 'SELECT id AS _key, name, NULL AS _op FROM customers WHERE id IN (:keys)', ?, 100)",
                ("{{#each docs}}{{#if (eq op \"delete\")}}DELETE FROM copy WHERE id = {{sql_quote key}}{{else}}INSERT INTO {{sql_ident \"copy\"}} (id, name, doc) VALUES ({{sql_quote key}}, {{sql_quote doc.name}}, {{sql_quote (json doc)}}) ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name, doc = EXCLUDED.doc{{/if}}{{/each}}",),
            )
            .await;
            db.trigger("pg", "customers", Some("{{new.id}}"), None)
                .await;
            Some(client)
        }
        None => {
            eprintln!("no PostgreSQL on 127.0.0.1:34432: testing the mysql target only");
            None
        }
    };
    let inst = Instance::ready(config(&db, &[])).await;
    for (i, n) in HOSTILE_NAMES.iter().enumerate() {
        db.exec_params("INSERT INTO customers VALUES (?, ?)", (i as i64 + 1, *n))
            .await;
    }
    let want: Vec<(i64, String)> = HOSTILE_NAMES
        .iter()
        .enumerate()
        .map(|(i, n)| (i as i64 + 1, n.to_string()))
        .collect();
    wait_for(Duration::from_secs(15), "the MySQL copy", || async {
        let got: Vec<(i64, String)> = sink.query("SELECT id, name FROM copy ORDER BY id").await;
        (got == want).then_some(())
    })
    .await;
    let doc: Vec<String> = sink
        .query("SELECT CAST(doc AS CHAR) FROM copy WHERE id = 3")
        .await;
    assert_eq!(
        serde_json::from_str::<Value>(&doc[0]).unwrap(),
        json!({"name": HOSTILE_NAMES[2]})
    );
    if let Some(pg) = &pg {
        wait_for(Duration::from_secs(15), "the PostgreSQL copy", || async {
            let rows = pg
                .query("SELECT id, name, doc::text FROM copy ORDER BY id", &[])
                .await
                .ok()?;
            let got: Vec<(i64, String)> = rows
                .iter()
                .map(|r| {
                    (
                        r.get::<_, String>(0).parse().unwrap(),
                        r.get::<_, String>(1),
                    )
                })
                .collect();
            let doc: Value = serde_json::from_str(&rows.get(2)?.get::<_, String>(2)).ok()?;
            (got == want && doc == json!({"name": HOSTILE_NAMES[2]})).then_some(())
        })
        .await;
    }
    db.exec("DELETE FROM customers WHERE id = 2").await;
    wait_for(Duration::from_secs(10), "the deletes", || async {
        let my: Vec<i64> = sink.query("SELECT id FROM copy ORDER BY id").await;
        let pg_ok = match &pg {
            Some(pg) => {
                pg.query("SELECT id FROM copy ORDER BY id", &[])
                    .await
                    .ok()?
                    .len()
                    == 2
            }
            None => true,
        };
        (my == vec![1, 3] && pg_ok).then_some(())
    })
    .await;
    inst.stop().await;
}

/// Values that look like SQL to a careless splice: an executable comment, a `;`, a backslash.
const ONE_STMT_NAMES: [&str; 3] = ["keep /*!; x */ \\ end", "it's \\' ; /*!", "plain"];

/// A MySQL SQL target runs one statement per action, and the server enforces it as well. The
/// lexer refuses the probe's shape (an executable comment, which MySQL runs as a second statement)
/// and two statements: those keys insert nothing. Sent straight to the server, the same texts are
/// refused too (prepared statements), and `sql_quote`d values come out as they went in.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sql_target_one_statement() {
    let root = need_db!();
    let db = Db::fresh(&root, "sqlone").await;
    db.exec("CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(100))")
        .await;
    tables(&db).await;
    let sink = Db::fresh(&root, "sqlone_sink").await;
    sink.exec("CREATE TABLE probe (id INT PRIMARY KEY)").await;
    sink.exec("CREATE TABLE copy (id INT PRIMARY KEY, name VARCHAR(100))")
        .await;
    sink.exec("CREATE TABLE fl (f FLOAT)").await;
    sink.exec("INSERT INTO fl VALUES (1.1)").await;
    let opts = mysql_async::Opts::from_url(&root).unwrap();
    let user = opts.user().unwrap_or("root").to_string();
    let pass = opts.pass().unwrap_or("").to_string();
    std::env::set_var("LWF_TEST_ONE_PW", &pass);
    let my_host = format!(
        "{}:{}/{}",
        opts.ip_or_hostname(),
        opts.tcp_port(),
        sink.schema
    );
    db.target(
        "mysink",
        "mysql",
        &my_host,
        None,
        &json!({"username": user, "password": "env://LWF_TEST_ONE_PW"}).to_string(),
    )
    .await;
    // Rule, template: one per case. Each rule fires per key, on every customer.
    let rules = [
        // The probe's shape: the lexer reads one statement; MySQL would run the INSERT too.
        (
            "probe",
            "/*!SELECT '*/' */; INSERT INTO probe VALUES (21)",
        ),
        // Two plain statements: refused by the count.
        (
            "twice",
            "INSERT INTO probe VALUES (22); INSERT INTO probe VALUES (23)",
        ),
        // Copies the hostile names with sql_quote, one statement per key.
        (
            "copy",
            "{{#each docs}}INSERT INTO copy (id, name) VALUES ({{sql_quote key}}, {{sql_quote doc.name}}){{/each}}",
        ),
    ];
    for (name, template) in rules {
        db.exec_params(
            "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms) VALUES (?, 'mysink', 'key', \
             'SELECT id AS _key, name, NULL AS _op FROM customers WHERE id IN (:keys)', ?, 100)",
            (name, template),
        )
        .await;
        db.trigger(name, "customers", Some("{{new.id}}"), None)
            .await;
    }
    let inst = Instance::ready(config(&db, &[])).await;
    for (i, n) in ONE_STMT_NAMES.iter().enumerate() {
        db.exec_params("INSERT INTO customers VALUES (?, ?)", (i as i64 + 1, *n))
            .await;
    }
    let want: Vec<(i64, String)> = ONE_STMT_NAMES
        .iter()
        .enumerate()
        .map(|(i, n)| (i as i64 + 1, n.to_string()))
        .collect();
    wait_for(
        Duration::from_secs(30),
        "the copy of the hostile names",
        || async {
            let got: Vec<(i64, String)> = sink.query("SELECT id, name FROM copy ORDER BY id").await;
            (got == want).then_some(())
        },
    )
    .await;
    let err = wait_for(Duration::from_secs(30), "the probe refused", || async {
        let (_, _, _, err) = db.status("probe").await?;
        err.filter(|e| e.contains("executable comments are not allowed"))
    })
    .await;
    assert!(err.contains("executable comments"), "{err}");
    let err = wait_for(
        Duration::from_secs(30),
        "the two statements refused",
        || async {
            let (_, _, _, err) = db.status("twice").await?;
            err.filter(|e| e.contains("holds 2 statements"))
        },
    )
    .await;
    assert!(err.contains("holds 2 statements"), "{err}");
    let probe: Vec<i64> = sink.query("SELECT id FROM probe ORDER BY id").await;
    assert!(probe.is_empty(), "refused actions inserted {probe:?}");
    inst.stop().await;

    // The server, without the lexer: the same texts are refused by the server itself.
    let addr = lazy_wire_fire::sqlwire::SqlAddr {
        host: opts.ip_or_hostname().to_string(),
        port: opts.tcp_port(),
        db: sink.schema.clone(),
    };
    let client = lazy_wire_fire::sqlwire::MySqlClient::new(
        addr,
        &lazy_wire_fire::tls::TlsSpec::parse(None).unwrap(),
        lazy_wire_fire::sqlwire::Credentials {
            user: Some(user),
            password: Some(pass),
        },
    );
    let t = Duration::from_secs(10);
    for sql in [
        "/*!SELECT '*/' */; INSERT INTO probe VALUES (41)",
        "INSERT INTO probe VALUES (42); INSERT INTO probe VALUES (43)",
    ] {
        client
            .exec(sql.to_string(), t)
            .await
            .expect_err("the server runs one statement per prepare");
    }
    client
        .rows("SELECT 1 AS a; SELECT 2 AS b".to_string(), t)
        .await
        .expect_err("the server runs one statement per prepare");
    let probe: Vec<i64> = sink.query("SELECT id FROM probe ORDER BY id").await;
    assert!(
        probe.is_empty(),
        "the server let a second statement run: {probe:?}"
    );
    // A single statement still runs, and the rows come back as before (FLOAT as its text).
    assert_eq!(
        client
            .exec("INSERT INTO probe VALUES (44)".to_string(), t)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        client
            .rows("SELECT f FROM fl".to_string(), t)
            .await
            .unwrap(),
        json!([{"f": 1.1}])
    );
    // PostgreSQL, if up: the extended protocol runs one statement per call as well.
    match tokio_postgres::connect(
        "host=127.0.0.1 port=34432 user=postgres password=pgpw dbname=sink",
        tokio_postgres::NoTls,
    )
    .await
    {
        Ok((pg, conn)) => {
            tokio::spawn(conn);
            pg.batch_execute("DROP TABLE IF EXISTS one_probe; CREATE TABLE one_probe (id int)")
                .await
                .unwrap();
            pg.execute(
                "INSERT INTO one_probe VALUES (1); INSERT INTO one_probe VALUES (2)",
                &[],
            )
            .await
            .expect_err("PostgreSQL runs one statement per call");
            let n: i64 = pg
                .query_one("SELECT count(*) FROM one_probe", &[])
                .await
                .unwrap()
                .get(0);
            assert_eq!(n, 0, "PostgreSQL ran the second statement");
        }
        Err(_) => eprintln!("no PostgreSQL on 127.0.0.1:34432: skipping its check"),
    }
}

// ---------------------------------------------------------------------------------------------
// The Postgres line of `sqlwire`: how the classes the *server* answers with arrive, and what they
// cost the pooled connection. Proved against the compose PostgreSQL (`postgres` service,
// 127.0.0.1:34432) in our own `covpg_*` tables. The classes a running server will not produce on
// request — 53… insufficient resources, 58… system error, the 08 connection family, 40001
// serialization failure, a mid-query TCP cut — are proved over an in-process peer that answers
// with the same `ErrorResponse`s, in `src/tests/sqlwire.rs`. Nothing here stops, reconfigures or
// loads a server: no global setting is touched, only our own sessions and tables.

/// Is the server still serving that backend? The one witness to whether the pooled connection was
/// kept or dropped that cannot be fooled by a client-side lie.
async fn backend_alive(admin: &tokio_postgres::Client, pid: i32) -> bool {
    admin
        .query_one(
            "SELECT count(*) FROM pg_stat_activity WHERE pid = $1 AND datname = 'sink'",
            &[&pid],
        )
        .await
        .unwrap()
        .get::<_, i64>(0)
        > 0
}

/// Which backend the client's pooled connection is talking to, as the server itself answers it.
async fn pg_pid(c: &lazy_wire_fire::sqlwire::PgClient) -> i32 {
    let rows = c
        .rows("SELECT pg_backend_pid() AS pid", Duration::from_secs(10))
        .await
        .unwrap();
    rows[0]["pid"].as_i64().unwrap() as i32
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pg_target_reports_the_class_it_reached() {
    const PG: &str = "host=127.0.0.1 port=34432 user=postgres password=pgpw dbname=sink";
    let (admin, conn) = match tokio_postgres::connect(PG, tokio_postgres::NoTls).await {
        Ok(x) => x,
        Err(_) => {
            eprintln!("no PostgreSQL on 127.0.0.1:34432: skipping");
            return;
        }
    };
    tokio::spawn(conn);
    // The witnesses read from the admin session, which the closures below borrow: a
    // `tokio_postgres::Client` is not `Clone`, so they share one reference rather than a copy.
    let admin = &admin;
    admin
        .batch_execute(
            "DROP TABLE IF EXISTS covpg_lock, covpg_dup, covpg_wal, covpg_typed;
             CREATE TABLE covpg_lock (id bigint PRIMARY KEY);
             INSERT INTO covpg_lock VALUES (7), (11), (12), (13);
             CREATE TABLE covpg_dup (id text PRIMARY KEY);
             INSERT INTO covpg_dup VALUES ('taken');
             CREATE TABLE covpg_wal (id bigserial PRIMARY KEY, blob text);
             CREATE TABLE covpg_typed (t text, i2 int2, i4 int4, i8 int8, f8 float8, b bool,
                                       n numeric, nan float8, z timestamptz);
             INSERT INTO covpg_typed
                 VALUES ('plain é text', -7, 400, 9007199254740993, -2.25, true, 12.34, 'NaN',
                         '2026-11-23T00:00:00Z');
             INSERT INTO covpg_typed (t) VALUES (NULL);",
        )
        .await
        .unwrap();

    // A pooled client of the product's own: one per claim that needs a session of its own.
    fn pool() -> lazy_wire_fire::sqlwire::PgClient {
        lazy_wire_fire::sqlwire::PgClient::new(
            lazy_wire_fire::sqlwire::SqlAddr {
                host: "127.0.0.1".into(),
                port: 34432,
                db: "sink".into(),
            },
            &lazy_wire_fire::tls::TlsSpec::parse(None).unwrap(),
            lazy_wire_fire::sqlwire::Credentials {
                user: Some("postgres".into()),
                password: Some("pgpw".into()),
            },
        )
    }
    let client = pool();
    let t = Duration::from_secs(10);
    // Another session, for the locks and the cancels — never the one under test.
    async fn other() -> tokio_postgres::Client {
        let (c, conn) = tokio_postgres::connect(PG, tokio_postgres::NoTls)
            .await
            .unwrap();
        tokio::spawn(conn);
        c
    }

    // A statement the server refuses *as a statement*: the SQLSTATE and the server's own words in
    // the text, a refusal the engine counts as a strike — and the pooled connection survives it,
    // so the next statement runs on the very same backend.
    let p = pg_pid(&client).await;
    let e = client
        .exec("INSERT INTO covpg_dup VALUES ('taken')", t)
        .await
        .expect_err("the key is taken");
    assert_eq!(
        format!("{e:#}"),
        r#"postgres 127.0.0.1/sink: 23505: duplicate key value violates unique constraint "covpg_dup_pkey""#
    );
    assert!(
        lazy_wire_fire::target::is_rejected(&e),
        "a duplicate key is the statement's fault: {e:#}"
    );
    assert!(
        backend_alive(admin, p).await,
        "a refusal costs nothing but the answer"
    );
    assert_eq!(
        pg_pid(&client).await,
        p,
        "and the next statement reuses the connection"
    );

    // A lock that will not come, asked for with `NOWAIT`: 55P03 is not the statement's fault (the
    // key stays buffered rather than struck) and the session that waited on it is dropped, so the
    // retry does not walk into a backend the server may still be busy with.
    let locker = other().await;
    locker
        .batch_execute("BEGIN; UPDATE covpg_lock SET id = id WHERE id = 7;")
        .await
        .unwrap();
    let p = pg_pid(&client).await;
    let e = client
        .exec(
            "SELECT id FROM covpg_lock WHERE id = 7 FOR UPDATE NOWAIT",
            t,
        )
        .await
        .expect_err("row 7 is locked");
    assert_eq!(
        format!("{e:#}"),
        r#"postgres 127.0.0.1/sink: 55P03: could not obtain lock on row in relation "covpg_lock""#
    );
    assert!(
        !lazy_wire_fire::target::is_rejected(&e),
        "a lock is not the statement's fault: {e:#}"
    );
    wait_for(
        Duration::from_secs(10),
        "the backend a transient cost",
        || async { (!backend_alive(admin, p).await).then_some(()) },
    )
    .await;
    locker.batch_execute("COMMIT").await.unwrap();
    assert_eq!(
        client
            .exec(
                "SELECT id FROM covpg_lock WHERE id = 7 FOR UPDATE NOWAIT",
                t
            )
            .await
            .unwrap(),
        1,
        "the same statement runs once the lock is free"
    );
    assert_ne!(pg_pid(&client).await, p, "and on another backend");

    // A real deadlock, with our own statement the one the server rolls back. The other session
    // holds a row; our session holds a session advisory lock and waits for that row; the other
    // session then asks for the advisory lock we hold. The wait is a cycle, and the server ends
    // one of the two transactions to break it: the session that *finds* the cycle — the one that
    // blocks last — is not the one it rolls back, so the other side asks only after we are queued,
    // and our statement is the victim. Both sides are ordinary sessions of our own: nothing global
    // is set, nothing is stopped or reconfigured.
    let mut attempts = Vec::new();
    let mut ours_died = false;
    for _ in 0..3 {
        // A session of the product's own for this attempt: the blocked statement holds the pool's
        // one connection, and the attempt's assertions are about that pool.
        let c = pool();
        // The budget is also what this session's `statement_timeout` is pinned to, so it has to be
        // well above the second the server takes to notice the cycle.
        let w = Duration::from_secs(20);
        c.exec("SELECT pg_advisory_unlock_all()", w)
            .await
            .expect("a first statement on the session");
        let p = pg_pid(&c).await;
        let rival = other().await;
        rival
            .batch_execute("BEGIN; UPDATE covpg_lock SET id = id WHERE id = 13;")
            .await
            .expect("the other side takes the row");
        c.exec("BEGIN", w).await.expect("a transaction block");
        c.exec("SELECT pg_advisory_lock(5002)", w)
            .await
            .expect("the advisory lock is free");
        // We block on the row. The `Client` goes with the statement, and comes back with it.
        let ours = tokio::spawn(async move {
            let r = c
                .exec("SELECT id FROM covpg_lock WHERE id = 13 FOR UPDATE", w)
                .await
                .map(|_| "ran".to_string())
                .map_err(|e| (format!("{e:#}"), lazy_wire_fire::target::is_rejected(&e)));
            (c, r)
        });
        wait_for(
            Duration::from_secs(15),
            "we wait for the other side's row",
            || async {
                (admin
                    .query_one(
                        "SELECT count(*) FROM pg_stat_activity WHERE pid = $1 \
                           AND state = 'active' AND wait_event_type = 'Lock' \
                           AND wait_event = 'transactionid' \
                           AND query LIKE '%covpg_lock WHERE id = 13 FOR UPDATE%'",
                        &[&p],
                    )
                    .await
                    .unwrap()
                    .get::<_, i64>(0)
                    == 1)
                    .then_some(())
            },
        )
        .await;
        // Now the other side asks for our advisory lock: it is the one that finds the cycle. It
        // stays connected (its row lock held) until the answer has been read.
        let (let_go, held_until) = tokio::sync::oneshot::channel::<()>();
        let asked = tokio::spawn(async move {
            let r = rival
                .batch_execute("SELECT pg_advisory_lock(5002);")
                .await
                .map(|_| "ran".to_string())
                .map_err(|e| {
                    e.as_db_error()
                        .map_or_else(|| e.to_string(), |d| d.code().code().to_string())
                });
            let _ = held_until.await;
            let _ = rival
                .batch_execute("ROLLBACK; SELECT pg_advisory_unlock_all();")
                .await;
            r
        });
        let (c, ours) = ours.await.expect("our statement came back");
        let _ = let_go.send(());
        let theirs = match tokio::time::timeout(Duration::from_secs(20), asked).await {
            Ok(Ok(Ok(s))) => s,
            Ok(Ok(Err(s))) => s,
            Ok(Err(_)) => "join".into(),
            Err(_) => "the other side stayed blocked".into(),
        };
        let text = ours.as_ref().map_or_else(|(t, _)| t.clone(), |s| s.clone());
        match text.as_str() {
            "postgres 127.0.0.1/sink: 40P01: deadlock detected" => {
                let (_, rejected) =
                    ours.expect_err("the deadlock our statement was rolled back for");
                // The server's decision, not the statement's: no strike.
                assert!(!rejected, "a deadlock is not the statement's fault: {text}");
                // And the session it rolled back is not pooled any more: the same statement runs
                // again, on another backend.
                wait_for(
                    Duration::from_secs(10),
                    "the backend the deadlock cost",
                    || async { (!backend_alive(admin, p).await).then_some(()) },
                )
                .await;
                assert_eq!(c.exec("SELECT 13", w).await.unwrap(), 1);
                assert_ne!(pg_pid(&c).await, p, "the retry is another backend");
                ours_died = true;
                break;
            }
            _ => {
                // The server ended the other transaction this time: our statement ran, and the
                // session still sits in its block holding the advisory lock, so let it go and try
                // again.
                c.exec("ROLLBACK", w).await.expect("end the block");
                c.exec("SELECT pg_advisory_unlock_all()", w)
                    .await
                    .expect("release the advisory lock");
                attempts.push(format!("ours {text:?}, theirs {theirs:?}"));
            }
        }
    }
    assert!(
        ours_died,
        "the server never made our statement the deadlock victim: {attempts:?}"
    );

    // A statement the server cancels for us (57014): transient by class — the wait was the
    // server's, not the statement's — and the session is dropped all the same.
    let p = pg_pid(&client).await;
    let watcher = {
        // A spawn needs ownership, and a `Client` cannot be cloned: the watcher watches from a
        // session of its own.
        let spy = other().await;
        tokio::spawn(async move {
            for _ in 0..400 {
                let n: i64 = spy
                    .query_one(
                        "SELECT count(*) FROM pg_stat_activity \
                         WHERE pid = $1 AND state = 'active' AND query LIKE 'SELECT pg_sleep%'",
                        &[&p],
                    )
                    .await
                    .unwrap()
                    .get(0);
                if n == 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            spy.query_one("SELECT pg_cancel_backend($1)", &[&p])
                .await
                .unwrap()
                .get::<_, bool>(0)
        })
    };
    let e = client
        .exec("SELECT pg_sleep(5)", t)
        .await
        .expect_err("the sleep was cancelled");
    assert!(watcher.await.unwrap(), "the cancel was accepted");
    assert_eq!(
        format!("{e:#}"),
        "postgres 127.0.0.1/sink: 57014: canceling statement due to user request"
    );
    assert!(
        !lazy_wire_fire::target::is_rejected(&e),
        "a cancel is not the statement's fault: {e:#}"
    );
    wait_for(
        Duration::from_secs(10),
        "the backend the cancel cost",
        || async { (!backend_alive(admin, p).await).then_some(()) },
    )
    .await;

    // The caller's own budget, not the server's: the statement is blocked elsewhere and the
    // session's `statement_timeout` (pinned to the first call's budget, 10 s) is far above it, so
    // the only clock that can end the wait is the one the action was given.
    let blocker = other().await;
    blocker
        .batch_execute("BEGIN; UPDATE covpg_lock SET id = id WHERE id = 13;")
        .await
        .unwrap();
    let p = pg_pid(&client).await;
    let e = client
        .exec(
            "SELECT id FROM covpg_lock WHERE id = 13 FOR UPDATE",
            Duration::from_millis(400),
        )
        .await
        .expect_err("the row stays locked");
    assert_eq!(format!("{e:#}"), "no answer within 400 ms");
    assert!(
        !lazy_wire_fire::target::is_rejected(&e),
        "a timeout is not a refusal: {e:#}"
    );
    blocker.batch_execute("ROLLBACK").await.unwrap();
    assert_eq!(client.exec("SELECT 13", t).await.unwrap(), 1);
    assert_ne!(
        pg_pid(&client).await,
        p,
        "the session still busy with the abandoned statement is gone"
    );

    // The listing path, which is what a stray step reads: the same classification the statement
    // path gives. A refusal names its SQLSTATE and the server's words and is a `Rejected` that
    // keeps the pooled connection; a "not now" stays transient and costs the session. What the
    // class costs the keys is the caller's rule (a listing refusal strikes nothing — the reset
    // step retries), not the client's: the client only says what the answer was.
    let p = pg_pid(&client).await;
    let e = client
        .rows("SELECT * FROM covpg_missing", t)
        .await
        .expect_err("there is no such table");
    assert_eq!(
        format!("{e:#}"),
        r#"postgres 127.0.0.1/sink: 42P01: relation "covpg_missing" does not exist"#
    );
    assert!(
        lazy_wire_fire::target::is_rejected(&e),
        "a missing table is the listing statement's fault: {e:#}"
    );
    assert_eq!(pg_pid(&client).await, p, "and it keeps the connection");
    let locker = other().await;
    locker
        .batch_execute("BEGIN; UPDATE covpg_lock SET id = id WHERE id = 11;")
        .await
        .unwrap();
    let p = pg_pid(&client).await;
    let e = client
        .rows(
            "SELECT id FROM covpg_lock WHERE id = 11 FOR UPDATE NOWAIT",
            t,
        )
        .await
        .expect_err("row 11 is locked");
    assert_eq!(
        format!("{e:#}"),
        r#"postgres 127.0.0.1/sink: 55P03: could not obtain lock on row in relation "covpg_lock""#
    );
    assert!(
        !lazy_wire_fire::target::is_rejected(&e),
        "a lock is not the listing's fault: {e:#}"
    );
    wait_for(
        Duration::from_secs(10),
        "the backend a transient listing cost",
        || async { (!backend_alive(admin, p).await).then_some(()) },
    )
    .await;
    locker.batch_execute("COMMIT").await.unwrap();

    // `pg_value`, with the server's own binary encodings: every mapping it makes, an int8 past
    // what an `f64` route would keep, and the shapes that come out `null` — a type no branch
    // accepts (numeric, timestamptz), a float8 the JSON has no number for (NaN), and a NULL.
    assert_eq!(
        client
            .rows("SELECT * FROM covpg_typed ORDER BY i8 NULLS LAST", t)
            .await
            .unwrap(),
        json!([
            {
                "t": "plain é text", "i2": -7, "i4": 400, "i8": 9_007_199_254_740_993i64,
                "f8": -2.25, "b": true, "n": null, "nan": null, "z": null,
            },
            {
                "t": null, "i2": null, "i4": null, "i8": null, "f8": null, "b": null,
                "n": null, "nan": null, "z": null,
            }
        ])
    );
}

/// The other half of the pg line: `targets::sql`'s listing, the half an engine action reaches — a
/// stray step's `list_template` is a SELECT and its `keys` read the rows. The rows come through
/// `pg_value`, so the keys are only the right ones if an int8 an `f64` would round arrives exactly:
/// the two strays here, 2^53 and 2^53+1, are one key to a float route and two to this one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pg_target_stray_listing_reads_typed_rows() {
    const PG: &str = "host=127.0.0.1 port=34432 user=postgres password=pgpw dbname=sink";
    let (admin, conn) = match tokio_postgres::connect(PG, tokio_postgres::NoTls).await {
        Ok(x) => x,
        Err(_) => {
            eprintln!("no PostgreSQL on 127.0.0.1:34432: skipping");
            return;
        }
    };
    tokio::spawn(conn);
    admin
        .batch_execute(
            "DROP TABLE IF EXISTS covpg_strays, covpg_sent;
             CREATE TABLE covpg_strays (what text PRIMARY KEY, i8 bigint);
             INSERT INTO covpg_strays VALUES
                 ('k1', 1), ('k2', 2), ('k3', 3),
                 ('k9007199254740992', 9007199254740992),
                 ('k9007199254740993', 9007199254740993);
             CREATE TABLE covpg_sent (what text PRIMARY KEY, i8 text);",
        )
        .await
        .unwrap();

    let root = need_db!();
    let db = Db::fresh(&root, "covpgsrc").await;
    db.exec("CREATE TABLE covpg_items (id BIGINT PRIMARY KEY, name VARCHAR(50))")
        .await;
    db.exec("INSERT INTO covpg_items VALUES (1,'a'),(2,'b'),(3,'c')")
        .await;
    tables(&db).await;
    std::env::set_var("LWF_TEST_PG_PW", "pgpw");
    db.target(
        "pglist",
        "pgsql",
        "127.0.0.1:34432/sink",
        None,
        r#"{"username": "postgres", "password": "env://LWF_TEST_PG_PW"}"#,
    )
    .await;
    let steps = json!([
        {"for_each": "snapshot"},
        {"for_each": "stray",
         "list_template": "SELECT what, i8 FROM covpg_strays",
         "keys": "JSON_EXTRACT(body, '$[*].i8')",
         "template": "DELETE FROM covpg_strays WHERE what \
           IN ({{#each docs}}{{#unless @first}}, {{/unless}}concat('k', {{sql_quote key}}){{/each}})"}
    ]);
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, snapshot_keys_sql, template, reset_steps, debounce_ms) \
         VALUES ('pgl', 'pglist', 'key', \
         'SELECT id AS _key, name, NULL AS _op FROM covpg_items WHERE id IN (:keys)', \
         'SELECT id AS _key FROM covpg_items', \
         '{{#each docs}}INSERT INTO covpg_sent (what, i8) \
          VALUES (concat(''k'', {{sql_quote key}}), {{sql_quote key}}) \
          ON CONFLICT (what) DO UPDATE SET i8 = EXCLUDED.i8{{/each}}', ?, 100)",
        (steps.to_string(),),
    )
    .await;
    db.trigger("pgl", "covpg_items", Some("{{new.id}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;

    async fn listed(admin: &tokio_postgres::Client, what: &str) -> Vec<String> {
        admin
            .query(&format!("SELECT what FROM {what} ORDER BY what"), &[])
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.get::<_, String>(0))
            .collect()
    }
    wait_for(Duration::from_secs(60), "the strays deleted", || async {
        (listed(&admin, "covpg_strays").await == ["k1", "k2", "k3"]).then_some(())
    })
    .await;
    // The three documents of the source table went to the same target on the way: a listing the
    // engine reads, and statements it writes, over one connection.
    db.exec("UPDATE covpg_items SET name = 'z' WHERE id IN (1, 2, 3)")
        .await;
    wait_for(Duration::from_secs(60), "the documents sent", || async {
        (listed(&admin, "covpg_sent").await == ["k1", "k2", "k3"]).then_some(())
    })
    .await;
    wait_for(Duration::from_secs(15), "reset done", || async {
        db.status("pgl")
            .await
            .filter(|s| s.2.starts_with("done"))
            .map(|_| ())
    })
    .await;
    // Both big int8s were listed as keys of their own, and so both were deleted: a float route
    // would have folded them into one key and left the other row behind.
    assert_eq!(listed(&admin, "covpg_strays").await, ["k1", "k2", "k3"]);
    let n: i64 = admin
        .query_one(
            "SELECT count(*) FROM covpg_sent WHERE i8 IN ('1','2','3')",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(n, 3, "the documents went to the pg target too");
    assert!(
        db.status("pgl").await.unwrap().3.is_none(),
        "the rule said nothing wrong: {:?}",
        db.status("pgl").await
    );
    let struck: Vec<String> = warnings()
        .into_iter()
        .filter(|l| l.starts_with("WARN") && l.contains("pgl"))
        .collect();
    assert!(
        struck.is_empty(),
        "the pg listing or its deletes were refused: {struck:?}"
    );
    inst.stop().await;
}

/// A stray listing whose template renders nothing is a **failed** listing, not an empty one.
/// `targets/sql.rs`'s pg branch of `fetch` refuses a blank statement (`:97-100`), the engine
/// keeps the reset open over it and says why in `last_error` and in one `WARN`, and the attempt
/// costs nothing: with the template fixed, the very same strays are listed and deleted. A blank
/// render that passed for an empty listing would report a reset done and leave the rows behind
/// with nothing to point at, which is what these assertions tell apart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pg_target_a_listing_that_renders_nothing_costs_a_retry() {
    const PG: &str = "host=127.0.0.1 port=34432 user=postgres password=pgpw dbname=sink";
    let (admin, conn) = match tokio_postgres::connect(PG, tokio_postgres::NoTls).await {
        Ok(x) => x,
        Err(_) => {
            eprintln!("no PostgreSQL on 127.0.0.1:34432: skipping");
            return;
        }
    };
    tokio::spawn(conn);
    // Three rows: two strays and one key the snapshot also knows (`3`), which is why it must
    // survive the reset as well.
    admin
        .batch_execute(
            "DROP TABLE IF EXISTS covpg_blank;
             CREATE TABLE covpg_blank (what text PRIMARY KEY);
             INSERT INTO covpg_blank VALUES ('b1'), ('b2'), ('3');",
        )
        .await
        .unwrap();

    let root = need_db!();
    let db = Db::fresh(&root, "covpgblk").await;
    db.exec("CREATE TABLE covpg_items (id BIGINT PRIMARY KEY, name VARCHAR(50))")
        .await;
    db.exec("INSERT INTO covpg_items VALUES (3,'c')").await;
    tables(&db).await;
    std::env::set_var("LWF_TEST_PG_PW", "pgpw");
    db.target(
        "pgblank",
        "pgsql",
        "127.0.0.1:34432/sink",
        None,
        r#"{"username": "postgres", "password": "env://LWF_TEST_PG_PW"}"#,
    )
    .await;
    let stray = |list: &str| {
        json!([
            {"for_each": "snapshot"},
            {"for_each": "stray",
             "list_template": list,
             "keys": "JSON_EXTRACT(body, '$[*].what')",
             "template": "DELETE FROM covpg_blank WHERE what \
               IN ({{#each docs}}{{#unless @first}}, {{/unless}}{{sql_quote key}}{{/each}})"}
        ])
    };
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, snapshot_keys_sql, template, reset_steps, debounce_ms) \
         VALUES ('pgb', 'pgblank', 'key', \
         'SELECT id AS _key, name, NULL AS _op FROM covpg_items WHERE id IN (:keys)', \
         'SELECT id AS _key FROM covpg_items', \
         '{{#each docs}}INSERT INTO covpg_blank (what) VALUES ({{sql_quote key}}) \
          ON CONFLICT (what) DO NOTHING{{/each}}', ?, 100)",
        (stray("{{! a listing that renders nothing at all !}}").to_string(),),
    )
    .await;
    db.trigger("pgb", "covpg_items", Some("{{new.id}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;

    async fn rows(admin: &tokio_postgres::Client) -> Vec<String> {
        admin
            .query("SELECT what FROM covpg_blank ORDER BY what", &[])
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.get::<_, String>(0))
            .collect()
    }

    wait_for(
        Duration::from_secs(60),
        "the blank listing reported itself",
        || async {
            warnings()
                .into_iter()
                .filter(|l| l.starts_with("WARN") && l.contains("pgb"))
                .any(|l| {
                    l.contains("listing the target's keys failed")
                        && l.contains("the list template rendered nothing")
                })
                .then_some(())
        },
    )
    .await;
    let s = wait_for(
        Duration::from_secs(30),
        "the rule's `last_error` names the blank render",
        || async {
            let s = db.status("pgb").await?;
            let e = s.3.clone()?;
            (e.contains("the list template rendered nothing") && e.contains("listing page 0"))
                .then_some(s)
        },
    )
    .await;
    assert!(
        !s.2.starts_with("done"),
        "a failed listing is not a reset that finished: {s:?}"
    );
    // Nothing was listed, so nothing was deleted: a render of nothing did not pass for the
    // statement running and finding no strays.
    assert_eq!(
        rows(&admin).await,
        ["3", "b1", "b2"],
        "all of them still there"
    );

    // The same rule, a listing that renders. The strays the failed listing could not name are
    // all still there to be found: the failure struck nothing off.
    db.exec_params(
        "UPDATE lazy_wire_fire_rule SET reset_steps = ? WHERE name = 'pgb'",
        (stray("SELECT what FROM covpg_blank").to_string(),),
    )
    .await;
    db.exec("UPDATE lazy_wire_fire_rule SET reset_requested = NOW(6) WHERE name = 'pgb'")
        .await;
    wait_for(
        Duration::from_secs(90),
        "the strays deleted once the listing rendered",
        || async { (rows(&admin).await == ["3"]).then_some(()) },
    )
    .await;
    wait_for(Duration::from_secs(30), "the reset done", || async {
        db.status("pgb")
            .await
            .filter(|s| s.2.starts_with("done"))
            .map(|_| ())
    })
    .await;
    inst.stop().await;
}

/// A stray listing the server refuses *as a statement* is a failed listing that names itself:
/// the `WARN` and the rule's `last_error` carry the refusal's SQLSTATE and the server's own
/// words (`42P01: relation … does not exist`) — the same answer the SQL statement path gives
/// and the same answer the MySQL listing path already gave, where `with_conn` classifies. A
/// flat `db error` here leaves a bad `list_template` undiagnosable. And the class costs nothing
/// the MySQL path would not cost: the step retries with backoff (several WARNs, no strike —
/// only an answer about a *message* refuses a key, never a listing), and with the missing
/// table created the same reset finishes and deletes exactly the strays.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pg_target_a_refused_listing_names_its_sqlstate_in_last_error() {
    const PG: &str = "host=127.0.0.1 port=34432 user=postgres password=pgpw dbname=sink";
    let (admin, conn) = match tokio_postgres::connect(PG, tokio_postgres::NoTls).await {
        Ok(x) => x,
        Err(_) => {
            eprintln!("no PostgreSQL on 127.0.0.1:34432: skipping");
            return;
        }
    };
    tokio::spawn(conn);
    // The listing reads a table that is not there: the server refuses the statement itself.
    // The documents go to a table of the test's own that IS there, so the only 42P01 in the
    // rule's life is the refused listing.
    admin
        .batch_execute(
            "DROP TABLE IF EXISTS covpg_gone, covpg_gone_doc;
             CREATE TABLE covpg_gone_doc (what text PRIMARY KEY, i8 text);",
        )
        .await
        .unwrap();

    let root = need_db!();
    let db = Db::fresh(&root, "covpggone").await;
    db.exec("CREATE TABLE covpg_items (id BIGINT PRIMARY KEY, name VARCHAR(50))")
        .await;
    db.exec("INSERT INTO covpg_items VALUES (3,'c')").await;
    tables(&db).await;
    std::env::set_var("LWF_TEST_PG_PW", "pgpw");
    db.target(
        "pggone",
        "pgsql",
        "127.0.0.1:34432/sink",
        None,
        r#"{"username": "postgres", "password": "env://LWF_TEST_PG_PW"}"#,
    )
    .await;
    let steps = json!([
        {"for_each": "snapshot"},
        {"for_each": "stray",
         "list_template": "SELECT what FROM covpg_gone",
         "keys": "JSON_EXTRACT(body, '$[*].what')",
         "template": "DELETE FROM covpg_gone WHERE what \
           IN ({{#each docs}}{{#unless @first}}, {{/unless}}{{sql_quote key}}{{/each}})"}
    ]);
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, snapshot_keys_sql, template, reset_steps, debounce_ms) \
         VALUES ('pgg', 'pggone', 'key', \
         'SELECT id AS _key, name, NULL AS _op FROM covpg_items WHERE id IN (:keys)', \
         'SELECT id AS _key FROM covpg_items', \
         '{{#each docs}}INSERT INTO covpg_gone_doc (what, i8) \
          VALUES (concat(''k'', {{sql_quote key}}), {{sql_quote key}}) \
          ON CONFLICT (what) DO NOTHING{{/each}}', ?, 100)",
        (steps.to_string(),),
    )
    .await;
    db.trigger("pgg", "covpg_items", Some("{{new.id}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;

    // The refusal arrives in the WARN with the class the server gave and the server's words —
    // not the flat `db error` the listing path used to answer with.
    wait_for(
        Duration::from_secs(60),
        "the refused listing reported itself",
        || async {
            warnings()
                .into_iter()
                .filter(|l| l.starts_with("WARN") && l.contains("pgg"))
                .any(|l| {
                    l.contains("listing the target's keys failed")
                        && l.contains("42P01")
                        && l.contains(r#"relation "covpg_gone" does not exist"#)
                })
                .then_some(())
        },
    )
    .await;
    let s = wait_for(
        Duration::from_secs(30),
        "the rule's `last_error` names the refusal",
        || async {
            let s = db.status("pgg").await?;
            let e = s.3.clone()?;
            (e.contains("listing page 0")
                && e.contains("42P01")
                && e.contains(r#"relation "covpg_gone" does not exist"#))
            .then_some(s)
        },
    )
    .await;
    assert!(
        !s.2.starts_with("done"),
        "a failed listing is not a reset that finished: {s:?}"
    );
    // A refusal of a listing waits and asks again, as the MySQL path does: the step is retried
    // (the engine logs the failure again on the next backoff round), and no key was refused for
    // it — the rule kept its snapshot key and the listing struck nothing.
    wait_for(
        Duration::from_secs(30),
        "the refused listing retried",
        || async {
            (warnings()
                .into_iter()
                .filter(|l| l.starts_with("WARN") && l.contains("pgg"))
                .filter(|l| l.contains("listing the target's keys failed"))
                .count()
                >= 2)
                .then_some(())
        },
    )
    .await;

    // The table the listing asks for now exists. The strays the failed listing could not name
    // are all there to be found: the failure struck nothing off, and the same reset finishes.
    admin
        .batch_execute(
            "CREATE TABLE covpg_gone (what text PRIMARY KEY);
             INSERT INTO covpg_gone VALUES ('g1'), ('g2'), ('3');",
        )
        .await
        .unwrap();
    db.exec("UPDATE lazy_wire_fire_rule SET reset_requested = NOW(6) WHERE name = 'pgg'")
        .await;
    async fn rows(admin: &tokio_postgres::Client) -> Vec<String> {
        admin
            .query("SELECT what FROM covpg_gone ORDER BY what", &[])
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.get::<_, String>(0))
            .collect()
    }
    wait_for(Duration::from_secs(90), "the strays deleted", || async {
        (rows(&admin).await == ["3"]).then_some(())
    })
    .await;
    wait_for(Duration::from_secs(30), "the reset done", || async {
        db.status("pgg")
            .await
            .filter(|s| s.2.starts_with("done"))
            .map(|_| ())
    })
    .await;
    assert!(
        db.status("pgg")
            .await
            .filter(|s| s.2.starts_with("done"))
            .is_some(),
        "the same rule finished once the server could run its listing"
    );
    inst.stop().await;
}

// ---------------------------------------------------------------------------------------------
// `sqs` targets, against ElasticMQ (`LAZYWF_TEST_SQS`, e.g. http://127.0.0.1:34561; the
// `sqs` compose profile). The tests read the queues back through the same SQS JSON API.

const SQS_STANDARD: &str = r#"POST / HTTP/1.1
X-Amz-Target: AmazonSQS.SendMessageBatch
Content-Type: application/x-amz-json-1.0

{"QueueUrl": {{json endpoint.url}}, "Entries": [{{#each docs}}{"Id": "{{@index}}", "MessageBody": {{json (json doc)}}}{{#unless @last}}, {{/unless}}{{/each}}]}"#;

const SQS_FIFO: &str = r#"POST / HTTP/1.1
X-Amz-Target: AmazonSQS.SendMessageBatch
Content-Type: application/x-amz-json-1.0

{"QueueUrl": {{json endpoint.url}}, "Entries": [{{#each docs}}{"Id": "{{@index}}", "MessageBody": {{json (json doc)}}, "MessageGroupId": {{json key}}{{#if doc.version}}, "MessageDeduplicationId": {{json doc.version}}{{/if}}}{{#unless @last}}, {{/unless}}{{/each}}]}"#;

fn sqs_root() -> Option<String> {
    common::queues::queue_endpoint("the sqs tests", "LAZYWF_TEST_SQS")
}

macro_rules! need_sqs {
    () => {
        match sqs_root() {
            Some(u) => u,
            None => return,
        }
    };
}

/// The SQS JSON API of the store (ElasticMQ).
struct Sqs {
    root: String,
    client: lazy_wire_fire::http::Client,
}

impl Sqs {
    fn new(root: &str) -> Sqs {
        Sqs {
            root: root.to_string(),
            client: lazy_wire_fire::http::Client::new(
                lazy_wire_fire::http::BaseUrl::parse(root).unwrap(),
                &lazy_wire_fire::tls::TlsSpec::parse(None).unwrap(),
            )
            .unwrap(),
        }
    }

    async fn call(&self, action: &str, body: Value) -> Value {
        let mut req = lazy_wire_fire::http::RawRequest {
            method: "POST".into(),
            target: "/".into(),
            headers: Vec::new(),
            body: body.to_string().into_bytes(),
        };
        req.set_header("Host", self.root.trim_start_matches("http://").to_string());
        req.set_header("Content-Type", "application/x-amz-json-1.0".into());
        req.set_header("X-Amz-Target", format!("AmazonSQS.{action}"));
        let resp = self
            .client
            .send(&req, Duration::from_secs(5))
            .await
            .unwrap();
        assert!(
            resp.status == 200,
            "{action}: {} {}",
            resp.status,
            resp.body_snippet()
        );
        if resp.body.is_empty() {
            // DeleteQueue answers 200 with no body.
            return Value::Null;
        }
        serde_json::from_slice(&resp.body).unwrap()
    }

    /// The `aws-sqs://` endpoint of a queue this store holds: the region in the URL, the
    /// store as `?endpoint=` (ElasticMQ answers as the account 000000000000).
    fn target(&self, queue_url: &str) -> String {
        let path = queue_url
            .strip_prefix(&self.root)
            .expect("a queue of this store");
        format!("aws-sqs://us-east-1{path}?endpoint={}", self.root)
    }

    /// Creates a queue; its queue URL.
    async fn create(&self, name: &str, fifo: bool) -> String {
        let attributes = if fifo {
            json!({"FifoQueue": "true", "ContentBasedDeduplication": "false"})
        } else {
            json!({})
        };
        self.call(
            "CreateQueue",
            json!({"QueueName": name, "Attributes": attributes}),
        )
        .await;
        format!("{}/000000000000/{name}", self.root)
    }

    /// Deletes the queue. A test calls it after its last assert, so a failed delete fails the
    /// test but hides no real one; a run that panicked before the delete leaves the queue, and
    /// the unique name (the caller's `run_suffix()`) is what keeps that from breaking the next
    /// run: a rerun must never read another run's messages.
    async fn delete(&self, url: &str) {
        self.call("DeleteQueue", json!({"QueueUrl": url})).await;
    }

    async fn count(&self, url: &str) -> u64 {
        let v = self
            .call(
                "GetQueueAttributes",
                json!({"QueueUrl": url, "AttributeNames": ["ApproximateNumberOfMessages"]}),
            )
            .await;
        v["Attributes"]["ApproximateNumberOfMessages"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0)
    }

    /// Every message of the queue, each received once (received messages stay hidden).
    async fn drain(&self, url: &str) -> Vec<Value> {
        let mut out = Vec::new();
        loop {
            let v = self
                .call(
                    "ReceiveMessage",
                    json!({"QueueUrl": url, "MaxNumberOfMessages": 10, "WaitTimeSeconds": 0,
                           "VisibilityTimeout": 600, "AttributeNames": ["All"]}),
                )
                .await;
            let got = v
                .get("Messages")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            if got.is_empty() {
                return out;
            }
            out.extend(got);
        }
    }
}

fn sqs_creds() -> String {
    std::env::set_var("LWF_TEST_SQS_AK", "lazywf");
    std::env::set_var("LWF_TEST_SQS_SK", "lazywfsecret");
    json!({"access_key_ref": "env://LWF_TEST_SQS_AK",
           "secret_key_ref": "env://LWF_TEST_SQS_SK"})
    .to_string()
}

/// A customers table with the rule `queue` that sends each changed row to `url`.
async fn sqs_rule(db: &Db, url: &str, template: &str, selects: &str) {
    db.exec("CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(50), rev INT NULL)")
        .await;
    tables(db).await;
    db.target(
        "queue",
        "sqs",
        url,
        Some("JSON_EXTRACT(body, '$.MessageId') IS NOT NULL"),
        &sqs_creds(),
    )
    .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, batch_max_keys, selects, template, debounce_ms) \
         VALUES ('queue', 'queue', 'batch', 10, ?, ?, 100)",
        (selects, template),
    )
    .await;
    db.trigger("queue", "customers", Some("{{new.id}}"), None)
        .await;
}

/// Every changed key arrives once, as a message on a standard queue.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sqs_standard_queue_every_key_once() {
    let root = need_db!();
    let sqs = Sqs::new(&need_sqs!());
    let db = Db::fresh(&root, "sqs_std").await;
    let url = sqs
        .create(&format!("lwf_std_{}", common::run_suffix()), false)
        .await;
    sqs_rule(
        &db,
        &sqs.target(&url),
        SQS_STANDARD,
        "SELECT c.id AS _key, c.id, c.name FROM customers c WHERE c.id IN (:keys)",
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;
    db.exec(
        "INSERT INTO customers (id, name) VALUES (1,'Ann'),(2,'Bob'),(3,'Cy'),(4,'Di'),(5,'Ed')",
    )
    .await;
    wait_for(Duration::from_secs(20), "five messages", || async {
        (sqs.count(&url).await == 5).then_some(())
    })
    .await;
    sleep_ms(2000).await;
    assert_eq!(sqs.count(&url).await, 5, "a key was sent twice");
    let mut ids: Vec<i64> = sqs
        .drain(&url)
        .await
        .iter()
        .map(|m| {
            let body: Value = serde_json::from_str(m["Body"].as_str().unwrap()).unwrap();
            body["id"].as_i64().unwrap()
        })
        .collect();
    ids.sort();
    assert_eq!(ids, vec![1, 2, 3, 4, 5]);
    inst.stop().await;
    sqs.delete(&url).await;
}

/// FIFO: the group id is the key, the dedupe id is the rule's `version` column (key and
/// revision), so a changed row is a new message and an unchanged one is not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sqs_fifo_group_is_the_key_and_dedupe_is_the_version() {
    let root = need_db!();
    let sqs = Sqs::new(&need_sqs!());
    let db = Db::fresh(&root, "sqs_fifo").await;
    let url = sqs
        .create(&format!("lwf_fifo_{}.fifo", common::run_suffix()), true)
        .await;
    sqs_rule(
        &db,
        &sqs.target(&url),
        SQS_FIFO,
        "SELECT c.id AS _key, c.id, c.name, CONCAT(c.id, '#', c.rev) AS version FROM customers c WHERE c.id IN (:keys)",
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;
    db.exec("INSERT INTO customers (id, name, rev) VALUES (1,'Ann',1),(2,'Bob',1),(3,'Cy',1)")
        .await;
    wait_for(Duration::from_secs(20), "three messages", || async {
        (sqs.count(&url).await == 3).then_some(())
    })
    .await;
    db.exec("UPDATE customers SET name = 'Bobby', rev = 2 WHERE id = 2")
        .await;
    wait_for(Duration::from_secs(20), "the changed row", || async {
        (sqs.count(&url).await == 4).then_some(())
    })
    .await;
    let mut seen: Vec<(String, String, String)> = sqs
        .drain(&url)
        .await
        .iter()
        .map(|m| {
            let body: Value = serde_json::from_str(m["Body"].as_str().unwrap()).unwrap();
            let attr = |k: &str| m["Attributes"][k].as_str().unwrap_or("").to_string();
            (
                body["id"].to_string(),
                attr("MessageGroupId"),
                attr("MessageDeduplicationId"),
            )
        })
        .collect();
    seen.sort();
    assert_eq!(
        seen,
        vec![
            ("1".to_string(), "1".to_string(), "1#1".to_string()),
            ("2".to_string(), "2".to_string(), "2#1".to_string()),
            ("2".to_string(), "2".to_string(), "2#2".to_string()),
            ("3".to_string(), "3".to_string(), "3#1".to_string()),
        ]
    );
    inst.stop().await;
    sqs.delete(&url).await;
}

/// A batch with one bad entry: the refused key is retried and then dropped (a strike per
/// refusal), the others are confirmed once and not sent again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sqs_batch_with_one_bad_entry_retries_only_that_key() {
    let root = need_db!();
    let sqs = Sqs::new(&need_sqs!());
    let db = Db::fresh(&root, "sqs_bad").await;
    let url = sqs
        .create(&format!("lwf_bad_{}.fifo", common::run_suffix()), true)
        .await;
    sqs_rule(
        &db,
        &sqs.target(&url),
        SQS_FIFO,
        "SELECT c.id AS _key, c.id, c.name, CONCAT(c.id, '#', c.rev) AS version FROM customers c WHERE c.id IN (:keys)",
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;
    // Row 4 has no revision: its version (the dedupe id) is NULL, so the queue refuses that
    // entry alone (SenderFault true).
    db.exec("INSERT INTO customers (id, name, rev) VALUES (1,'Ann',1),(2,'Bob',1),(3,'Cy',1),(4,'Di',NULL)")
        .await;
    wait_for(
        Duration::from_secs(20),
        "the three good messages",
        || async { (sqs.count(&url).await == 3).then_some(()) },
    )
    .await;
    wait_for(
        Duration::from_secs(60),
        "key 4 dropped after its strikes",
        || async {
            db.status("queue")
                .await
                .and_then(|s| s.3)
                .filter(|e| e.contains("key `4`"))
                .map(|_| ())
        },
    )
    .await;
    sleep_ms(1000).await;
    assert_eq!(sqs.count(&url).await, 3, "a confirmed key was sent again");
    let mut ids: Vec<i64> = sqs
        .drain(&url)
        .await
        .iter()
        .map(|m| {
            let body: Value = serde_json::from_str(m["Body"].as_str().unwrap()).unwrap();
            body["id"].as_i64().unwrap()
        })
        .collect();
    ids.sort();
    assert_eq!(ids, vec![1, 2, 3]);
    inst.stop().await;
    sqs.delete(&url).await;
}

/// The `once` reset step that purges the queue (`PurgeQueue`) loads and runs (the owner's
/// ruling of 2026-11-29; the WARN at load says what it costs): the messages the queue held
/// before the engine ever started — not only this rule's — are gone once the reset is done.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sqs_reset_once_purge_queue_step_empties_the_queue() {
    let root = need_db!();
    let sqs = Sqs::new(&need_sqs!());
    let db = Db::fresh(&root, "sqs_purge").await;
    let url = sqs
        .create(&format!("lwf_purge_{}", common::run_suffix()), false)
        .await;
    // Two messages that are nobody's rule's: the purge has to drop them too.
    for body in ["before-1", "before-2"] {
        sqs.call("SendMessage", json!({"QueueUrl": url, "MessageBody": body}))
            .await;
    }
    // `ApproximateNumberOfMessages` is the store's own lagging estimate: right after two sends it
    // can still answer 1 (CI job 142502375487 read exactly that). The precondition is waited for,
    // not asserted.
    wait_for(Duration::from_secs(20), "the two sent messages", || async {
        (sqs.count(&url).await == 2).then_some(())
    })
    .await;
    db.exec("CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(50), rev INT NULL)")
        .await;
    tables(&db).await;
    // `status = 200`: the answer check of the target, kept to the status because `PurgeQueue`
    // answers with an empty JSON object — a check on the body could match no message id.
    db.target(
        "purge",
        "sqs",
        &sqs.target(&url),
        Some("status = 200"),
        &sqs_creds(),
    )
    .await;
    let step_tpl = format!(
        "POST / HTTP/1.1\nX-Amz-Target: AmazonSQS.PurgeQueue\nContent-Type: application/x-amz-json-1.0\n\n{}",
        json!({"QueueUrl": url})
    );
    let steps = json!([{"once": true, "template": step_tpl}]).to_string();
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, batch_max_keys, selects, template, reset_steps, debounce_ms) \
         VALUES ('purge', 'purge', 'batch', 10, ?, ?, ?, 100)",
        (
            "SELECT c.id AS _key, c.id, c.name FROM customers c WHERE c.id IN (:keys)",
            SQS_STANDARD,
            steps,
        ),
    )
    .await;
    db.trigger("purge", "customers", Some("{{new.id}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;
    // The first-start reset runs the step: once the reset is done, the purge has happened.
    wait_for(Duration::from_secs(20), "the purge step", || async {
        db.status("purge")
            .await
            .filter(|s| s.2.starts_with("done"))
            .map(|_| ())
    })
    .await;
    // And the queue is really empty — on the store's own clock: the same estimate that lagged
    // behind the two sends can lag behind the purge too, so the 0 is waited for as well.
    wait_for(Duration::from_secs(20), "the queue emptied", || async {
        (sqs.count(&url).await == 0).then_some(())
    })
    .await;
    inst.stop().await;
    sqs.delete(&url).await;
}

// ---------------------------------------------------------------------------------------------
// `lambda` targets, against an in-process Invoke stand-in (`Mock` in tests/common). The stand-in
// answers the Invoke path with the status, `X-Amz-Function-Error` and body each test scripts, and
// records every request: its path, its SigV4 `Authorization` and its payload. No emulator: the
// behaviours under test (per-item retries, function errors, throttles, event mode) are answered
// by the Invoke API itself, and a function image is not needed. The payload is the template's
// body; the key's document is in `orders[i].doc`.

const LAMBDA_PAYLOAD: &str = r#"{"orders": [{{#each docs}}{"key": {{json key}}, "doc": {{json doc}}}{{#unless @last}}, {{/unless}}{{/each}}]}"#;
const LAMBDA_SELECTS: &str =
    "SELECT c.id AS _key, c.id, c.name FROM customers c WHERE c.id IN (:keys)";

fn lambda_creds() -> String {
    std::env::set_var("LWF_TEST_LAMBDA_AK", "lazywf");
    std::env::set_var("LWF_TEST_LAMBDA_SK", "lazywfsecret");
    json!({"access_key_ref": "env://LWF_TEST_LAMBDA_AK",
           "secret_key_ref": "env://LWF_TEST_LAMBDA_SK"})
    .to_string()
}

/// The invocations the stand-in received (its path is the function's Invoke path).
fn invokes(mock: &Mock) -> Vec<Req> {
    mock.requests()
        .into_iter()
        .filter(|r| {
            r.path
                .starts_with("/2015-03-31/functions/orders/invocations")
        })
        .collect()
}

/// The names of the customers an invocation carried.
fn names_in(r: &Req) -> Vec<String> {
    let v: Value = serde_json::from_str(&r.body).unwrap();
    v["orders"]
        .as_array()
        .unwrap()
        .iter()
        .map(|o| o["doc"]["name"].as_str().unwrap().to_string())
        .collect()
}

/// A customers table with the rule `fn` (fire per `fire_per`) that invokes `endpoint`.
async fn lambda_rule(db: &Db, endpoint: &str, fire_per: &str) {
    db.exec("CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(50), rev INT NULL)")
        .await;
    tables(db).await;
    db.target("fn", "lambda", endpoint, None, &lambda_creds())
        .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms) \
         VALUES ('fn', 'fn', ?, ?, ?, 100)",
        (fire_per, LAMBDA_SELECTS, LAMBDA_PAYLOAD),
    )
    .await;
    db.trigger("fn", "customers", Some("{{new.id}}"), None)
        .await;
}

/// Every key is invoked once with its document, signed for Lambda, on the function's qualifier.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lambda_invokes_every_key_with_its_document() {
    let root = need_db!();
    let mock = Mock::start().await;
    mock.respond(|_| (200, "{}".into()));
    let db = Db::fresh(&root, "lambda_every").await;
    let endpoint = format!("aws-lambda://us-east-1/orders:live?endpoint={}", mock.url());
    lambda_rule(&db, &endpoint, "key").await;
    let inst = Instance::ready(config(&db, &[])).await;
    db.exec("INSERT INTO customers (id, name, rev) VALUES (1,'Ann',1),(2,'Bob',1),(3,'Cy',1)")
        .await;
    wait_for(Duration::from_secs(30), "three invocations", || async {
        (invokes(&mock).len() >= 3).then_some(())
    })
    .await;
    sleep_ms(1000).await;
    let calls = invokes(&mock);
    assert_eq!(calls.len(), 3, "a key was invoked again");
    let mut names: Vec<String> = calls.iter().flat_map(names_in).collect();
    names.sort();
    assert_eq!(names, ["Ann", "Bob", "Cy"]);
    let r = &calls[0];
    assert_eq!(r.method, "POST");
    assert_eq!(
        r.path,
        "/2015-03-31/functions/orders/invocations?Qualifier=live"
    );
    assert_eq!(r.header("X-Amz-Invocation-Type"), Some("RequestResponse"));
    let auth = r.header("Authorization").expect("a signed request");
    assert!(
        auth.starts_with("AWS4-HMAC-SHA256 Credential=lazywf/"),
        "{auth}"
    );
    assert!(auth.contains("/us-east-1/lambda/aws4_request"), "{auth}");
    inst.stop().await;
}

/// A function error (`X-Amz-Function-Error`) on one key's invocation refuses that key: it is
/// retried, then dropped after its strikes; the other keys are confirmed once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lambda_function_error_is_a_refusal() {
    let root = need_db!();
    let mock = Mock::start().await;
    mock.respond(|r| {
        if r.body.contains("Bob") {
            (200, r#"{"errorMessage":"boom","errorType":"Error"}"#.into())
        } else {
            (200, "{}".into())
        }
    });
    mock.headers(|r| {
        if r.body.contains("Bob") {
            vec![("X-Amz-Function-Error".into(), "Unhandled".into())]
        } else {
            Vec::new()
        }
    });
    let db = Db::fresh(&root, "lambda_fail").await;
    let endpoint = format!("aws-lambda://us-east-1/orders?endpoint={}", mock.url());
    lambda_rule(&db, &endpoint, "key").await;
    let inst = Instance::ready(config(&db, &[])).await;
    db.exec("INSERT INTO customers (id, name, rev) VALUES (1,'Ann',1),(2,'Bob',1),(3,'Cy',1)")
        .await;
    wait_for(
        Duration::from_secs(60),
        "key 2 dropped after its strikes",
        || async {
            db.status("fn")
                .await
                .and_then(|s| s.3)
                .filter(|e| e.contains("key `2`"))
                .map(|_| ())
        },
    )
    .await;
    sleep_ms(1000).await;
    let calls = invokes(&mock);
    let count = |n: &str| calls.iter().filter(|r| names_in(r) == [n]).count();
    assert_eq!(count("Ann"), 1, "a confirmed key was invoked again");
    assert_eq!(count("Cy"), 1, "a confirmed key was invoked again");
    assert!(count("Bob") >= 2, "a function error was not retried");
    inst.stop().await;
}

/// A throttle (429 TooManyRequestsException) is transient: the keys are retried until accepted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lambda_throttle_is_retried() {
    let root = need_db!();
    let mock = Mock::start().await;
    let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let accepted = Arc::new(Mutex::new(Vec::<String>::new()));
    {
        let (attempts, accepted) = (attempts.clone(), accepted.clone());
        mock.respond(move |r| {
            if attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst) < 2 {
                return (429, r#"{"Type":"User","message":"Rate Exceeded."}"#.into());
            }
            accepted.lock().unwrap().extend(names_in(r));
            (200, "{}".into())
        });
    }
    let db = Db::fresh(&root, "lambda_throttle").await;
    let endpoint = format!("aws-lambda://us-east-1/orders?endpoint={}", mock.url());
    lambda_rule(&db, &endpoint, "key").await;
    let inst = Instance::ready(config(&db, &[])).await;
    db.exec("INSERT INTO customers (id, name, rev) VALUES (1,'Ann',1),(2,'Bob',1)")
        .await;
    wait_for(Duration::from_secs(60), "both keys accepted", || async {
        (accepted.lock().unwrap().len() == 2).then_some(())
    })
    .await;
    sleep_ms(1000).await;
    let mut names = accepted.lock().unwrap().clone();
    names.sort();
    assert_eq!(names, ["Ann", "Bob"], "a key was lost or sent twice");
    assert!(
        attempts.load(std::sync::atomic::Ordering::SeqCst) >= 4,
        "the throttled keys were not retried"
    );
    inst.stop().await;
}

/// One batch invocation: the function lists one key in `batchItemFailures`. Only that key
/// retries; the keys the answer does not list are confirmed once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lambda_partial_batch_retries_only_the_listed_key() {
    let root = need_db!();
    let mock = Mock::start().await;
    let failed_once = Arc::new(std::sync::atomic::AtomicBool::new(false));
    {
        let failed_once = failed_once.clone();
        mock.respond(move |r| {
            if r.body.contains("Bob")
                && !failed_once.swap(true, std::sync::atomic::Ordering::SeqCst)
            {
                return (
                    200,
                    r#"{"batchItemFailures":[{"itemIdentifier":"2"}]}"#.into(),
                );
            }
            (200, "{}".into())
        });
    }
    let db = Db::fresh(&root, "lambda_partial").await;
    let endpoint = format!("aws-lambda://us-east-1/orders?endpoint={}", mock.url());
    lambda_rule(&db, &endpoint, "batch").await;
    let inst = Instance::ready(config(&db, &[])).await;
    db.exec("INSERT INTO customers (id, name, rev) VALUES (1,'Ann',1),(2,'Bob',1),(3,'Cy',1)")
        .await;
    wait_for(
        Duration::from_secs(60),
        "Bob retried and accepted",
        || async {
            (invokes(&mock)
                .iter()
                .filter(|r| names_in(r).contains(&"Bob".to_string()))
                .count()
                >= 2)
                .then_some(())
        },
    )
    .await;
    sleep_ms(1000).await;
    let calls = invokes(&mock);
    let with = |n: &str| {
        calls
            .iter()
            .filter(|r| names_in(r).contains(&n.to_string()))
            .count()
    };
    assert_eq!(with("Ann"), 1, "a confirmed key was sent again");
    assert_eq!(with("Cy"), 1, "a confirmed key was sent again");
    assert_eq!(with("Bob"), 2, "only the listed key retries");
    let last = calls
        .iter()
        .rfind(|r| names_in(r).contains(&"Bob".to_string()))
        .unwrap();
    assert_eq!(names_in(last), ["Bob"], "the retry carried confirmed keys");
    inst.stop().await;
}

/// Event mode: one queued invocation per key, answered 202; nothing is sent again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lambda_event_mode_is_fire_and_forget() {
    let root = need_db!();
    let mock = Mock::start().await;
    mock.respond(|_| (202, String::new()));
    let db = Db::fresh(&root, "lambda_event").await;
    let endpoint = format!(
        "aws-lambda://us-east-1/orders?invocation=event&endpoint={}",
        mock.url()
    );
    lambda_rule(&db, &endpoint, "key").await;
    let inst = Instance::ready(config(&db, &[])).await;
    db.exec("INSERT INTO customers (id, name, rev) VALUES (1,'Ann',1),(2,'Bob',1)")
        .await;
    wait_for(Duration::from_secs(30), "two events", || async {
        (invokes(&mock).len() >= 2).then_some(())
    })
    .await;
    sleep_ms(1000).await;
    let calls = invokes(&mock);
    assert_eq!(calls.len(), 2, "an event was sent again");
    for r in &calls {
        assert_eq!(r.header("X-Amz-Invocation-Type"), Some("Event"));
        assert!(!r.path.contains("Qualifier"), "{}", r.path);
    }
    let mut names: Vec<String> = calls.iter().flat_map(names_in).collect();
    names.sort();
    assert_eq!(names, ["Ann", "Bob"]);
    assert!(
        db.status("fn").await.and_then(|s| s.3).is_none(),
        "an accepted event left an error"
    );
    inst.stop().await;
}

// `kinesis` targets, against kinesis-mock (`LAZYWF_TEST_KINESIS`, e.g. http://127.0.0.1:34562;
// the `kinesis` compose profile). The tests read the streams back through the same JSON API.
// A record's `Data` is the document (base64, `base64` in the template); a delete's is
// `{"op":"delete"}`. The key is the `PartitionKey`.

const KINESIS_PUT: &str = r#"POST / HTTP/1.1
X-Amz-Target: Kinesis_20131202.PutRecords
Content-Type: application/x-amz-json-1.1

{"StreamName": {{json endpoint.stream}}, "Records": [{{#each docs}}{"Data": "{{#if (eq op "delete")}}{{base64 '{"op":"delete"}'}}{{else}}{{base64 (json doc)}}{{/if}}", "PartitionKey": {{json key}}}{{#unless @last}}, {{/unless}}{{/each}}]}"#;

fn kinesis_root() -> Option<String> {
    common::queues::queue_endpoint("the kinesis tests", "LAZYWF_TEST_KINESIS")
}

macro_rules! need_kinesis {
    () => {
        match kinesis_root() {
            Some(u) => u,
            None => return,
        }
    };
}

/// The Kinesis JSON API of the store (kinesis-mock).
struct Kinesis {
    root: String,
    client: lazy_wire_fire::http::Client,
}

impl Kinesis {
    fn new(root: &str) -> Kinesis {
        Kinesis {
            root: root.to_string(),
            client: lazy_wire_fire::http::Client::new(
                lazy_wire_fire::http::BaseUrl::parse(root).unwrap(),
                &lazy_wire_fire::tls::TlsSpec::parse(None).unwrap(),
            )
            .unwrap(),
        }
    }

    async fn call(&self, action: &str, body: Value) -> Value {
        let mut req = lazy_wire_fire::http::RawRequest {
            method: "POST".into(),
            target: "/".into(),
            headers: Vec::new(),
            body: body.to_string().into_bytes(),
        };
        req.set_header("Host", self.root.trim_start_matches("http://").to_string());
        req.set_header("Content-Type", "application/x-amz-json-1.1".into());
        req.set_header("X-Amz-Target", format!("Kinesis_20131202.{action}"));
        // kinesis-mock wants a SigV4-shaped Authorization and a date; it does not check the
        // signature. The test reads the streams back, it does not sign them for AWS.
        req.set_header("X-Amz-Date", "20260101T000000Z".into());
        req.set_header(
            "Authorization",
            "AWS4-HMAC-SHA256 Credential=lazywf/20260101/us-east-1/kinesis/aws4_request, SignedHeaders=host;x-amz-date, Signature=00".into(),
        );
        let resp = self
            .client
            .send(&req, Duration::from_secs(5))
            .await
            .unwrap();
        assert!(
            resp.status == 200,
            "{action}: {} {}",
            resp.status,
            resp.body_snippet()
        );
        if resp.body.is_empty() {
            // CreateStream answers 200 with no body.
            return Value::Null;
        }
        serde_json::from_slice(&resp.body).unwrap()
    }

    /// Creates the stream and waits until it is ACTIVE: kinesis-mock answers
    /// ResourceInUseException ("the stream is not currently ACTIVE") to puts and reads while
    /// a new stream is still CREATING.
    async fn create_stream(&self, name: &str) {
        self.call("CreateStream", json!({"StreamName": name, "ShardCount": 1}))
            .await;
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            let got = self
                .call("DescribeStreamSummary", json!({"StreamName": name}))
                .await;
            let status = got["StreamDescriptionSummary"]["StreamStatus"]
                .as_str()
                .unwrap_or("(no status)")
                .to_string();
            if status == "ACTIVE" {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "stream {name} is still {status} after 30 s"
            );
            sleep_ms(200).await;
        }
    }

    /// Deletes the stream. A test calls it after its last assert, like `Sqs::delete`. Unlike
    /// `call` this accepts any 2xx: AWS answers `DeleteStream` with a 202 and kinesis-mock
    /// follows it, and an empty body would fail the JSON parse `call` does.
    async fn delete_stream(&self, name: &str) {
        let mut req = lazy_wire_fire::http::RawRequest {
            method: "POST".into(),
            target: "/".into(),
            headers: Vec::new(),
            body: json!({"StreamName": name}).to_string().into_bytes(),
        };
        req.set_header("Host", self.root.trim_start_matches("http://").to_string());
        req.set_header("Content-Type", "application/x-amz-json-1.1".into());
        req.set_header("X-Amz-Target", "Kinesis_20131202.DeleteStream".into());
        req.set_header("X-Amz-Date", "20260101T000000Z".into());
        req.set_header(
            "Authorization",
            "AWS4-HMAC-SHA256 Credential=lazywf/20260101/us-east-1/kinesis/aws4_request, SignedHeaders=host;x-amz-date, Signature=00".into(),
        );
        let resp = self
            .client
            .send(&req, Duration::from_secs(5))
            .await
            .unwrap();
        assert!(
            (200..300).contains(&resp.status),
            "DeleteStream: {} {}",
            resp.status,
            resp.body_snippet()
        );
    }

    /// True once the store no longer knows the stream: `DescribeStreamSummary` answers
    /// `ResourceNotFoundException` once a delete settled (kinesis-mock follows AWS here).
    /// `call` cannot ask: its 200 assert would panic on the not-found answer.
    async fn stream_gone(&self, name: &str) -> bool {
        let mut req = lazy_wire_fire::http::RawRequest {
            method: "POST".into(),
            target: "/".into(),
            headers: Vec::new(),
            body: json!({"StreamName": name}).to_string().into_bytes(),
        };
        req.set_header("Host", self.root.trim_start_matches("http://").to_string());
        req.set_header("Content-Type", "application/x-amz-json-1.1".into());
        req.set_header(
            "X-Amz-Target",
            "Kinesis_20131202.DescribeStreamSummary".into(),
        );
        req.set_header("X-Amz-Date", "20260101T000000Z".into());
        req.set_header(
            "Authorization",
            "AWS4-HMAC-SHA256 Credential=lazywf/20260101/us-east-1/kinesis/aws4_request, SignedHeaders=host;x-amz-date, Signature=00".into(),
        );
        let resp = self
            .client
            .send(&req, Duration::from_secs(5))
            .await
            .unwrap();
        if resp.status == 200 {
            // kinesis-mock may linger in `DELETING` before the store forgets the stream; that
            // state is itself proof the delete ran — nothing else deletes a stream here.
            return resp.body_snippet().contains("\"DELETING\"");
        }
        assert!(
            resp.status == 400 && resp.body_snippet().contains("ResourceNotFoundException"),
            "DescribeStreamSummary({name}): {} {}",
            resp.status,
            resp.body_snippet()
        );
        true
    }

    /// Every record of the stream, shard by shard, in the order they were put: the partition
    /// key and the decoded `Data`.
    async fn records(&self, stream: &str) -> Vec<(String, Vec<u8>)> {
        use base64::Engine as _;
        let shards = self.call("ListShards", json!({"StreamName": stream})).await;
        let mut out = Vec::new();
        for shard in shards["Shards"].as_array().cloned().unwrap_or_default() {
            let shard_id = shard["ShardId"].as_str().unwrap().to_string();
            let it = self
                .call(
                    "GetShardIterator",
                    json!({"StreamName": stream, "ShardId": shard_id,
                           "ShardIteratorType": "TRIM_HORIZON"}),
                )
                .await;
            let mut iterator = it["ShardIterator"].as_str().unwrap().to_string();
            loop {
                let got = self
                    .call(
                        "GetRecords",
                        json!({"ShardIterator": iterator, "Limit": 1000}),
                    )
                    .await;
                let recs = got["Records"].as_array().cloned().unwrap_or_default();
                if recs.is_empty() {
                    break;
                }
                for r in recs {
                    let key = r["PartitionKey"].as_str().unwrap().to_string();
                    let data = base64::engine::general_purpose::STANDARD
                        .decode(r["Data"].as_str().unwrap())
                        .unwrap();
                    out.push((key, data));
                }
                iterator = got["NextShardIterator"].as_str().unwrap().to_string();
            }
        }
        out
    }
}

fn kinesis_creds() -> String {
    std::env::set_var("LWF_TEST_KINESIS_AK", "lazywf");
    std::env::set_var("LWF_TEST_KINESIS_SK", "lazywfsecret");
    json!({"access_key_ref": "env://LWF_TEST_KINESIS_AK",
           "secret_key_ref": "env://LWF_TEST_KINESIS_SK"})
    .to_string()
}

/// A customers table, and the rule `rule` that puts each changed row to `stream` (one PutRecords
/// per flush, `PartitionKey` = the row's key). The target's endpoint names the stream and the
/// region, and sends to the store at `endpoint`. `expect` is the target's answer check, run per
/// record with that record as `body`.
///
/// The rule, target and trigger all take `rule` as their name: a test that reads a WARN line of
/// its own — the `undelivered` line of §"the verdict of one record" carries `rule` and no schema —
/// passes a name no other test in this file uses, and finds its own line and only that one.
async fn kinesis_rule(
    db: &Db,
    rule: &str,
    endpoint: &str,
    stream: &str,
    selects: &str,
    expect: Option<&str>,
) {
    db.exec("CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(50), active TINYINT NOT NULL DEFAULT 1)")
        .await;
    tables(db).await;
    db.target(
        rule,
        "kinesis",
        &format!("aws-kinesis://us-east-1/{stream}?endpoint={endpoint}"),
        expect,
        &kinesis_creds(),
    )
    .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, batch_max_keys, selects, template, debounce_ms) \
         VALUES (?, ?, 'batch', 500, ?, ?, 100)",
        (rule, rule, selects, KINESIS_PUT),
    )
    .await;
    db.trigger(rule, "customers", Some("{{new.id}}"), None)
        .await;
}

/// Every changed key arrives once, as a record: `PartitionKey` = the key, `Data` = the document.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kinesis_every_changed_key_arrives_as_a_record() {
    let root = need_db!();
    let endpoint = need_kinesis!();
    let kin = Kinesis::new(&endpoint);
    let stream = format!("lwf_kin_every_{}", common::run_suffix());
    kin.create_stream(&stream).await;
    let db = Db::fresh(&root, "kin_every").await;
    kinesis_rule(
        &db,
        "stream",
        &endpoint,
        &stream,
        "SELECT c.id AS _key, c.id, c.name FROM customers c WHERE c.id IN (:keys)",
        Some("JSON_EXTRACT(body, '$.SequenceNumber') IS NOT NULL"),
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;
    db.exec(
        "INSERT INTO customers (id, name) VALUES (1,'Ann'),(2,'Bob'),(3,'Cy'),(4,'Di'),(5,'Ed')",
    )
    .await;
    wait_for(Duration::from_secs(20), "five records", || async {
        (kin.records(&stream).await.len() == 5).then_some(())
    })
    .await;
    sleep_ms(2000).await;
    let mut recs = kin.records(&stream).await;
    assert_eq!(recs.len(), 5, "a key was sent twice");
    recs.sort_by(|a, b| a.0.cmp(&b.0));
    let names = ["Ann", "Bob", "Cy", "Di", "Ed"];
    for (i, (key, data)) in recs.iter().enumerate() {
        assert_eq!(
            key,
            &(i + 1).to_string(),
            "the partition key is the row key"
        );
        let doc: Value = serde_json::from_slice(data).unwrap();
        assert_eq!(doc, json!({"id": i + 1, "name": names[i]}), "the document");
    }
    inst.stop().await;
    kin.delete_stream(&stream).await;
}

/// A deleted row arrives as `op` delete (`{"op":"delete"}`), under its key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kinesis_delete_arrives_as_op_delete() {
    let root = need_db!();
    let endpoint = need_kinesis!();
    let kin = Kinesis::new(&endpoint);
    let stream = format!("lwf_kin_delete_{}", common::run_suffix());
    kin.create_stream(&stream).await;
    let db = Db::fresh(&root, "kin_delete").await;
    kinesis_rule(
        &db,
        "stream",
        &endpoint,
        &stream,
        "SELECT c.id AS _key, c.id, c.name, IF(c.active, NULL, 'delete') AS _op FROM customers c WHERE c.id IN (:keys)",
        Some("JSON_EXTRACT(body, '$.SequenceNumber') IS NOT NULL"),
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;
    db.exec("INSERT INTO customers (id, name) VALUES (1,'Ann'),(2,'Bob')")
        .await;
    wait_for(Duration::from_secs(20), "two records", || async {
        (kin.records(&stream).await.len() == 2).then_some(())
    })
    .await;
    db.exec("UPDATE customers SET active = 0 WHERE id = 2")
        .await;
    wait_for(Duration::from_secs(20), "the delete record", || async {
        (kin.records(&stream).await.len() == 3).then_some(())
    })
    .await;
    sleep_ms(2000).await;
    let recs = kin.records(&stream).await;
    assert_eq!(recs.len(), 3, "a key was sent twice");
    let deletes: Vec<&(String, Vec<u8>)> = recs
        .iter()
        .filter(|(_, d)| d.as_slice() == br#"{"op":"delete"}"#)
        .collect();
    assert_eq!(deletes.len(), 1, "one delete record");
    assert_eq!(deletes[0].0, "2", "the delete carries the row's key");
    // The live row is still an upsert with its document.
    let upserts: Vec<&(String, Vec<u8>)> = recs
        .iter()
        .filter(|(_, d)| d.as_slice() != br#"{"op":"delete"}"#)
        .collect();
    assert_eq!(upserts.len(), 2);
    assert!(upserts.iter().all(|(k, _)| k == "1" || k == "2"));
    inst.stop().await;
    kin.delete_stream(&stream).await;
}

/// The `once` reset step that deletes the stream (`DeleteStream`) loads and runs (the owner's
/// ruling of 2026-11-29; the WARN at load says what it costs): on kinesis-mock the stream is
/// gone once the reset is done. The run-suffixed name is what keeps a failed run's leftover
/// from breaking the next one, as for every store resource here.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kinesis_reset_once_delete_stream_step_removes_the_stream() {
    let root = need_db!();
    let endpoint = need_kinesis!();
    let kin = Kinesis::new(&endpoint);
    let stream = format!("lwf_kin_purge_{}", common::run_suffix());
    kin.create_stream(&stream).await;
    let db = Db::fresh(&root, "kin_purge").await;
    db.exec("CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(50), active TINYINT NOT NULL DEFAULT 1)")
        .await;
    tables(&db).await;
    // `status IN (200, 202)`: AWS answers `DeleteStream` with a 202 and no body (kinesis-mock
    // follows it), so the target's answer check is kept to the status alone.
    db.target(
        "purge",
        "kinesis",
        &format!("aws-kinesis://us-east-1/{stream}?endpoint={endpoint}"),
        Some("status IN (200, 202)"),
        &kinesis_creds(),
    )
    .await;
    let step_tpl = format!(
        "POST / HTTP/1.1\nX-Amz-Target: Kinesis_20131202.DeleteStream\nContent-Type: application/x-amz-json-1.1\n\n{}",
        json!({"StreamName": stream})
    );
    let steps = json!([{"once": true, "template": step_tpl}]).to_string();
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, batch_max_keys, selects, template, reset_steps, debounce_ms) \
         VALUES ('purge', 'purge', 'batch', 500, ?, ?, ?, 100)",
        (
            "SELECT c.id AS _key, c.id, c.name FROM customers c WHERE c.id IN (:keys)",
            KINESIS_PUT,
            steps,
        ),
    )
    .await;
    db.trigger("purge", "customers", Some("{{new.id}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;
    // The first-start reset runs the step.
    wait_for(Duration::from_secs(20), "the delete step", || async {
        db.status("purge")
            .await
            .filter(|s| s.2.starts_with("done"))
            .map(|_| ())
    })
    .await;
    // And it really ran: the store no longer knows the stream. There is nothing to clean up
    // after the test — the step deleted the stream itself.
    wait_for(Duration::from_secs(30), "the stream gone", || async {
        kin.stream_gone(&stream).await.then_some(())
    })
    .await;
    inst.stop().await;
}

// ——— the verdict of one record of a `PutRecords` answer ————————————————————————————
//
// A `PutRecords` answer speaks by position, and the kind turns each position into that record's
// own verdict. The store stand-in here (the same in-process `Mock` the `lambda` section uses)
// answers a request record by record, so each key of a batch gets the answer the test scripts
// for it — and the assertions are about the keys, one by one: what the answer said about *that*
// record, and what the engine then did with *that* key. An answer that names a record refuses
// that record; an answer that says nothing about it — a short `Records` array, a code that means
// "not now", an `expect` the database cannot be asked about — never refuses anything.

/// The records of a `PutRecords` request the stand-in saw, in the order they went out.
fn kin_records(r: &Req) -> Vec<(String, String)> {
    let v: Value = serde_json::from_str(&r.body).expect("a PutRecords body");
    v["Records"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .iter()
        .map(|x| {
            (
                x["PartitionKey"].as_str().unwrap_or("").to_string(),
                x["Data"].as_str().unwrap_or("").to_string(),
            )
        })
        .collect()
}

/// Every key of every `PutRecords` request the stand-in saw, in request order.
fn kin_calls(mock: &Mock) -> Vec<Vec<String>> {
    mock.requests()
        .iter()
        .map(|r| kin_records(r).into_iter().map(|(k, _)| k).collect())
        .collect()
}

/// How many requests carried `key`.
fn kin_sends(calls: &[Vec<String>], key: &str) -> usize {
    calls.iter().filter(|c| c.iter().any(|k| k == key)).count()
}

/// The stored answer of a record: `SequenceNumber` there, so the target's `expect` finds it.
fn kin_stored(data: &str) -> Value {
    json!({"SequenceNumber": "1", "Data": data})
}

/// `expect` of these tests: a record counts as sent only when the answer gave it a sequence
/// number, checked per record with that record as `body`.
const KIN_EXPECT: &str = "JSON_EXTRACT(body, '$.SequenceNumber') IS NOT NULL";

/// `expect` of the unjudgeable test. It stores a record whose answer carries a sequence number
/// AND whose own `breaks` field does not ask the database for something it cannot answer: for key
/// 2 the answer carries `breaks: "yes"`, and the check then asks for a column that is not one
/// value, which the SERVER refuses — MySQL and MariaDB both answer `Subquery returns more than 1
/// row`. So the check is unanswerable for THAT record and for no other (the record is `body`
/// here), and the reason is the database's own words, not an answer of "no". A malformed `REGEXP`
/// pattern would look like a cleaner way to ask for this and is NOT portable: MySQL refuses `(`
/// outright, MariaDB refuses it too when the pattern arrives as text but answers "no match" when
/// the driver binds the row's JSON as bytes, which is how the engine sends it. An invalid JSON
/// path is worse: MariaDB answers it as NULL. `IFNULL(…, 1)` keeps the load-time check of the
/// sample row (no `breaks` field) answerable — falsy, which is fine, but not an error.
const KIN_BAD_EXPECT: &str = "JSON_EXTRACT(body, '$.SequenceNumber') IS NOT NULL \
     AND IFNULL((SELECT x FROM (SELECT 1 AS x UNION ALL SELECT 2) d \
                 WHERE JSON_UNQUOTE(JSON_EXTRACT(body, '$.breaks')) = 'yes'), 1) = 1";

/// A record the answer stored but will not vouch for (no `SequenceNumber`): `expect` speaks
/// about that record and refuses it alone, while its neighbours of the same batch are confirmed
/// and never sent again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kinesis_a_stored_record_expect_will_not_have_is_refused_alone() {
    let root = need_db!();
    let mock = Mock::start().await;
    mock.respond(|r| {
        let out: Vec<Value> = kin_records(r)
            .iter()
            .map(|(k, d)| {
                if k == "2" {
                    // Stored, but the answer gives nothing `expect` may check: the record's own
                    // verdict is "not confirmed", and only the database says so.
                    json!({"Data": d})
                } else {
                    kin_stored(d)
                }
            })
            .collect();
        (200, json!({"Records": out}).to_string())
    });
    let db = Db::fresh(&root, "kin_expect").await;
    kinesis_rule(
        &db,
        "kin_expect",
        &mock.url(),
        "lwf_kin_expect",
        "SELECT c.id AS _key, c.id, c.name FROM customers c WHERE c.id IN (:keys)",
        Some(KIN_EXPECT),
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;
    let start = binlog_end(&db).await;
    db.exec("INSERT INTO customers (id, name) VALUES (1,'Ann'),(2,'Bob'),(3,'Cy')")
        .await;
    let err = wait_for(
        Duration::from_secs(90),
        "key 2 refused by `expect` and dropped",
        || async {
            let (f, p, _, last) = db.status("kin_expect").await?;
            let last = last?;
            (last.contains("key `2` refused 5 times, dropped") && (f, p) >= start).then_some(last)
        },
    )
    .await;
    // What the answer decided, in the engine's own words: the record's place in the batch, the
    // status, and that it was `expect` that would not have it.
    assert!(err.contains("record 0: status 200"), "{err}");
    assert!(err.contains("`expect` not met"), "{err}");
    assert!(err.contains(KIN_EXPECT), "{err}");
    let calls = kin_calls(&mock);
    assert_eq!(
        kin_sends(&calls, "2"),
        5,
        "refused once per attempt: {calls:?}"
    );
    assert_eq!(
        kin_sends(&calls, "1"),
        1,
        "a confirmed neighbour resent: {calls:?}"
    );
    assert_eq!(
        kin_sends(&calls, "3"),
        1,
        "a confirmed neighbour resent: {calls:?}"
    );
    assert!(
        calls[0].join(",") == "1,2,3",
        "the first flush carried the batch: {calls:?}"
    );
    for c in &calls[1..] {
        assert_eq!(
            c,
            &vec!["2".to_string()],
            "a retry carried a confirmed key: {calls:?}"
        );
    }
    // The key was given up for the reason the answer gave, in the log line that says so. That
    // line carries no schema, so this test's rule name is what attributes it (see `warn_lines`).
    let dropped = warn_lines(&[
        "undelivered",
        "rule=kin_expect",
        "key=2",
        "`expect` not met",
        KIN_EXPECT,
    ]);
    assert_eq!(
        dropped.len(),
        1,
        "the `expect` refusal is not in the log: {dropped:?}"
    );
    assert!(dropped[0].contains("strikes=5"), "{:?}", dropped[0]);
    inst.stop().await;
}

/// A record the answer refuses by its own code, while its neighbours go through: the code is
/// about that record, so only that key is struck and dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kinesis_an_error_code_answer_refuses_only_the_record_it_names() {
    let root = need_db!();
    let mock = Mock::start().await;
    mock.respond(|r| {
        let out: Vec<Value> = kin_records(r)
            .iter()
            .map(|(k, d)| {
                if k == "2" {
                    json!({"ErrorCode": "ValidationException",
                           "ErrorMessage": "the record is too big"})
                } else {
                    kin_stored(d)
                }
            })
            .collect();
        (200, json!({"Records": out}).to_string())
    });
    let db = Db::fresh(&root, "kin_code").await;
    kinesis_rule(
        &db,
        "kin_code",
        &mock.url(),
        "lwf_kin_code",
        "SELECT c.id AS _key, c.id, c.name FROM customers c WHERE c.id IN (:keys)",
        Some(KIN_EXPECT),
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;
    let start = binlog_end(&db).await;
    db.exec("INSERT INTO customers (id, name) VALUES (1,'Ann'),(2,'Bob'),(3,'Cy')")
        .await;
    let err = wait_for(
        Duration::from_secs(90),
        "key 2 refused by its error code and dropped",
        || async {
            let (f, p, _, last) = db.status("kin_code").await?;
            let last = last?;
            (last.contains("key `2` refused 5 times, dropped") && (f, p) >= start).then_some(last)
        },
    )
    .await;
    // The answer's own code and message, with the record's position in the batch it died in —
    // by the fifth attempt only that record is left, so it is position 0.
    assert!(
        err.contains("record 0: ValidationException: the record is too big"),
        "{err}"
    );
    let calls = kin_calls(&mock);
    assert_eq!(
        kin_sends(&calls, "2"),
        5,
        "refused once per attempt: {calls:?}"
    );
    assert_eq!(
        kin_sends(&calls, "1"),
        1,
        "a confirmed neighbour resent: {calls:?}"
    );
    assert_eq!(
        kin_sends(&calls, "3"),
        1,
        "a confirmed neighbour resent: {calls:?}"
    );
    // The reason the answer gave for THAT record is what the key was given up for, in the line
    // that says so; the rule name attributes it (that line carries no schema).
    let dropped = warn_lines(&[
        "undelivered",
        "rule=kin_code",
        "key=2",
        "ValidationException",
        "the record is too big",
    ]);
    assert_eq!(dropped.len(), 1, "the code is not in the log: {dropped:?}");
    assert!(dropped[0].contains("strikes=5"), "{:?}", dropped[0]);
    inst.stop().await;
}

/// A record the answer does not mention at all — a `Records` array short of the batch — is not a
/// refusal: the record is not known to be in, so the key waits and is sent again, and the store
/// gets it once the answer covers it. Nothing is dropped and no key is lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kinesis_a_record_the_answer_omits_is_sent_again_and_lands() {
    let root = need_db!();
    let mock = Mock::start().await;
    let short_once = Arc::new(std::sync::atomic::AtomicBool::new(true));
    {
        let short_once = short_once.clone();
        mock.respond(move |r| {
            let recs = kin_records(r);
            let mut out: Vec<Value> = recs.iter().map(|(_, d)| kin_stored(d)).collect();
            // The first answer is one record short: the last position of the batch is left with
            // no answer at all, which says nothing about whether that record went in. `swap`
            // hands back the `true` of the first request only, so exactly one answer is short.
            if out.len() > 1 && short_once.swap(false, std::sync::atomic::Ordering::SeqCst) {
                out.pop();
            }
            (200, json!({"Records": out}).to_string())
        });
    }
    let db = Db::fresh(&root, "kin_short").await;
    kinesis_rule(
        &db,
        "kin_short",
        &mock.url(),
        "lwf_kin_short",
        "SELECT c.id AS _key, c.id, c.name FROM customers c WHERE c.id IN (:keys)",
        Some(KIN_EXPECT),
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;
    let start = binlog_end(&db).await;
    db.exec("INSERT INTO customers (id, name) VALUES (1,'Ann'),(2,'Bob'),(3,'Cy')")
        .await;
    // Every key lands: the position the short answer left unanswered comes back once more.
    wait_for(
        Duration::from_secs(90),
        "the unasked key sent again",
        || async {
            let sent: usize = kin_calls(&mock).iter().map(|c| c.len()).sum();
            (sent >= 4).then_some(())
        },
    )
    .await;
    // No sleep in front of the call log: the wait above saw the fourth send, so both calls the
    // assertions below read are already in it.
    let calls = kin_calls(&mock);
    let first = &calls[0];
    assert_eq!(first.len(), 3, "one batch of three: {calls:?}");
    let unanswered = first.last().expect("a last record").clone();
    assert_eq!(
        kin_sends(&calls, &unanswered),
        2,
        "the record the answer omitted is sent exactly again: {calls:?}"
    );
    for k in first.iter().take(first.len() - 1) {
        assert_eq!(kin_sends(&calls, k), 1, "an answered key resent: {calls:?}");
    }
    assert!(
        calls.len() == 2 && calls[1] == vec![unanswered.clone()],
        "the retry carried only the unanswered key: {calls:?}"
    );
    // The row's verdict on the short answer, waited for rather than slept past: `last_error` reaches
    // the table on the status cadence with the position beside it (the same race the fake-broker
    // tests of 2026-12-05 lost, read here on a mock instead of a fake broker).
    let (f, p, _, _) = wait_rule_verdict(&db, "kin_short", "no answer").await;
    assert!(
        (f.clone(), p) >= start,
        "the position did not move on: {f}:{p}"
    );
    // Nothing was given up for a key the answer said nothing about: no `undelivered` line of this
    // rule at all (the rule name attributes a line that carries no schema).
    let dropped = warn_lines(&["undelivered", "rule=kin_short"]);
    assert!(
        dropped.is_empty(),
        "a short answer dropped a key: {dropped:?}"
    );
    inst.stop().await;
}

/// An `expect` the database cannot answer for one record is not that record's refusal either:
/// the whole call fails as a wait, the message says which record the check died on, and every
/// key of the batch — the ones the answer had confirmed included — goes out again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kinesis_a_record_whose_expect_cannot_be_judged_waits_for_the_whole_batch() {
    let root = need_db!();
    let mock = Mock::start().await;
    // `breaks` is the field that makes the check unanswerable: key 2's record carries `yes`, which
    // turns the check into a question the database itself refuses (see `KIN_BAD_EXPECT`).
    mock.respond(|r| {
        let out: Vec<Value> = kin_records(r)
            .iter()
            .map(|(k, d)| {
                let mut rec = json!({"SequenceNumber": "1", "Data": d});
                if k == "2" {
                    rec["breaks"] = json!("yes");
                }
                rec
            })
            .collect();
        (200, json!({"Records": out}).to_string())
    });
    let db = Db::fresh(&root, "kin_bad_expect").await;
    kinesis_rule(
        &db,
        "kin_bad_expect",
        &mock.url(),
        "lwf_kin_bad_expect",
        "SELECT c.id AS _key, c.id, c.name FROM customers c WHERE c.id IN (:keys)",
        Some(KIN_BAD_EXPECT),
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;
    db.exec("INSERT INTO customers (id, name) VALUES (1,'Ann'),(2,'Bob'),(3,'Cy')")
        .await;
    // The batch fails as a wait, and the message names the record the check died on. A refusal
    // reads differently ("record 1: status 200, `expect` not met (…)"), so the predicate asks for
    // the wording of a check that DIED — otherwise a wrong premise would let the key be refused
    // and dropped here, and only the assertions below would notice.
    let err = wait_for(
        Duration::from_secs(90),
        "the unjudgeable record fails the batch",
        || async {
            let last = db.status("kin_bad_expect").await?.3?;
            (last.contains("record 1 of") && last.contains("evaluating `expect`")).then_some(last)
        },
    )
    .await;
    // Which record of the batch, at which endpoint, and the check that died — the SQL as `short()`
    // keeps it (120 characters of it). The REASON is the database's own words (`Subquery returns
    // more than 1 row` on both servers), so it is not asserted here; it is printed with a failure.
    assert!(err.contains("record 1 of"), "{err}");
    assert!(err.contains(&mock.url()), "{err}");
    assert!(err.contains("evaluating `expect`"), "{err}");
    assert!(
        err.contains("IFNULL((SELECT x FROM (SELECT 1 AS x UNION ALL SELECT 2)"),
        "{err}"
    );
    assert!(
        !err.contains("`expect` not met"),
        "an unjudgeable check was read as that record's refusal: {err}"
    );
    // Nothing was refused: no key struck, no key dropped, and a key the answer had confirmed
    // goes out again — an unknown answer cannot confirm anything.
    let dropped = warn_lines(&["undelivered", "rule=kin_bad_expect"]);
    assert!(
        dropped.is_empty(),
        "an unjudgeable answer dropped a key: {dropped:?}"
    );
    wait_for(
        Duration::from_secs(60),
        "the whole batch sent again",
        || async {
            let calls = kin_calls(&mock);
            (calls.len() >= 2 && calls[1].len() == 3).then_some(())
        },
    )
    .await;
    inst.stop().await;
}

/// Two endpoints of one target disagree about a key: `refuser` refuses key 2 (400) while
/// `flaky` is unavailable for it (503). Key 1 shares its batch. A transient failure on any
/// endpoint means the action may pass later, so key 2 must not collect strikes (and be dropped)
/// while `flaky` is still unavailable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn transient_on_one_endpoint_is_not_a_refusal() {
    let root = need_db!();
    let db = Db::fresh(&root, "mixed").await;
    shop(&db).await;
    let refuser = Mock::start().await;
    refuser.respond(|r| {
        if r.body.contains('2') {
            (400, "refused".into())
        } else {
            (200, "{}".into())
        }
    });
    let flaky = Mock::start().await;
    flaky.respond(|r| {
        if r.body.contains('2') {
            (503, "unavailable".into())
        } else {
            (200, "{}".into())
        }
    });
    db.target(
        "both",
        "http",
        &format!("{}, {}", refuser.url(), flaky.url()),
        None,
        "{}",
    )
    .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES ('m', 'both', 'POST /m HTTP/1.1\n\n{{join keys \",\"}}', 100)",
        (),
    )
    .await;
    db.trigger("m", "orders", Some("{{new.id}}"), None).await;
    let inst = Instance::ready(config(&db, &[])).await;
    db.exec("INSERT INTO orders VALUES (1, 1, 'n', 1), (2, 1, 'n', 1)")
        .await;
    // Ten attempts at key 2 (a key that gets five strikes is dropped after the sixth).
    let dropped = wait_for(Duration::from_secs(30), "key 2 attempts", || async {
        let (_, _, _, err) = db.status("m").await?;
        if err.as_deref().is_some_and(|e| e.contains("dropped")) {
            return Some(true);
        }
        (flaky
            .requests()
            .iter()
            .filter(|r| r.body.contains('2'))
            .count()
            >= 10)
            .then_some(false)
    })
    .await;
    let (_, _, _, err) = db.status("m").await.unwrap();
    assert!(
        !dropped,
        "key 2 was dropped while `flaky` was unavailable: {err:?}"
    );
    inst.stop().await;
}

/// An endpoint whose first request is held until `open` is called and then answered 503 (the
/// flush that sent it fails); every other request is answered 200 at once. `arrived` and
/// `confirmed` record the keys of the requests received and of those answered 200.
struct Gate {
    url: String,
    open_tx: watch::Sender<bool>,
    arrived: Arc<Mutex<Vec<String>>>,
    confirmed: Arc<Mutex<Vec<String>>>,
}

impl Gate {
    async fn start() -> Gate {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let (open_tx, open_rx) = watch::channel(false);
        let arrived = Arc::new(Mutex::new(Vec::new()));
        let confirmed = Arc::new(Mutex::new(Vec::new()));
        let (arrived2, confirmed2) = (arrived.clone(), confirmed.clone());
        tokio::spawn(async move {
            let mut first = true;
            loop {
                let Ok((mut s, _)) = listener.accept().await else {
                    return;
                };
                let hold = std::mem::replace(&mut first, false);
                let (mut open, arrived, confirmed) =
                    (open_rx.clone(), arrived2.clone(), confirmed2.clone());
                tokio::spawn(async move {
                    let mut buf: Vec<u8> = Vec::new();
                    let head_end = loop {
                        if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break i + 4;
                        }
                        let mut chunk = [0u8; 8192];
                        match s.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&chunk[..n]),
                        }
                    };
                    let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
                    let len: usize = head
                        .lines()
                        .find_map(|l| {
                            let (k, v) = l.split_once(':')?;
                            k.eq_ignore_ascii_case("content-length")
                                .then(|| v.trim().parse().ok())?
                        })
                        .unwrap_or(0);
                    while buf.len() < head_end + len {
                        let mut chunk = [0u8; 8192];
                        match s.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&chunk[..n]),
                        }
                    }
                    let body = String::from_utf8_lossy(&buf[head_end..head_end + len]).to_string();
                    arrived.lock().unwrap().push(body.clone());
                    let status = if hold {
                        while !*open.borrow() {
                            if open.changed().await.is_err() {
                                return;
                            }
                        }
                        503
                    } else {
                        200
                    };
                    if status == 200 {
                        confirmed.lock().unwrap().push(body);
                    }
                    let resp = format!(
                        "HTTP/1.1 {status} X\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}"
                    );
                    let _ = s.write_all(resp.as_bytes()).await;
                });
            }
        });
        Gate {
            url,
            open_tx,
            arrived,
            confirmed,
        }
    }

    fn open(&self) {
        self.open_tx.send(true).unwrap();
    }

    /// The keys of the requests with the given record (comma-separated bodies), as a set.
    fn keys(record: &Mutex<Vec<String>>) -> std::collections::BTreeSet<String> {
        record
            .lock()
            .unwrap()
            .iter()
            .flat_map(|b| b.split(',').map(String::from).collect::<Vec<_>>())
            .collect()
    }
}

/// A rule removed while its flush waits on the target, and added back (with its reset steps)
/// before the target answers: every key of the table still reaches the target. The old flush
/// fails once released, and its result is discarded; the re-added rule covers the keys.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removed_and_added_back_mid_flush_loses_no_key() {
    let root = need_db!();
    let db = Db::fresh(&root, "readd").await;
    shop(&db).await;
    let gate = Gate::start().await;
    db.target("slow", "http", &gate.url, None, "{}").await;
    let steps = json!([{"for_each": "snapshot"}]).to_string();
    let add = "INSERT INTO lazy_wire_fire_rule (name, target, template, snapshot_keys_sql, reset_steps, debounce_ms) \
               VALUES ('o', 'slow', 'POST /o HTTP/1.1\n\n{{join keys \",\"}}', 'SELECT id AS _key FROM orders', ?, 50)";
    db.exec_params(add, (steps.clone(),)).await;
    db.trigger("o", "orders", Some("{{new.id}}"), None).await;
    let inst = Instance::ready(config(&db, &[])).await;
    db.exec("INSERT INTO orders VALUES (1, 1, 'n', 1), (2, 1, 'n', 1)")
        .await;
    wait_for(Duration::from_secs(10), "the flush in flight", || async {
        Gate::keys(&gate.arrived).contains("1").then_some(())
    })
    .await;
    db.exec("DELETE FROM lazy_wire_fire_rule WHERE name = 'o'")
        .await;
    wait_for(Duration::from_secs(10), "the rule removed", || async {
        inst.health.status()["rules"]
            .get("o")
            .is_none()
            .then_some(())
    })
    .await;
    db.exec_params(add, (steps,)).await;
    db.trigger("o", "orders", Some("{{new.id}}"), None).await;
    db.exec("INSERT INTO orders VALUES (3, 1, 'n', 1)").await;
    wait_for(Duration::from_secs(10), "the rule back", || async {
        inst.health.status()["rules"]
            .get("o")
            .is_some()
            .then_some(())
    })
    .await;
    wait_for(Duration::from_secs(20), "every key confirmed", || async {
        let k = Gate::keys(&gate.confirmed);
        (["1", "2", "3"].iter().all(|x| k.contains(*x))).then_some(())
    })
    .await;
    gate.open();
    // The released flush answers 503 and its result is discarded: give it the moment it needs
    // to be processed before reading what the rule ended up reporting.
    sleep_ms(300).await;
    // Removing the rule deleted its status row, and only the engine's next persist writes it
    // again, so a one-shot read can land on the missing row and panic on a busy host. Poll for
    // the row's arrival, then assert what it says: `wait_for` panics on the timeout, so a row
    // that never comes back is still a red test.
    let (_, _, _, err) = wait_for(
        Duration::from_secs(20),
        "the re-added rule's status row",
        || async { db.status("o").await },
    )
    .await;
    assert!(!err.as_deref().unwrap_or("").contains("dropped"), "{err:?}");
    inst.stop().await;
}

// ---------------------------------------------------------------------------------------------
// The amqp kind against RabbitMQ (`LAZYWF_TEST_AMQP=127.0.0.1:34560`, compose profile `amqp`).

/// The broker's `host:port`, when the suite has one.
fn amqp_broker() -> Option<String> {
    common::queues::queue_endpoint("the amqp tests", "LAZYWF_TEST_AMQP")
}

/// One message as the test consumer reads it.
#[derive(Debug, Clone)]
struct Got {
    routing_key: String,
    message_id: String,
    content_type: String,
    persistent: bool,
    body: Value,
}

/// The keys of the messages a test read, sorted. Sorted because what the bounds below are about
/// is which keys arrived how often, not the order the rows of one flush travelled in.
fn keys(got: &[Got]) -> Vec<&str> {
    let mut v: Vec<&str> = got.iter().map(|g| g.message_id.as_str()).collect();
    v.sort_unstable();
    v
}

/// What a `Flaky::cut` may leave behind on a target, for the tests that settle the pair (keys 1
/// and 2) before the cut and change key 3 only after it.
///
/// The cut aborts the relay mid-wire and the kind is at-least-once, so the flush whose confirm
/// died there is owed and the lane re-sends it once the target answers again: that is the only
/// repeat the target may hold. Key 3's own publish came after the cut — while the target refused
/// every connection — so it cannot have been on the wire, and it arrives exactly once. Of the
/// pair, either both rows repeat (they travelled as one flush, or the lane owed the first of two
/// and had not sent the second) or only the last row repeats; a lone extra key 1 would mean a
/// flush was sent twice for no reason. A third copy, a stray key or a wrong body fails elsewhere
/// in the test, next to this bound.
fn assert_owed_tail(keys: &[&str]) {
    let n = |k: &str| keys.iter().filter(|x| **x == k).count();
    let (n1, n2, n3) = (n("1"), n("2"), n("3"));
    assert_eq!(
        n3, 1,
        "the key-3 change arrives exactly once: it was written after the cut, so its flush is \
         not the one the lane owed: {keys:?}"
    );
    assert!(
        n1 >= 1 && n2 >= 1 && n1 <= 2 && n2 <= 2 && !(n1 == 2 && n2 == 1),
        "past the settled pair only the flush owed at the cut may repeat — the pair, or only \
         its last row when the rows travelled as two flushes: {keys:?}"
    );
}

/// The test's own connection to the broker: an exchange, a durable queue bound to `order.changed`,
/// and everything read from the queue so far.
struct Amqp {
    _conn: lapin::Connection,
    chan: lapin::Channel,
    queue: String,
    got: std::sync::Mutex<Vec<Got>>,
}

impl Amqp {
    async fn setup(broker: &str, exchange: &str, queue: &str) -> Amqp {
        use lapin::{options::*, types::FieldTable, ConnectionProperties, ExchangeKind};
        let url = format!("amqp://lwftest:lwftest@{broker}/%2f");
        let conn = lapin::Connection::connect(&url, ConnectionProperties::default())
            .await
            .unwrap();
        let chan = conn.create_channel().await.unwrap();
        // A fresh queue: a rerun does not see the messages of an earlier one.
        chan.queue_delete(queue.into(), QueueDeleteOptions::default())
            .await
            .ok();
        chan.exchange_declare(
            exchange.into(),
            ExchangeKind::Direct,
            ExchangeDeclareOptions {
                durable: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await
        .unwrap();
        chan.queue_declare(
            queue.into(),
            QueueDeclareOptions {
                durable: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await
        .unwrap();
        chan.queue_bind(
            queue.into(),
            exchange.into(),
            "order.changed".into(),
            QueueBindOptions::default(),
            FieldTable::default(),
        )
        .await
        .unwrap();
        Amqp {
            _conn: conn,
            chan,
            queue: queue.into(),
            got: Default::default(),
        }
    }

    /// Reads every message waiting on the queue into `got`.
    async fn pull(&self) {
        use lapin::options::BasicGetOptions;
        loop {
            let Some(m) = self
                .chan
                .basic_get(self.queue.as_str().into(), BasicGetOptions { no_ack: true })
                .await
                .unwrap()
            else {
                return;
            };
            let d = m.delivery;
            let p = &d.properties;
            self.got.lock().unwrap().push(Got {
                routing_key: d.routing_key.to_string(),
                message_id: p
                    .message_id()
                    .as_ref()
                    .map(ToString::to_string)
                    .unwrap_or_default(),
                content_type: p
                    .content_type()
                    .as_ref()
                    .map(ToString::to_string)
                    .unwrap_or_default(),
                persistent: *p.delivery_mode() == Some(2),
                body: serde_json::from_slice(&d.data).unwrap_or(Value::Null),
            });
        }
    }

    /// Waits until at least `n` messages have been read, and returns all of them so far.
    async fn at_least(&self, n: usize) -> Vec<Got> {
        wait_for(
            Duration::from_secs(30),
            &format!("{n} AMQP messages"),
            || async {
                self.pull().await;
                let all = self.got.lock().unwrap().clone();
                (all.len() >= n).then_some(all)
            },
        )
        .await
    }
}

/// The envelope template: one message per key, to `exchange` / `order.changed`, with the key as
/// the message id and the JSON envelope `{key, op, doc}` as the body.
fn amqp_envelope(exchange: &str) -> String {
    format!(
        "{{{{#each docs}}}}PUBLISH /{exchange}/order.changed\nMessage-Id: {{{{key}}}}\n\n\
         {{\"key\":{{{{json key}}}},\"op\":{{{{json op}}}},\"doc\":{{{{json doc}}}}}}{{{{/each}}}}"
    )
}

/// `vars` of the `amqp` kind: the password of the test broker as a reference, since a
/// secret-bearing field never holds the secret itself.
fn amqp_vars() -> String {
    std::env::set_var("LWF_TEST_AMQP_PW", "lwftest");
    json!({"username": "lwftest", "password": "env://LWF_TEST_AMQP_PW"}).to_string()
}

/// The `amqp` kind as a message producer: one persistent JSON message per changed key on a bound
/// queue; a delete arrives as op delete.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn amqp_target() {
    let root = need_db!();
    let Some(broker) = amqp_broker() else {
        return;
    };
    let db = Db::fresh(&root, "amqp_target").await;
    db.exec("CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(20), qty INT)")
        .await;
    tables(&db).await;
    let (ex, q) = ("lwf.amqp_target", "lwf.amqp_target.q");
    let admin = Amqp::setup(&broker, ex, q).await;

    let vars = amqp_vars();
    db.target(
        "bus",
        "amqp",
        &format!("amqp://{broker}/"),
        None,
        &vars.to_string(),
    )
    .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms) VALUES ('orders', 'bus', 'key', ?, ?, 100)",
        (
            "SELECT id AS _key, sku, qty, NULL AS _op FROM orders WHERE id IN (:keys)",
            amqp_envelope(ex),
        ),
    )
    .await;
    db.trigger("orders", "orders", Some("{{new.id}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;

    db.exec("INSERT INTO orders VALUES (1, 'A-1', 3), (2, 'B-2', 1)")
        .await;
    let got = admin.at_least(2).await;
    assert_eq!(got.len(), 2, "one message per key: {got:?}");
    let by_id = |id: &str| got.iter().find(|g| g.message_id == id).unwrap().clone();
    for (id, sku, qty) in [("1", "A-1", 3), ("2", "B-2", 1)] {
        let g = by_id(id);
        assert_eq!(g.routing_key, "order.changed");
        assert_eq!(g.content_type, "application/json");
        assert!(g.persistent, "{g:?}");
        assert_eq!(
            g.body,
            json!({"key": id, "op": "upsert", "doc": {"sku": sku, "qty": qty}})
        );
    }

    db.exec("UPDATE orders SET qty = 4 WHERE id = 1").await;
    let got = admin.at_least(3).await;
    assert_eq!(got.len(), 3);
    assert_eq!(
        got[2].body,
        json!({"key": "1", "op": "upsert", "doc": {"sku": "A-1", "qty": 4}})
    );

    db.exec("DELETE FROM orders WHERE id = 2").await;
    let got = admin.at_least(4).await;
    assert_eq!(got.len(), 4);
    assert_eq!(got[3].message_id, "2");
    assert_eq!(got[3].body["key"], "2");
    assert_eq!(got[3].body["op"], "delete", "{:?}", got[3]);
    inst.stop().await;
}

/// A key whose message has no bound queue comes back as basic.return (312). It is refused,
/// struck and dropped after its strikes, because the other keys went through; the position
/// moves on, and `last_error` says why.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn amqp_refusal() {
    let root = need_db!();
    let Some(broker) = amqp_broker() else {
        return;
    };
    let db = Db::fresh(&root, "amqp_refusal").await;
    db.exec("CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(20), qty INT)")
        .await;
    tables(&db).await;
    let (ex, q) = ("lwf.amqp_refusal", "lwf.amqp_refusal.q");
    let admin = Amqp::setup(&broker, ex, q).await;

    // Orders with the sku NOROUTE go to a routing key nothing is bound to.
    let template = amqp_envelope(ex).replace(
        "/order.changed",
        "/{{#if (eq doc.sku \"NOROUTE\")}}no.such.key{{else}}order.changed{{/if}}",
    );
    let vars = amqp_vars();
    db.target(
        "bus",
        "amqp",
        &format!("amqp://{broker}/"),
        None,
        &vars.to_string(),
    )
    .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms) VALUES ('orders', 'bus', 'key', ?, ?, 100)",
        (
            "SELECT id AS _key, sku, qty, NULL AS _op FROM orders WHERE id IN (:keys)",
            template,
        ),
    )
    .await;
    db.trigger("orders", "orders", Some("{{new.id}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;
    let start = binlog_end(&db).await;

    db.exec("INSERT INTO orders VALUES (1, 'A-1', 3), (2, 'NOROUTE', 1)")
        .await;
    let err = wait_for(
        Duration::from_secs(60),
        "the unroutable key dropped",
        || async {
            let (f, p, _, err) = db.status("orders").await?;
            let err = err?;
            (err.contains("`2` refused") && (f, p) >= start).then_some(err)
        },
    )
    .await;
    assert!(err.contains("312") && err.contains("NO_ROUTE"), "{err}");

    let got = admin.at_least(1).await;
    assert_eq!(got.len(), 1, "only the routable key arrives: {got:?}");
    assert_eq!(got[0].message_id, "1");
    assert_eq!(got[0].body["doc"]["sku"], "A-1");
    inst.stop().await;
}

/// The broker drops every connection and refuses new ones (a restart, seen from lazywf). The
/// keys changed meanwhile are retried, and each arrives; a message the broker took before the cut
/// may arrive again (at-least-once), but none is lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn amqp_restart() {
    let root = need_db!();
    let Some(broker) = amqp_broker() else {
        return;
    };
    let db = Db::fresh(&root, "amqp_restart").await;
    db.exec("CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(20), qty INT)")
        .await;
    tables(&db).await;
    let (ex, q) = ("lwf.amqp_restart", "lwf.amqp_restart.q");
    let admin = Amqp::setup(&broker, ex, q).await;

    let upstream: &'static str = Box::leak(broker.clone().into_boxed_str());
    let proxy = Flaky::start(upstream).await;
    let vars = amqp_vars();
    db.target(
        "bus",
        "amqp",
        &format!("amqp://127.0.0.1:{}/", proxy.port),
        None,
        &vars.to_string(),
    )
    .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms) VALUES ('orders', 'bus', 'key', ?, ?, 100)",
        (
            "SELECT id AS _key, sku, qty, NULL AS _op FROM orders WHERE id IN (:keys)",
            amqp_envelope(ex),
        ),
    )
    .await;
    db.trigger("orders", "orders", Some("{{new.id}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;

    db.exec("INSERT INTO orders VALUES (1, 'A-1', 3), (2, 'B-2', 1)")
        .await;
    assert_eq!(admin.at_least(2).await.len(), 2);

    proxy.cut();
    db.exec("INSERT INTO orders VALUES (3, 'C-3', 7)").await;
    wait_for(Duration::from_secs(30), "a refused connection", || async {
        (proxy.refused() >= 1).then_some(())
    })
    .await;
    let envelope = |k: &str, sku: &str, qty: i64| json!({"key": k, "op": "upsert", "doc": {"sku": sku, "qty": qty}});
    let want = |g: &Got| match g.message_id.as_str() {
        "1" => envelope("1", "A-1", 3),
        "2" => envelope("2", "B-2", 1),
        "3" => envelope("3", "C-3", 7),
        other => panic!("key {other} arrived from this test's three inserts: {g:?}"),
    };
    admin.pull().await;
    // Nothing may arrive while the broker is cut off: a re-send needs a connection, every new
    // one is refused, and the key-3 publish — inserted after the cut — has not been sent and
    // cannot be. So the queue holds exactly the settled pair.
    let settled = admin.got.lock().unwrap().clone();
    assert_eq!(
        keys(&settled),
        ["1", "2"],
        "nothing may arrive while the broker is cut off: a re-send needs a connection, new \
         ones are refused, and key 3 has not been sent"
    );
    for g in &settled {
        assert_eq!(
            g.body,
            want(g),
            "a settled message carries a body its flush does not: {g:?}"
        );
    }
    proxy.heal();

    // At-least-once (FLAKE-30): `Flaky::cut` aborts the relay, and the flush whose confirm
    // died in that abort is owed — the lane re-sends it when the broker answers again. Key 3
    // cannot be that flush (its change came after the cut), so the only repeat allowed is the
    // owed flush and key 3 arrives exactly once; see [`assert_owed_tail`]. Every copy must be
    // what its flush carried.
    let got = wait_for(
        Duration::from_secs(30),
        "the owed flush re-sent and the key-3 message",
        || async {
            admin.pull().await;
            let all = admin.got.lock().unwrap().clone();
            let got = keys(&all);
            (got.contains(&"1") && got.contains(&"2") && got.contains(&"3")).then_some(all)
        },
    )
    .await;
    let all = keys(&got);
    eprintln!("amqp_restart owed tail: {all:?}");
    assert_owed_tail(&all);
    for g in &got {
        assert_eq!(
            g.body,
            want(g),
            "a message carries a body the flush does not: {g:?}"
        );
    }
    inst.stop().await;
}

/// The `amqp` kind into a **stream queue** (`x-queue-type: stream`): the same publisher
/// confirms and the same envelope over AMQP 0-9-1, onto RabbitMQ's append-only log. A stream
/// is read with a consumer, not `basic.get`: it starts at the first offset and acks every
/// delivery (the acks are the credit that advances the consumer's offset), so the test reads
/// the log back without removing anything from it.
struct StreamQueue {
    _conn: lapin::Connection,
    drain: tokio::task::JoinHandle<()>,
    got: Arc<std::sync::Mutex<Vec<Got>>>,
}

impl StreamQueue {
    /// A fresh stream queue `queue` bound to `exchange` on `order.changed`, with a reader
    /// from its first offset. The queue is deleted first: a rerun sees no earlier messages.
    async fn setup(broker: &str, exchange: &str, queue: &str) -> StreamQueue {
        use futures_util::StreamExt;
        use lapin::options::*;
        use lapin::types::{AMQPValue, FieldTable};
        use lapin::{ConnectionProperties, ExchangeKind};
        let url = format!("amqp://lwftest:lwftest@{broker}/%2f");
        let conn = lapin::Connection::connect(&url, ConnectionProperties::default())
            .await
            .unwrap();
        let chan = conn.create_channel().await.unwrap();
        chan.queue_delete(queue.into(), QueueDeleteOptions::default())
            .await
            .ok();
        chan.exchange_declare(
            exchange.into(),
            ExchangeKind::Direct,
            ExchangeDeclareOptions {
                durable: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await
        .unwrap();
        let mut args = FieldTable::default();
        args.insert(
            "x-queue-type".into(),
            AMQPValue::LongString("stream".into()),
        );
        chan.queue_declare(
            queue.into(),
            QueueDeclareOptions {
                durable: true,
                ..Default::default()
            },
            args,
        )
        .await
        .unwrap();
        chan.queue_bind(
            queue.into(),
            exchange.into(),
            "order.changed".into(),
            QueueBindOptions::default(),
            FieldTable::default(),
        )
        .await
        .unwrap();
        // A stream demands a prefetch and acknowledgements.
        chan.basic_qos(200, BasicQosOptions::default())
            .await
            .unwrap();
        let mut copts = FieldTable::default();
        copts.insert(
            "x-stream-offset".into(),
            AMQPValue::LongString("first".into()),
        );
        let mut consumer = chan
            .basic_consume(
                queue.into(),
                "lwf-reader".into(),
                BasicConsumeOptions::default(),
                copts,
            )
            .await
            .unwrap();
        let got = Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = got.clone();
        let drain = tokio::spawn(async move {
            while let Some(delivery) = consumer.next().await {
                let Ok(d) = delivery else { break };
                let p = &d.properties;
                sink.lock().unwrap().push(Got {
                    routing_key: d.routing_key.to_string(),
                    message_id: p
                        .message_id()
                        .as_ref()
                        .map(ToString::to_string)
                        .unwrap_or_default(),
                    content_type: p
                        .content_type()
                        .as_ref()
                        .map(ToString::to_string)
                        .unwrap_or_default(),
                    persistent: *p.delivery_mode() == Some(2),
                    body: serde_json::from_slice(&d.data).unwrap_or(Value::Null),
                });
                let _ = d.ack(BasicAckOptions::default()).await;
            }
        });
        StreamQueue {
            _conn: conn,
            drain,
            got,
        }
    }

    /// Waits until at least `n` messages have been read from the log, and returns them all.
    async fn at_least(&self, n: usize) -> Vec<Got> {
        wait_for(
            Duration::from_secs(30),
            &format!("{n} stream messages"),
            || async {
                let all = self.got.lock().unwrap().clone();
                (all.len() >= n).then_some(all)
            },
        )
        .await
    }
}

impl Drop for StreamQueue {
    fn drop(&mut self) {
        self.drain.abort();
    }
}

/// The `amqp` kind publishing into a stream queue: every key arrives once with its document
/// (insert, update, delete), the confirm path unchanged from a classic queue.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn amqp_stream_queue_target() {
    let root = need_db!();
    let Some(broker) = amqp_broker() else {
        return;
    };
    let db = Db::fresh(&root, "amqp_stream_queue_target").await;
    db.exec("CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(20), qty INT)")
        .await;
    tables(&db).await;
    let (ex, q) = (
        "lwf.amqp_stream_queue_target",
        "lwf.amqp_stream_queue_target.q",
    );
    let admin = StreamQueue::setup(&broker, ex, q).await;

    let vars = amqp_vars();
    db.target(
        "bus",
        "amqp",
        &format!("amqp://{broker}/"),
        None,
        &vars.to_string(),
    )
    .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms) VALUES ('orders', 'bus', 'key', ?, ?, 100)",
        (
            "SELECT id AS _key, sku, qty, NULL AS _op FROM orders WHERE id IN (:keys)",
            amqp_envelope(ex),
        ),
    )
    .await;
    db.trigger("orders", "orders", Some("{{new.id}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;

    db.exec("INSERT INTO orders VALUES (1, 'A-1', 3), (2, 'B-2', 1)")
        .await;
    let got = admin.at_least(2).await;
    assert_eq!(got.len(), 2, "one message per key, no duplicates: {got:?}");
    let by_id = |id: &str| got.iter().find(|g| g.message_id == id).unwrap().clone();
    for (id, sku, qty) in [("1", "A-1", 3), ("2", "B-2", 1)] {
        let g = by_id(id);
        assert_eq!(g.routing_key, "order.changed");
        assert_eq!(g.content_type, "application/json");
        assert_eq!(
            g.body,
            json!({"key": id, "op": "upsert", "doc": {"sku": sku, "qty": qty}})
        );
    }

    db.exec("UPDATE orders SET qty = 4 WHERE id = 1").await;
    let got = admin.at_least(3).await;
    assert_eq!(got.len(), 3);
    assert_eq!(
        got[2].body,
        json!({"key": "1", "op": "upsert", "doc": {"sku": "A-1", "qty": 4}})
    );

    db.exec("DELETE FROM orders WHERE id = 2").await;
    let got = admin.at_least(4).await;
    assert_eq!(got.len(), 4);
    assert_eq!(got[3].message_id, "2");
    assert_eq!(got[3].body["op"], "delete", "{:?}", got[3]);
    inst.stop().await;
}

/// The broker is cut off and comes back, and lazywf itself restarts over it: the keys changed
/// meanwhile are re-sent and the stream holds every one of them (read back from its first
/// offset), none lost. A re-send may store a message twice (at-least-once); keys are checked
/// deduplicated.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn amqp_stream_queue_restart() {
    let root = need_db!();
    let Some(broker) = amqp_broker() else {
        return;
    };
    let db = Db::fresh(&root, "amqp_stream_queue_restart").await;
    db.exec("CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(20), qty INT)")
        .await;
    tables(&db).await;
    let (ex, q) = (
        "lwf.amqp_stream_queue_restart",
        "lwf.amqp_stream_queue_restart.q",
    );
    let admin = StreamQueue::setup(&broker, ex, q).await;

    let upstream: &'static str = Box::leak(broker.clone().into_boxed_str());
    let proxy = Flaky::start(upstream).await;
    let vars = amqp_vars();
    let cfg = config(&db, &[]);
    db.target(
        "bus",
        "amqp",
        &format!("amqp://127.0.0.1:{}/", proxy.port),
        None,
        &vars.to_string(),
    )
    .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms) VALUES ('orders', 'bus', 'key', ?, ?, 100)",
        (
            "SELECT id AS _key, sku, qty, NULL AS _op FROM orders WHERE id IN (:keys)",
            amqp_envelope(ex),
        ),
    )
    .await;
    db.trigger("orders", "orders", Some("{{new.id}}"), None)
        .await;
    let inst = Instance::ready(cfg.clone()).await;

    db.exec("INSERT INTO orders VALUES (1, 'A-1', 3), (2, 'B-2', 1)")
        .await;
    assert_eq!(admin.at_least(2).await.len(), 2);

    // The broker goes away; a key changes meanwhile and cannot be confirmed. The instance is
    // then stopped: its position did not pass key 3, so the new instance re-sends it.
    proxy.cut();
    db.exec("INSERT INTO orders VALUES (3, 'C-3', 7)").await;
    wait_for(Duration::from_secs(30), "a refused connection", || async {
        (proxy.refused() >= 1).then_some(())
    })
    .await;
    let envelope = |k: &str, sku: &str, qty: i64| json!({"key": k, "op": "upsert", "doc": {"sku": sku, "qty": qty}});
    let want = |g: &Got| match g.message_id.as_str() {
        "1" => envelope("1", "A-1", 3),
        "2" => envelope("2", "B-2", 1),
        "3" => envelope("3", "C-3", 7),
        other => panic!("key {other} arrived from this test's three inserts: {g:?}"),
    };
    // Nothing may arrive on the stream while the broker is cut off: a re-send needs a
    // connection, every new one is refused, and the key-3 publish — inserted after the cut,
    // with the instance stopped before the heal — has not been sent and cannot be.
    let settled = admin.got.lock().unwrap().clone();
    assert_eq!(
        keys(&settled),
        ["1", "2"],
        "nothing may arrive on the stream while the broker is cut off: a re-send needs a \
         connection, new ones are refused, and key 3 has not been sent"
    );
    for g in &settled {
        assert_eq!(
            g.body,
            want(g),
            "a settled message carries a body its flush does not: {g:?}"
        );
    }
    inst.stop().await;
    proxy.heal();

    let inst = Instance::ready(cfg).await;
    // Wait by content, not count: the restarted instance replays the flush its lane owed at
    // the cut before key 3, so three messages are no witness that every key has arrived. The
    // bound is the one in `amqp_restart`: only the owed flush may read twice, key 3 exactly
    // once, and every copy content-identical.
    let got = wait_for(
        Duration::from_secs(30),
        "keys 1, 2 and 3 on the stream",
        || async {
            let all = admin.got.lock().unwrap().clone();
            let got = keys(&all);
            (got.contains(&"1") && got.contains(&"2") && got.contains(&"3")).then_some(all)
        },
    )
    .await;
    let all = keys(&got);
    eprintln!("amqp_stream_queue_restart owed tail: {all:?}");
    assert_owed_tail(&all);
    for g in &got {
        assert_eq!(
            g.body,
            want(g),
            "a message carries a body the flush does not: {g:?}"
        );
    }
    inst.stop().await;
}

// ---------------------------------------------------------------------------------------------
// The smtp kind against Mailpit (`LAZYWF_TEST_SMTP=127.0.0.1:34565`, compose profile `smtp`;
// Mailpit's HTTP API is on the next port, 34566). The server is configured to refuse every
// recipient but `lwf-smtp-*@lwf-smtp.test` (a 550), which the refusal test uses.

/// The server's `host:port`, when the suite has one.
fn smtp_endpoint() -> Option<(String, u16)> {
    let s = common::queues::queue_endpoint("the smtp tests", "LAZYWF_TEST_SMTP")?;
    let (host, port) = s.rsplit_once(':')?;
    Some((host.to_string(), port.parse().ok()?))
}

/// The messages Mailpit holds, read through its HTTP API.
struct Mailpit {
    host: String,
    port: u16,
    client: lazy_wire_fire::http::Client,
}

impl Mailpit {
    /// The SMTP endpoint and the API (Mailpit's HTTP port is the SMTP port plus one).
    fn new(host: &str, smtp_port: u16) -> Mailpit {
        let port = smtp_port + 1;
        let api = lazy_wire_fire::http::BaseUrl::parse(&format!("http://{host}:{port}")).unwrap();
        Mailpit {
            host: host.to_string(),
            port,
            client: lazy_wire_fire::http::Client::new(
                api,
                &lazy_wire_fire::tls::TlsSpec::parse(None).unwrap(),
            )
            .unwrap(),
        }
    }

    fn endpoint(&self) -> String {
        format!("smtp://{}:{}", self.host, self.port - 1)
    }

    async fn call(&self, method: &str, path: &str) -> Value {
        let mut req = lazy_wire_fire::http::RawRequest {
            method: method.into(),
            target: path.into(),
            headers: Vec::new(),
            body: Vec::new(),
        };
        req.set_header("Host", format!("{}:{}", self.host, self.port));
        let resp = self
            .client
            .send(&req, Duration::from_secs(10))
            .await
            .unwrap_or_else(|e| panic!("{method} {path}: {e:#}"));
        assert!(
            (200..300).contains(&resp.status),
            "{method} {path}: {} {}",
            resp.status,
            resp.body_snippet()
        );
        serde_json::from_slice(&resp.body).unwrap_or(Value::Null)
    }

    /// The summaries of the mails held now (newest first).
    async fn messages(&self) -> Vec<Value> {
        self.call("GET", "/api/v1/messages?limit=100")
            .await
            .get("messages")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default()
    }

    /// One full message (the headers and the body as Mailpit parsed them).
    async fn get(&self, id: &str) -> Value {
        self.call("GET", &format!("/api/v1/message/{id}")).await
    }
}

/// Whether a mail summary is one of the test's own (its addresses carry the test's suffix).
fn own(suffix: &str, m: &Value) -> bool {
    m.get("To")
        .and_then(Value::as_array)
        .and_then(|t| t.first())
        .and_then(|t| t.get("Address"))
        .and_then(Value::as_str)
        .is_some_and(|a| a.contains(suffix))
}

/// The envelope template: one mail per key (the key's address as the recipient, a Cc of its
/// own), with the JSON envelope `{key, op, doc}` as the body. The suffix marks the test's mails
/// (the tests share the Mailpit).
fn smtp_envelope(suffix: &str) -> String {
    r#"{{#each docs}}From: lazywf@lwf-smtp.test
To: lwf-smtp-{{key}}"#
        .to_string()
        + suffix
        + r#"@lwf-smtp.test
Cc: lwf-smtp-cc-{{key}}"#
        + suffix
        + r#"@lwf-smtp.test
Subject: Order {{key}}
Content-Type: text/plain; charset=utf-8

{"key":{{json key}},"op":{{json op}},"doc":{{json doc}}}{{/each}}"#
}

/// The `smtp` kind as a mail producer: one mail per changed key; the Mailpit API shows the
/// sender, the recipients (To and Cc), the subject and the body exactly; a delete sends its mail
/// too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn smtp_target() {
    let root = need_db!();
    let Some((host, port)) = smtp_endpoint() else {
        return;
    };
    let mp = Mailpit::new(&host, port);
    let suffix = format!("-tg{}", common::run_suffix());
    let db = Db::fresh(&root, "smtp_target").await;
    db.exec("CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(20), qty INT)")
        .await;
    tables(&db).await;
    // Mailpit runs plain on the test port: no STARTTLS (the target's `tls` says so).
    db.exec_params(
        "INSERT INTO lazy_wire_fire_target (name, kind, endpoints, tls, vars) VALUES ('mail', 'smtp', ?, 'off', ?)",
        (mp.endpoint(), "{}"),
    )
    .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms) VALUES ('orders', 'mail', 'key', ?, ?, 100)",
        (
            "SELECT id AS _key, sku, qty, NULL AS _op FROM orders WHERE id IN (:keys)",
            smtp_envelope(&suffix),
        ),
    )
    .await;
    db.trigger("orders", "orders", Some("{{new.id}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;

    db.exec("INSERT INTO orders VALUES (1, 'A-1', 3), (2, 'B-2', 1)")
        .await;
    let got = wait_for(Duration::from_secs(30), "two mails", || async {
        let m = mp.messages().await;
        let mine: Vec<Value> = m.into_iter().filter(|m| own(&suffix, m)).collect();
        (mine.len() >= 2).then_some(mine)
    })
    .await;
    assert_eq!(got.len(), 2, "one mail per key: {got:?}");
    for (id, sku, qty) in [("1", "A-1", 3), ("2", "B-2", 1)] {
        let m = got
            .iter()
            .find(|m| m["To"][0]["Address"] == format!("lwf-smtp-{id}{suffix}@lwf-smtp.test"))
            .unwrap_or_else(|| panic!("the mail to lwf-smtp-{id}{suffix}@lwf-smtp.test: {got:?}"))
            .clone();
        assert_eq!(m["From"]["Address"], "lazywf@lwf-smtp.test", "{m:?}");
        assert_eq!(m["Subject"], format!("Order {id}"), "{m:?}");
        assert_eq!(
            m["Cc"][0]["Address"],
            format!("lwf-smtp-cc-{id}{suffix}@lwf-smtp.test"),
            "{m:?}"
        );
        let full = mp.get(m["ID"].as_str().unwrap()).await;
        // Mailpit stores the body with its final line ending: the rendered body plus a CRLF.
        assert_eq!(
            full["Text"].as_str().unwrap(),
            &format!(
                "{{\"key\":\"{id}\",\"op\":\"upsert\",\"doc\":{{\"sku\":\"{sku}\",\"qty\":{qty}}}}}\r\n"
            ),
            "{full:?}"
        );
    }

    db.exec("DELETE FROM orders WHERE id = 2").await;
    wait_for(Duration::from_secs(30), "the delete mail", || async {
        let m = mp
            .messages()
            .await
            .into_iter()
            .filter(|m| own(&suffix, m))
            .find(|m| m["To"][0]["Address"] == format!("lwf-smtp-2{suffix}@lwf-smtp.test"))?;
        let full = mp.get(m["ID"].as_str().unwrap()).await;
        (full_body(&full).as_deref() == Some(r#"{"key":"2","op":"delete","doc":{}}"#)).then_some(())
    })
    .await;
    inst.stop().await;
}

/// The body of a full Mailpit message (its stored final CRLF dropped).
fn full_body(m: &Value) -> Option<String> {
    m.get("Text")
        .and_then(Value::as_str)
        .map(|t| t.trim_end_matches("\r\n").to_string())
}

/// A recipient Mailpit is configured to refuse comes back as a 550. It is refused, struck and
/// dropped after its strikes, because the other key went through; the refused mail never arrives
/// and `last_error` says why.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn smtp_refusal() {
    let root = need_db!();
    let Some((host, port)) = smtp_endpoint() else {
        return;
    };
    let mp = Mailpit::new(&host, port);
    let suffix = format!("-rf{}", common::run_suffix());
    let db = Db::fresh(&root, "smtp_refusal").await;
    db.exec("CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(20), qty INT)")
        .await;
    tables(&db).await;
    // Orders with the sku NOROUTE are addressed to a recipient the server refuses (a 550).
    let to = "lwf-smtp-{{key}}".to_string() + &suffix + "@lwf-smtp.test";
    let replaced = r#"{{#if (eq doc.sku "NOROUTE")}}refused@lwf-smtp.test{{else}}"#.to_string()
        + &to
        + "{{/if}}";
    let template = smtp_envelope(&suffix).replace(&to, &replaced);
    db.exec_params(
        "INSERT INTO lazy_wire_fire_target (name, kind, endpoints, tls, vars) VALUES ('mail', 'smtp', ?, 'off', ?)",
        (mp.endpoint(), "{}"),
    )
    .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms) VALUES ('orders', 'mail', 'key', ?, ?, 100)",
        (
            "SELECT id AS _key, sku, qty, NULL AS _op FROM orders WHERE id IN (:keys)",
            template,
        ),
    )
    .await;
    db.trigger("orders", "orders", Some("{{new.id}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;
    let start = binlog_end(&db).await;

    db.exec("INSERT INTO orders VALUES (1, 'A-1', 3), (2, 'NOROUTE', 1)")
        .await;
    let err = wait_for(
        Duration::from_secs(60),
        "the refused key dropped",
        || async {
            let (f, p, _, err) = db.status("orders").await?;
            let err = err?;
            (err.contains("`2` refused") && (f, p) >= start).then_some(err)
        },
    )
    .await;
    assert!(
        err.contains("550") && err.contains("mailbox unavailable"),
        "{err}"
    );

    // The good key's mail is waited for before the count: a list read taken the moment the
    // refused key gave up can miss a mail whose session is still finishing at the server.
    // That it is exactly one — the refused key's never arrives, nothing arrives twice — stays
    // the assert.
    let got = wait_for(Duration::from_secs(30), "the good key's mail", || async {
        let m = mp
            .messages()
            .await
            .into_iter()
            .filter(|m| own(&suffix, m))
            .collect::<Vec<_>>();
        (!m.is_empty()).then_some(m)
    })
    .await;
    assert_eq!(got.len(), 1, "only the good key's mail arrives: {got:?}");
    assert_eq!(
        got[0]["To"][0]["Address"],
        format!("lwf-smtp-1{suffix}@lwf-smtp.test")
    );
    assert_eq!(
        full_body(&mp.get(got[0]["ID"].as_str().unwrap()).await).as_deref(),
        Some(r#"{"key":"1","op":"upsert","doc":{"sku":"A-1","qty":3}}"#)
    );
    inst.stop().await;
}
// ---------------------------------------------------------------------------------------------
// The kafka kind against a Redpanda dev container (`LAZYWF_TEST_KAFKA=127.0.0.1:34564`, compose
// profile `kafka`). The tests read the topics back through their own rskafka client: a record's
// key is the row key, its value the document, and its `op` header names the operation.

/// The rendered action: one record per key (record i takes key i), each with its document and
/// the `op` header.
const KAFKA_PUT: &str = r#"POST / HTTP/1.1
Content-Type: application/json

{"records": [{{#each docs}}{"value": {{json doc}}, "headers": {"op": {{json op}}}}{{#unless @last}}, {{/unless}}{{/each}}]}"#;

/// The target's `expect`: the produce answered with an offset.
const KAFKA_EXPECT: &str = "JSON_EXTRACT(body, '$.offset') IS NOT NULL";

/// The broker's `host:port`, when the suite has one.
fn kafka_broker() -> Option<String> {
    common::queues::queue_endpoint("the kafka tests", "LAZYWF_TEST_KAFKA")
}

macro_rules! need_kafka {
    () => {
        match kafka_broker() {
            Some(b) => b,
            None => return,
        }
    };
}

/// One test at a time on the shared broker (the restart test stops it).
static KAFKA_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// The shared Redpanda of the suite (the compose project `lazywf-test`).
const KAFKA_CONTAINER: &str = "lazywf-test-kafka-1";

/// One docker call on the host of the suite.
fn docker(args: &[&str]) {
    let out = std::process::Command::new("docker")
        .args(args)
        .output()
        .unwrap_or_else(|e| panic!("docker {args:?}: {e}"));
    assert!(
        out.status.success(),
        "docker {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

/// One shell command inside the broker's container, bounded by `timeout` (an `rpk` that waits
/// for records that never come must not hang the suite).
fn rpk_run(cmd: &str, secs: u64) -> std::io::Result<std::process::Output> {
    std::process::Command::new("docker")
        .args([
            "exec",
            KAFKA_CONTAINER,
            "sh",
            "-c",
            &format!("timeout {secs} {cmd}"),
        ])
        .output()
}

/// As `rpk_run`, panicking when the command fails. Its stdout.
fn rpk(cmd: &str) -> String {
    let out = rpk_run(cmd, 60).unwrap_or_else(|e| panic!("docker exec `sh -c {cmd}`: {e}"));
    assert!(
        out.status.success(),
        "rpk `{cmd}`: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).to_string()
}

/// As `rpk`, but `None` instead of a panic, and bounded by `secs` inside the container: for asking
/// a broker that is still starting, where a slow or refusing `rpk` only means "not yet".
fn rpk_try(cmd: &str, secs: u64) -> Option<String> {
    let out = rpk_run(cmd, secs).ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).to_string())
}

/// The container's health as the compose health check sees it (`"starting"`, `"healthy"`,
/// `"unhealthy"`; empty while the container is down).
fn container_health() -> String {
    std::process::Command::new("docker")
        .args([
            "inspect",
            "--format",
            "{{.State.Health.Status}}",
            KAFKA_CONTAINER,
        ])
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_default()
}

/// Whether the text of `rpk cluster health` reports the cluster up with every partition having a
/// leader: `Healthy:  true`, and the counts `Leaderless partitions (0):  []` and
/// `Under-replicated partitions (0):  []`.
fn cluster_is_healthy(health: &str) -> bool {
    let count = |name: &str| -> Option<usize> {
        let (_, rest) = health
            .lines()
            .find(|l| l.starts_with(name))?
            .split_once('(')?;
        rest.split(')').next()?.parse().ok()
    };
    health.lines().any(|l| {
        l.starts_with("Healthy:") && l.split_once(':').is_some_and(|(_, v)| v.trim() == "true")
    }) && count("Leaderless partitions") == Some(0)
        && count("Under-replicated partitions") == Some(0)
}

/// The partition the broker's own default partitioner gives each of `keys`: the records are
/// produced with no partition chosen, so the client's partitioner decides, and read back. The
/// test compares this with `partition_of`, which is what makes "a key lands on the partition the
/// brokers' partitioner picks" a checked fact and not a claim about the hash.
///
/// `keys` are read as lines of `<key>\t<value>` and must be plain (no `%`, no `'`, no tab).
fn broker_partitions(broker: &str, topic: &str, keys: &[&str]) -> Vec<(String, i32)> {
    let input: String = keys.iter().map(|k| format!("{k}\\tv\\n")).collect();
    // `rpk produce` prints what it wrote; its own reading of the topic says the same, and a
    // short print (a lost record) is caught by the compare below.
    let produced = rpk(&format!(
        "printf '{input}' | rpk topic produce {topic} --format '%k\\t%v\\n' -X brokers={broker}"
    ));
    assert_eq!(
        produced
            .lines()
            .filter(|l| l.starts_with("Produced to partition"))
            .count(),
        keys.len(),
        "rpk did not produce every key"
    );
    let n = keys.len();
    rpk(&format!(
        "rpk topic consume {topic} -f '%p %k\\n' -o start -n {n} -X brokers={broker}"
    ))
    .lines()
    .filter_map(|line| {
        let (partition, key) = line.split_once(' ')?;
        Some((key.to_string(), partition.parse().ok()?))
    })
    .collect()
}

/// One record of a topic as the test reads it.
#[derive(Debug)]
struct Recd {
    partition: i32,
    offset: i64,
    key: Option<String>,
    value: Value,
    headers: std::collections::BTreeMap<String, String>,
}

/// The test's own rskafka client: it makes the topics and reads the records back.
///
/// A client is built for every call rather than held across them: rskafka caches the cluster
/// metadata for the life of a client (its `MetadataCache` has no expiry) and answers the leader
/// read of `partition_client` from that cache, retrying a `LeaderNotAvailable` out of it without
/// asking the broker again. A client built while the broker has no leader for a partition keeps
/// answering `LeaderNotAvailable` after the broker has healed, which is how the `queues` job lost
/// 120 s over a broker whose leaders were back within a second.
struct Kafka {
    broker: String,
    /// How long one rskafka request (the connect, the leader read, a fetch) waits out a transient
    /// broker state inside its client before the call is retried with a fresh client.
    retry: Duration,
}

impl Kafka {
    /// Connects, retrying until the broker's metadata answers (a fresh or a just-restarted
    /// broker takes a few seconds).
    async fn new(broker: &str) -> Kafka {
        Kafka::with_retry(broker, 5).await
    }

    /// As `new`, but each rskafka request waits out a transient broker state for `retry_secs`: a
    /// just-restarted broker keeps answering `LeaderNotAvailable` while it re-elects the leaders.
    /// Keep it short where the broker changes under the reader (a restart): the patience that
    /// matters is the loop in `partition_client`, and every retry of that loop asks the broker
    /// again.
    async fn with_retry(broker: &str, retry_secs: u64) -> Kafka {
        let k = Kafka {
            broker: broker.to_string(),
            retry: Duration::from_secs(retry_secs),
        };
        k.client().await; // as `new` always did: the broker answers, or this panics.
        k
    }

    /// A client for one call, connected (retrying while the broker is down). Its metadata is read
    /// now, which is the point of building one per call: see the struct.
    async fn client(&self) -> rskafka::client::Client {
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        loop {
            match rskafka::client::ClientBuilder::new(vec![self.broker.clone()])
                .client_id("lazywf-e2e")
                .backoff_config(rskafka::BackoffConfig {
                    deadline: Some(self.retry),
                    ..Default::default()
                })
                .build()
                .await
            {
                Ok(client) => return client,
                Err(e) if std::time::Instant::now() < deadline => {
                    eprintln!(
                        "the kafka broker at {} is not up yet ({e:#}): retrying",
                        self.broker
                    );
                    sleep_ms(500).await;
                }
                Err(e) => panic!(
                    "the kafka broker at {} did not answer in 60 s: {e:#}",
                    self.broker
                ),
            }
        }
    }

    /// Creates the topic of `n` partitions and waits until the metadata lists it.
    async fn topic(&self, name: &str, n: i32) {
        self.client()
            .await
            .controller_client()
            .unwrap()
            .create_topic(name, n, 1, 10_000)
            .await
            .unwrap_or_else(|e| panic!("creating the topic `{name}`: {e:#}"));
        self.partitions(name).await;
    }

    /// Deletes the topic (best effort: a rerun makes a fresh one, the broker is shared).
    async fn drop_topic(&self, name: &str) {
        self.client()
            .await
            .controller_client()
            .unwrap()
            .delete_topic(name, 10_000)
            .await
            .ok();
    }

    /// The topic's partitions, sorted (0..n).
    async fn partitions(&self, name: &str) -> Vec<i32> {
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            let topics = self
                .client()
                .await
                .list_topics()
                .await
                .unwrap_or_else(|e| panic!("the topic list: {e:#}"));
            if let Some(t) = topics.iter().find(|t| t.name == name) {
                let ps: Vec<i32> = t.partitions.iter().copied().collect();
                if !ps.is_empty() {
                    return ps;
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the topic `{name}` did not appear in the metadata in 30 s"
            );
            sleep_ms(200).await;
        }
    }

    /// The partition client, waiting a leader election out: a just-restarted broker answers
    /// `LeaderNotAvailable` until it has re-elected every leader, which on a busy runner
    /// outlasts one client's own retry deadline (the queues job failed there once).
    async fn partition_client(
        &self,
        name: &str,
        pid: i32,
    ) -> rskafka::client::partition::PartitionClient {
        use rskafka::client::partition::UnknownTopicHandling;
        let deadline = std::time::Instant::now() + Duration::from_secs(120);
        loop {
            // A fresh client per attempt: a held one answers the leader read from the metadata
            // it was built with, and no retry inside rskafka asks the broker again.
            match self
                .client()
                .await
                .partition_client(name, pid, UnknownTopicHandling::Retry)
                .await
            {
                Ok(pc) => return pc,
                Err(e) if std::time::Instant::now() < deadline => {
                    eprintln!("the leader of `{name}/{pid}` is not ready yet ({e:#}): retrying");
                    sleep_ms(250).await;
                }
                Err(e) => panic!("the leader of `{name}/{pid}`: {e:#}"),
            }
        }
    }

    /// Every record of the topic, partition by partition, in offset order.
    async fn records(&self, name: &str) -> Vec<Recd> {
        use rskafka::client::partition::OffsetAt;
        let pids = self.partitions(name).await;
        let mut out = Vec::new();
        for pid in pids {
            let pc = self.partition_client(name, pid).await;
            let mut offset = pc
                .get_offset(OffsetAt::Earliest)
                .await
                .unwrap_or_else(|e| panic!("the earliest offset of `{name}/{pid}`: {e:#}"));
            loop {
                let (recs, hw) = pc
                    .fetch_records(offset, 0..1_048_576, 500)
                    .await
                    .unwrap_or_else(|e| panic!("the records of `{name}/{pid}`: {e:#}"));
                if recs.is_empty() {
                    if hw <= offset {
                        break;
                    }
                    offset = hw;
                    continue;
                }
                for r in &recs {
                    out.push(Recd {
                        partition: pid,
                        offset: r.offset,
                        key: r.record.key.clone().map(|k| String::from_utf8(k).unwrap()),
                        value: serde_json::from_slice(r.record.value.clone().unwrap().as_slice())
                            .unwrap(),
                        headers: r
                            .record
                            .headers
                            .iter()
                            .map(|(k, v)| (k.clone(), String::from_utf8(v.clone()).unwrap()))
                            .collect(),
                    });
                }
                offset = recs.last().unwrap().offset + 1;
            }
        }
        out
    }
}

/// The shared broker's container, kept up when a test ends between its stop and its start.
struct BrokerRestart {
    down: bool,
}

impl BrokerRestart {
    fn new() -> Self {
        Self { down: false }
    }
    /// Stops the container (graceful, 5 s).
    fn stop(&mut self) {
        docker(&["stop", "-t", "5", KAFKA_CONTAINER]);
        self.down = true;
    }
    /// Starts it again: `docker start` returns when the process is launched, so the reader waits
    /// for `healthy` before it asks the broker anything.
    fn start(&mut self) {
        docker(&["start", KAFKA_CONTAINER]);
        self.down = false;
    }
    /// Waits for the started broker to report healthy on both counts: the container's own health
    /// check (compose asks `/v1/status/ready` every 2 s) and the broker's cluster health, which
    /// counts the leaderless partitions. Reading a partition while it has no leader is what the
    /// reader used to wait out for minutes.
    async fn healthy(&self) {
        let deadline = std::time::Instant::now() + Duration::from_secs(120);
        loop {
            let health = rpk_try("rpk cluster health", 10);
            if container_health() == "healthy" && health.as_deref().is_some_and(cluster_is_healthy)
            {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the broker did not report healthy in 120 s: {}",
                health
                    .as_deref()
                    .unwrap_or("`rpk cluster health` did not run")
            );
            sleep_ms(250).await;
        }
    }
}

impl Drop for BrokerRestart {
    fn drop(&mut self) {
        if self.down {
            let _ = std::process::Command::new("docker")
                .args(["start", KAFKA_CONTAINER])
                .status();
        }
    }
}

/// Every changed key arrives once, on the partition of its key, with its document and the `op`
/// header; an update appends a record, a delete appends one with an empty document.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kafka_every_key_arrives_once() {
    let root = need_db!();
    let broker = need_kafka!();
    let _lock = KAFKA_LOCK.lock().await;
    let k = Kafka::new(&broker).await;
    let topic = format!("lwf-kafka-every-{}", common::run_suffix());
    k.topic(&topic, 4).await;
    let db = Db::fresh(&root, "kafka_every").await;
    db.exec("CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(20), qty INT)")
        .await;
    tables(&db).await;
    db.target(
        "events",
        "kafka",
        &format!("kafka://{broker}/{topic}"),
        Some(KAFKA_EXPECT),
        "{}",
    )
    .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms) \
         VALUES ('orders', 'events', 'batch', ?, ?, 100)",
        (
            "SELECT id AS _key, sku, qty, NULL AS _op FROM orders WHERE id IN (:keys)",
            KAFKA_PUT,
        ),
    )
    .await;
    db.trigger("orders", "orders", Some("{{new.id}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;

    db.exec(
        "INSERT INTO orders VALUES (1,'A-1',3),(2,'B-2',1),(3,'C-3',5),(4,'D-4',2),(5,'E-5',9)",
    )
    .await;
    wait_for(Duration::from_secs(30), "the five records", || async {
        (k.records(&topic).await.len() == 5).then_some(())
    })
    .await;
    inst.quiet().await;
    let pids = k.partitions(&topic).await;
    let recs = k.records(&topic).await;
    assert_eq!(recs.len(), 5, "one record per key: {recs:?}");
    for (id, sku, qty) in [
        (1, "A-1", 3),
        (2, "B-2", 1),
        (3, "C-3", 5),
        (4, "D-4", 2),
        (5, "E-5", 9),
    ] {
        let key = id.to_string();
        let r = recs
            .iter()
            .find(|r| r.key.as_deref() == Some(key.as_str()))
            .unwrap();
        assert_eq!(
            r.partition,
            lazy_wire_fire::targets::kafka::partition_of(&key, &pids),
            "{key}: the partition is the murmur2 of the key mod the count"
        );
        assert_eq!(
            r.value,
            json!({"sku": sku, "qty": qty}),
            "{key}: the document"
        );
        assert_eq!(
            r.headers.get("op"),
            Some(&"upsert".to_string()),
            "{key}: the op header"
        );
    }

    // The partitions above are the ones lazywf chose. Here is the broker agreeing with them:
    // the same keys, produced by `rpk` with no partition chosen, land on the partitions
    // `partition_of` picks — so a key lazywf writes is where any other client's default
    // partitioner would put it.
    let ptopic = format!("lwf-kafka-parts-{}", common::run_suffix());
    k.topic(&ptopic, 4).await;
    let keys = ["1", "2", "3", "4", "5"];
    let pids = k.partitions(&ptopic).await;
    let mut want: Vec<(String, i32)> = keys
        .iter()
        .map(|k| {
            (
                k.to_string(),
                lazy_wire_fire::targets::kafka::partition_of(k, &pids),
            )
        })
        .collect();
    want.sort();
    // `rpk` reads the partitions at once, so the pairs come back in no particular order.
    let mut got = broker_partitions(&broker, &ptopic, &keys);
    got.sort();
    assert_eq!(
        got, want,
        "the broker's own partitioner chooses the same partitions"
    );
    k.drop_topic(&ptopic).await;

    db.exec("UPDATE orders SET qty = 4 WHERE id = 1").await;
    db.exec("UPDATE orders SET sku = 'C-3x', qty = 6 WHERE id = 3")
        .await;
    wait_for(Duration::from_secs(30), "the seven records", || async {
        (k.records(&topic).await.len() == 7).then_some(())
    })
    .await;
    inst.quiet().await;
    let recs = k.records(&topic).await;
    let by_key = |key: &str| -> Vec<&Recd> {
        recs.iter()
            .filter(|r| r.key.as_deref() == Some(key))
            .collect()
    };
    assert_eq!(by_key("1").len(), 2, "the update appends: {recs:?}");
    assert_eq!(
        by_key("1").last().unwrap().value,
        json!({"sku": "A-1", "qty": 4})
    );
    assert_eq!(by_key("3").len(), 2);
    assert_eq!(
        by_key("3").last().unwrap().value,
        json!({"sku": "C-3x", "qty": 6})
    );
    for key in ["2", "4", "5"] {
        assert_eq!(by_key(key).len(), 1, "{key} was not changed");
    }

    db.exec("DELETE FROM orders WHERE id = 2").await;
    wait_for(Duration::from_secs(30), "the eight records", || async {
        (k.records(&topic).await.len() == 8).then_some(())
    })
    .await;
    inst.quiet().await;
    let recs = k.records(&topic).await;
    let key2: Vec<&Recd> = recs
        .iter()
        .filter(|r| r.key.as_deref() == Some("2"))
        .collect();
    assert_eq!(key2.len(), 2, "the delete appends a record: {key2:?}");
    assert_eq!(key2[0].headers.get("op"), Some(&"upsert".to_string()));
    assert_eq!(key2[1].value, json!({}), "the delete's document is empty");
    assert_eq!(key2[1].headers.get("op"), Some(&"delete".to_string()));
    inst.stop().await;
    k.drop_topic(&topic).await;
}

/// A key fired one at a time keeps its order on its partition: one record per fire, in the
/// order of the fires, with the document of each.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kafka_ordering() {
    let root = need_db!();
    let broker = need_kafka!();
    let _lock = KAFKA_LOCK.lock().await;
    let k = Kafka::new(&broker).await;
    let topic = format!("lwf-kafka-order-{}", common::run_suffix());
    k.topic(&topic, 1).await;
    let db = Db::fresh(&root, "kafka_order").await;
    db.exec("CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(20), qty INT)")
        .await;
    tables(&db).await;
    db.target(
        "events",
        "kafka",
        &format!("kafka://{broker}/{topic}"),
        Some(KAFKA_EXPECT),
        "{}",
    )
    .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms) \
         VALUES ('orders', 'events', 'key', ?, ?, 100)",
        (
            "SELECT id AS _key, sku, qty FROM orders WHERE id IN (:keys)",
            KAFKA_PUT,
        ),
    )
    .await;
    db.trigger("orders", "orders", Some("{{new.id}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;

    db.exec("INSERT INTO orders VALUES (1, 'A-1', 3)").await;
    wait_for(Duration::from_secs(30), "the first record", || async {
        (!k.records(&topic).await.is_empty()).then_some(())
    })
    .await;
    inst.quiet().await;

    for (i, qty) in [4, 5].into_iter().enumerate() {
        db.exec(&format!("UPDATE orders SET qty = {qty} WHERE id = 1"))
            .await;
        let want = i + 2;
        wait_for(
            Duration::from_secs(30),
            &format!("the record {want}"),
            || async { (k.records(&topic).await.len() == want).then_some(()) },
        )
        .await;
        inst.quiet().await;
    }

    let recs = k.records(&topic).await;
    assert_eq!(recs.len(), 3, "one record per fire: {recs:?}");
    let mut offsets = Vec::new();
    for (i, r) in recs.iter().enumerate() {
        let qty = [3, 4, 5][i];
        assert_eq!(r.partition, 0, "{i}");
        assert_eq!(r.key, Some("1".to_string()), "{i}");
        assert_eq!(
            r.value,
            json!({"sku": "A-1", "qty": qty}),
            "{i}: the document of its fire"
        );
        offsets.push(r.offset);
    }
    assert!(
        offsets.windows(2).all(|w| w[0] < w[1]),
        "the offsets grow: {offsets:?}"
    );
    inst.stop().await;
    k.drop_topic(&topic).await;
}

/// A record the broker takes no (the topic's `max.message.bytes`) is refused alone: the batch it
/// travelled in is split until the record stands by itself, so the other keys of the flush
/// arrive, only the refused one is struck, the position moves on and `last_error` says why.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kafka_refusal() {
    let root = need_db!();
    let broker = need_kafka!();
    let _lock = KAFKA_LOCK.lock().await;
    let k = Kafka::new(&broker).await;
    let topic = format!("lwf-kafka-refusal-{}", common::run_suffix());
    k.topic(&topic, 1).await;
    // The topic takes 50000 bytes per record set (the target itself assumes the broker's
    // default 1 MiB, which is why the batch is produced at all): a record of 190000 is refused.
    docker(&[
        "exec",
        KAFKA_CONTAINER,
        "rpk",
        "topic",
        "alter-config",
        &topic,
        "--set",
        "max.message.bytes=50000",
        "--no-confirm",
        "-X",
        &format!("brokers={broker}"),
    ]);
    let db = Db::fresh(&root, "kafka_refusal").await;
    db.exec("CREATE TABLE orders (id INT PRIMARY KEY, payload MEDIUMTEXT)")
        .await;
    tables(&db).await;
    db.target(
        "events",
        "kafka",
        &format!("kafka://{broker}/{topic}"),
        Some(KAFKA_EXPECT),
        &json!({"compression": "none"}).to_string(),
    )
    .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms) \
         VALUES ('orders', 'events', 'batch', ?, ?, 100)",
        (
            "SELECT id AS _key, payload FROM orders WHERE id IN (:keys)",
            KAFKA_PUT,
        ),
    )
    .await;
    db.trigger("orders", "orders", Some("{{new.id}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;
    let start = binlog_end(&db).await;

    // One flush, one batch: the two small records travel with the too-large one.
    db.exec_params(
        "INSERT INTO orders VALUES (1, 'small'), (2, ?), (3, 'also small')",
        ("A".repeat(190_000),),
    )
    .await;
    let err = wait_for(
        Duration::from_secs(60),
        "the too-large record refused and the position moved on",
        || async {
            let (f, p, _, err) = db.status("orders").await?;
            let err = err?;
            (err.contains("`2` refused") && (f, p) >= start).then_some(err)
        },
    )
    .await;
    assert!(
        err.contains("MessageTooLarge") || err.contains("RecordListTooLarge"),
        "{err}"
    );

    // The batch was split until record 2 stood alone: its neighbours arrived, it did not. The
    // neighbours' visibility in the log is waited for (a fetch can lag the confirmed produce);
    // that the log holds exactly those two — and key 2's absence — stays the waited-for shape.
    let recs = wait_for(Duration::from_secs(30), "the two small records", || async {
        let recs = k.records(&topic).await;
        let keys: Vec<&str> = recs.iter().filter_map(|r| r.key.as_deref()).collect();
        (keys == ["1", "3"]).then_some(recs)
    })
    .await;
    assert_eq!(recs[0].value, json!({"payload": "small"}));
    assert_eq!(recs[1].value, json!({"payload": "also small"}));
    inst.stop().await;
    k.drop_topic(&topic).await;
}

/// The broker goes down (a restart, seen from lazywf): a key fired while it is down is not
/// lost; it arrives after the heal, with the document of its fire (at-least-once).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kafka_restart() {
    let root = need_db!();
    let broker = need_kafka!();
    let _lock = KAFKA_LOCK.lock().await;
    let mut restart = BrokerRestart::new();
    let k = Kafka::new(&broker).await;
    let topic = format!("lwf-kafka-restart-{}", common::run_suffix());
    k.topic(&topic, 1).await;
    let db = Db::fresh(&root, "kafka_restart").await;
    db.exec("CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(20), qty INT)")
        .await;
    tables(&db).await;
    db.target(
        "events",
        "kafka",
        &format!("kafka://{broker}/{topic}"),
        Some(KAFKA_EXPECT),
        "{}",
    )
    .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms) \
         VALUES ('orders', 'events', 'key', ?, ?, 100)",
        (
            "SELECT id AS _key, sku, qty FROM orders WHERE id IN (:keys)",
            KAFKA_PUT,
        ),
    )
    .await;
    db.trigger("orders", "orders", Some("{{new.id}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;

    db.exec("INSERT INTO orders VALUES (1, 'A-1', 3)").await;
    wait_for(Duration::from_secs(30), "the first record", || async {
        (!k.records(&topic).await.is_empty()).then_some(())
    })
    .await;
    inst.quiet().await;

    restart.stop();
    db.exec("INSERT INTO orders VALUES (2, 'B-2', 1)").await;
    // The engine holds key 2: its produce cannot reach the broker.
    wait_for(
        Duration::from_secs(30),
        "key 2 pending while the broker is down",
        || async {
            let s = inst.health.status();
            s["rules"]["orders"]["pending_keys"]
                .as_u64()
                .is_some_and(|n| n >= 1)
                .then_some(())
        },
    )
    .await;

    restart.start();
    // `docker start` only launches the process: wait for the broker's health check and for its
    // leaders before anyone reads, so the reader below meets a healed broker and not a
    // half-started one whose "no leader" answer it would then repeat from its own metadata.
    restart.healthy().await;
    // The reader after the heal: a client of its own per call, with short rskafka retries, so
    // every retry of `partition_client` asks the broker again.
    let k = Kafka::with_retry(&broker, 2).await;
    wait_for(Duration::from_secs(90), "key 2 after the heal", || async {
        k.records(&topic)
            .await
            .iter()
            .any(|r| r.key.as_deref() == Some("2"))
            .then_some(())
    })
    .await;
    inst.quiet().await;
    let recs = k.records(&topic).await;
    let by_key = |key: &str| -> Vec<&Recd> {
        recs.iter()
            .filter(|r| r.key.as_deref() == Some(key))
            .collect()
    };
    assert_eq!(
        by_key("1").len(),
        1,
        "key 1 fired before the cut, once: {recs:?}"
    );
    assert!(
        !by_key("2").is_empty(),
        "key 2 arrived after the heal: {recs:?}"
    );
    assert_eq!(
        by_key("2").last().unwrap().value,
        json!({"sku": "B-2", "qty": 1})
    );
    for r in &by_key("2") {
        assert_eq!(r.partition, 0);
    }
    inst.stop().await;
    k.drop_topic(&topic).await;
}

// ---------------------------------------------------------------------------------------------
// The kafka kind's PER-RECORD answers, against the in-process fake broker of
// `tests/common/kafka_broker.rs`. The tests above ask a real broker what it does; these tell a
// broker what to do, which is the only way to see the arms that a broker decides: a produce refused
// over one record of its batch, an answer whose offset `expect` will not have, a produce that is
// never answered at all, and an answer that cannot be matched to the request it answers. None of
// them touches the container, so they run wherever MySQL does — the default e2e set and CI with it.

/// The schema of the fake-broker tests: `orders`, a target of the `kafka` kind on the fake's
/// `orders` topic, and a rule that renders one record per key with its document and its `op` header.
/// `fire_per` is `batch` (the keys of a flush travel in one produce) or `key` (one produce each);
/// `timeout_ms` is the target's own limit on a partition step, and `expect` the check every taken
/// record is booked through.
async fn kafka_fake_setup(
    db: &Db,
    rule: &str,
    endpoint: &str,
    fire_per: &str,
    timeout_ms: u32,
    expect: Option<&str>,
) {
    db.exec("CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(20), qty INT)")
        .await;
    tables(db).await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_target (name, kind, endpoints, expect, vars, timeout_ms) \
         VALUES ('events', 'kafka', ?, ?, '{}', ?)",
        (endpoint, expect, timeout_ms),
    )
    .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms) \
         VALUES (?, 'events', ?, ?, ?, 100)",
        (
            rule,
            fire_per,
            "SELECT id AS _key, sku, qty, NULL AS _op FROM orders WHERE id IN (:keys)",
            KAFKA_PUT,
        ),
    )
    .await;
    db.trigger(rule, "orders", Some("{{new.id}}"), None).await;
}

/// The three keys every one of these tests fires in one flush.
const KAFKA_FAKE_ROWS: &str = "INSERT INTO orders VALUES (1,'A-1',3),(2,'B-2',1),(3,'C-3',5)";

/// The answer log as `(batch size, answer)` per produce — the shape a split, a wait or a cut
/// connection leaves, without the records each produce carried.
fn fake_shape(broker: &kafka_broker::KafkaBroker) -> Vec<(usize, kafka_broker::Answer)> {
    broker
        .produced()
        .iter()
        .map(|p| (p.records.len(), p.answer))
        .collect()
}

/// How many times each key arrived, as a plain map the assertions can name.
fn fake_arrivals(broker: &kafka_broker::KafkaBroker, counts: &[(&str, usize)]) -> bool {
    let mut want = std::collections::BTreeMap::new();
    for (k, n) in counts {
        want.insert(k.to_string(), *n);
    }
    broker.key_arrivals("orders") == want
}

/// The rule's status row, once its `last_error` carries `needle`. This is what the fake-broker tests
/// assert next, and it is a condition rather than a moment: `last_error` reaches the table on the
/// status cadence, along with the position beside it, so a fixed sleep in front of it is a race the
/// runner decides. (main's ci, the MariaDB 10.6.28 leg: a test that slept 1.5 s after the keys
/// landed then read `last_error: None` — the produce had been decided, the row had not been written.)
async fn wait_rule_verdict(
    db: &Db,
    rule: &str,
    needle: &str,
) -> (String, u64, String, Option<String>) {
    wait_for(
        Duration::from_secs(30),
        &format!("rule {rule}'s row to carry {needle:?} in `last_error`"),
        || async {
            db.status(rule)
                .await
                .filter(|(_, _, _, last)| last.as_deref().unwrap_or("").contains(needle))
        },
    )
    .await
}

/// The fake broker is under test too: every verdict below is an answer this peer chose, so one
/// test talks to it with rskafka's own client, with no database and no engine in the way. It pins
/// the four things the other tests rest on — the metadata lists what was declared (and sorts the
/// partitions it was given), a produce is answered with the offset the fake named, a produce is
/// refused with the code the fake named, and what the fake says it took is what the client sent,
/// headers and all, out of a compressed batch. If this test fails, the peer is not really answering
/// and the assertions of every test below mean nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn kafka_the_fake_broker_answers_rskafka_itself() {
    use rskafka::chrono::Utc;
    use rskafka::client::partition::{Compression, UnknownTopicHandling};
    use rskafka::client::ClientBuilder;
    use rskafka::record::Record;

    let b = kafka_broker::KafkaBroker::start().await;
    // Deliberately unsorted: the target picks a partition by position in the list the broker
    // gives, so the fake must sort them.
    b.partitioned("orders", &[1, 0]);
    b.on_produce(|p| {
        if p.has_key("big") {
            kafka_broker::Answer::Code(10) // MessageTooLarge
        } else {
            kafka_broker::Answer::AcceptAt { base: 7 }
        }
    });
    let endpoint = b.endpoint();
    let rec = |key: &str, body: &str| Record {
        key: Some(key.as_bytes().to_vec()),
        value: Some(body.as_bytes().to_vec()),
        headers: std::collections::BTreeMap::from([(
            "op".to_string(),
            "upsert".as_bytes().to_vec(),
        )]),
        timestamp: Utc::now(),
    };

    // Every step is bounded: a peer that does not answer its own client must fail the test rather
    // than sit on the suite.
    let (names, partitions, offsets, refused) =
        tokio::time::timeout(Duration::from_secs(60), async move {
            let client = ClientBuilder::new(vec![endpoint])
                .client_id("lwf-fake-check")
                .build()
                .await
                .expect("the fake answers ApiVersions");
            let topics = client
                .list_topics()
                .await
                .expect("the fake answers Metadata");
            let pc = client
                .partition_client("orders", 1, UnknownTopicHandling::Retry)
                .await
                .expect("the fake names a leader");
            let offsets = pc
                .produce(vec![rec("one", r#"{"sku":"A-1"}"#)], Compression::Zstd)
                .await
                .expect("the fake takes the batch");
            let refused = format!(
                "{:?}",
                pc.produce(vec![rec("big", "{}")], Compression::NoCompression)
                    .await
                    .unwrap_err()
            );
            let t = &topics[0];
            (
                t.name.clone(),
                t.partitions.iter().copied().collect::<Vec<i32>>(),
                offsets,
                refused,
            )
        })
        .await
        .expect("the fake answered its own client within a minute");

    assert_eq!(names, "orders");
    assert_eq!(partitions, [0, 1], "the declared partitions, sorted");
    assert_eq!(offsets, [7], "the client reports the offset the fake named");
    assert!(
        refused.contains("MessageTooLarge"),
        "the refused produce did not carry the code the fake named: {refused}"
    );

    // What the peer booked: the taken record, read out of a zstd batch, and nothing for the refused
    // one.
    let stored = b.stored("orders");
    assert_eq!(
        stored.len(),
        1,
        "the refused batch took nothing: {stored:?}"
    );
    assert_eq!(stored[0].partition, 1);
    assert_eq!(stored[0].offset, 7);
    assert_eq!(stored[0].key.as_deref(), Some("one"));
    assert_eq!(stored[0].value_str(), r#"{"sku":"A-1"}"#);
    assert_eq!(stored[0].header("op"), Some("upsert"));
    let produced = b.produced();
    assert_eq!(produced.len(), 2, "{produced:?}");
    assert!(produced[0].compressed, "the first batch went out zstd");
    assert!(!produced[1].compressed, "the second went out uncompressed");
}

/// A produce the broker refuses over ONE record of its batch (`MessageTooLarge`: a record set it
/// cannot take) says nothing about the batch's other records — it took none and named none. So the
/// target splits the group until the record stands by itself: the neighbours land on the first
/// attempt and only that key is struck. Driven here from the answer rather than from the record's
/// size: the fake refuses every batch that carries key 2.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kafka_an_error_code_answer_refuses_only_the_record_it_names() {
    let root = need_db!();
    let b = kafka_broker::KafkaBroker::start().await;
    b.topic("orders", 1);
    b.on_produce(|p| {
        if p.has_key("2") {
            kafka_broker::Answer::Code(10) // MessageTooLarge
        } else {
            kafka_broker::Answer::Accept
        }
    });
    let db = Db::fresh(&root, "kf_code").await;
    kafka_fake_setup(
        &db,
        "kf_code",
        &format!("kafka://{}/orders", b.endpoint()),
        "batch",
        3000,
        Some(KAFKA_EXPECT),
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;
    let start = binlog_end(&db).await;
    db.exec(KAFKA_FAKE_ROWS).await;
    let err = wait_for(
        Duration::from_secs(90),
        "key 2 refused by its own code and dropped",
        || async {
            let (f, p, _, last) = db.status("kf_code").await?;
            let last = last?;
            (last.contains("key `2` refused 5 times, dropped") && (f, p) >= start).then_some(last)
        },
    )
    .await;
    // The answer's own code, on the record it died in: by the fifth attempt only that record is
    // left in the batch, so it is position 0.
    assert!(err.contains("MessageTooLarge"), "{err}");
    assert!(err.contains("record 0"), "{err}");

    // The first attempt, produce by produce: the whole batch refused, its first half (key 1) taken,
    // its second half refused again, then the two records of that half apart — five produces, of
    // which only the two that named no refused key took anything.
    let shape = fake_shape(&b);
    assert_eq!(
        shape[..5],
        [
            (3, kafka_broker::Answer::Code(10)),
            (1, kafka_broker::Answer::Accept),
            (2, kafka_broker::Answer::Code(10)),
            (1, kafka_broker::Answer::Code(10)),
            (1, kafka_broker::Answer::Accept),
        ],
        "the batch was split until the refused record stood alone: {shape:?}"
    );
    assert!(
        b.produced()[0].compressed,
        "the batch went on the wire compressed, and the peer read the records out of it"
    );
    // Every later attempt carries the refused key alone (its neighbours are booked by now): one
    // produce per attempt, four of them, and then the key is given up for.
    assert_eq!(
        shape.len(),
        9,
        "the first attempt's 5 produces, then 4 of key 2 alone: {shape:?}"
    );
    assert!(
        shape[5..]
            .iter()
            .all(|s| *s == (1, kafka_broker::Answer::Code(10))),
        "a retry carried something but key 2: {shape:?}"
    );
    assert!(
        b.produced()[5..].iter().all(|p| p.has_key("2")),
        "a retry carried something but key 2"
    );

    // What the partition holds: the two neighbours, once each, in the order the split reached them,
    // at the offsets of a log that only ever moved forward. The refused record is not in it.
    let stored = b.stored("orders");
    assert_eq!(stored.len(), 2, "{stored:?}");
    assert_eq!(stored[0].key.as_deref(), Some("1"));
    assert_eq!(stored[0].json(), json!({"sku": "A-1", "qty": 3}));
    assert_eq!(stored[0].header("op"), Some("upsert"));
    assert_eq!(stored[0].offset, 0);
    assert_eq!(stored[1].key.as_deref(), Some("3"));
    assert_eq!(stored[1].json(), json!({"sku": "C-3", "qty": 5}));
    assert_eq!(
        stored[1].offset, 1,
        "the taken batches fill the partition in order"
    );
    assert!(
        fake_arrivals(&b, &[("1", 1), ("3", 1)]),
        "no key arrived twice, and key 2 never: {:?}",
        b.key_arrivals("orders")
    );

    // The reason the answer gave for THAT record is what the key was given up for, in the line that
    // says so (that line carries no schema, so the rule name attributes it).
    let dropped = warn_lines(&["undelivered", "rule=kf_code", "key=2", "MessageTooLarge"]);
    assert_eq!(dropped.len(), 1, "the code is not in the log: {dropped:?}");
    assert!(dropped[0].contains("strikes=5"), "{:?}", dropped[0]);
    inst.stop().await;
}

/// A refusal that is a property of the topic or the account rather than of one record
/// (`TopicAuthorizationFailed`) is shared by every record of the batch, and two things follow. The
/// target does not split it: a batch refused whole costs ONE produce per attempt, where the same
/// batch refused over one record costs five (the test above). And the engine does not strike the
/// keys: with nothing booked, a refusal that covers the whole flush says the template or the target
/// is at fault and not a key, so the keys wait instead of being given up at the fifth strike —
/// `judge_strikes` (`src/engine.rs:243`) and the README's "Undelivered keys" ("when a whole flush
/// is refused, the template or the target is at fault, and nothing is dropped").
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kafka_a_whole_batch_refusal_waits_and_costs_one_produce() {
    let root = need_db!();
    let b = kafka_broker::KafkaBroker::start().await;
    b.topic("orders", 1);
    b.answer(kafka_broker::Answer::Code(29)); // TopicAuthorizationFailed
    let db = Db::fresh(&root, "kf_batch").await;
    kafka_fake_setup(
        &db,
        "kf_batch",
        &format!("kafka://{}/orders", b.endpoint()),
        "batch",
        3000,
        Some(KAFKA_EXPECT),
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;
    let start = binlog_end(&db).await;
    db.exec(KAFKA_FAKE_ROWS).await;
    // Six attempts, which is one past the five that would have dropped the keys had they been
    // struck: the wait_for below cannot end until the sixth ask has been made.
    let err = wait_for(
        Duration::from_secs(90),
        "six attempts at the batch the broker refuses whole",
        || async {
            let (f, p, _, last) = db.status("kf_batch").await?;
            let last = last?;
            (b.produce_count() >= 6 && last.contains("TopicAuthorizationFailed") && (f, p) >= start)
                .then_some(last)
        },
    )
    .await;
    assert!(err.contains("TopicAuthorizationFailed"), "{err}");
    // One produce per attempt and every one of them the whole batch: the bound on splitting keeps a
    // refusal about the topic or the account from costing a produce per record.
    let shape = fake_shape(&b);
    assert!(shape.len() >= 6, "{shape:?}");
    assert!(
        shape
            .iter()
            .all(|s| *s == (3, kafka_broker::Answer::Code(29))),
        "a batch the broker refuses whole was split, or something else was asked: {shape:?}"
    );
    assert_eq!(b.stored_count("orders"), 0, "a refused batch takes nothing");
    // Nothing was given up for a key the broker refused along with its neighbours.
    let dropped = warn_lines(&["undelivered", "rule=kf_batch"]);
    assert!(
        dropped.is_empty(),
        "a whole-batch refusal struck a key: {dropped:?}"
    );
    inst.stop().await;
}

/// A code that is not a verdict on the records — `RequestTimedOut`: the broker did not say it took
/// them and did not say it refused them — leaves every record of the batch unbooked: no key is
/// struck, nothing is dropped, and the same keys go out again as one batch and land once each.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kafka_a_transient_code_answer_waits_and_is_sent_again() {
    let root = need_db!();
    let b = kafka_broker::KafkaBroker::start().await;
    b.topic("orders", 1);
    let first = Arc::new(std::sync::atomic::AtomicBool::new(true));
    {
        let first = first.clone();
        b.on_produce(move |_| {
            if first.swap(false, std::sync::atomic::Ordering::SeqCst) {
                kafka_broker::Answer::Code(7) // RequestTimedOut
            } else {
                kafka_broker::Answer::Accept
            }
        });
    }
    let db = Db::fresh(&root, "kf_wait").await;
    kafka_fake_setup(
        &db,
        "kf_wait",
        &format!("kafka://{}/orders", b.endpoint()),
        "batch",
        3000,
        Some(KAFKA_EXPECT),
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;
    let start = binlog_end(&db).await;
    db.exec(KAFKA_FAKE_ROWS).await;
    wait_for(
        Duration::from_secs(90),
        "the three keys, after the wait",
        || async { (b.stored_count("orders") == 3).then_some(()) },
    )
    .await;
    assert_eq!(
        fake_shape(&b),
        [
            (3, kafka_broker::Answer::Code(7)),
            (3, kafka_broker::Answer::Accept)
        ],
        "the batch waited and then went as a batch"
    );
    // The row's own verdict, waited for rather than slept past: `last_error` and the position beside
    // it arrive on the status cadence, so 1.5 s was a race the runner decided.
    let (f, p, _, _) = wait_rule_verdict(&db, "kf_wait", "RequestTimedOut").await;
    assert!(
        (f.clone(), p) >= start,
        "the position did not move on: {f}:{p}"
    );
    assert!(
        fake_arrivals(&b, &[("1", 1), ("2", 1), ("3", 1)]),
        "a waited-for key arrived twice, or not at all: {:?}",
        b.key_arrivals("orders")
    );
    let dropped = warn_lines(&["undelivered", "rule=kf_wait"]);
    assert!(
        dropped.is_empty(),
        "a transient answer dropped a key: {dropped:?}"
    );
    inst.stop().await;
}

/// `expect` holds the ANSWER to a per-record check, and the answer a produce gives is the offset
/// the broker named for that record. The fake puts every batch that carries key 2 at offset 5 and
/// the rule's `expect` will not have that offset: only that key is refused — by the target's own
/// check, not by the broker, which took the record every single time — while its neighbours land.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kafka_expect_refuses_the_record_at_the_offset_the_answer_named() {
    let root = need_db!();
    let b = kafka_broker::KafkaBroker::start().await;
    b.topic("orders", 1);
    b.on_produce(|p| {
        if p.has_key("2") {
            kafka_broker::Answer::AcceptAt { base: 5 }
        } else {
            kafka_broker::Answer::Accept
        }
    });
    let db = Db::fresh(&root, "kf_expect").await;
    // One key per fire: each record stands alone in its batch, so the base the fake names IS the
    // offset `expect` sees for it, and no other record can be handed that offset.
    kafka_fake_setup(
        &db,
        "kf_expect",
        &format!("kafka://{}/orders", b.endpoint()),
        "key",
        3000,
        Some("JSON_EXTRACT(body, '$.offset') <> 5"),
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;
    let start = binlog_end(&db).await;
    db.exec(KAFKA_FAKE_ROWS).await;
    let err = wait_for(
        Duration::from_secs(90),
        "key 2 refused by `expect` and dropped",
        || async {
            let (f, p, _, last) = db.status("kf_expect").await?;
            let last = last?;
            (last.contains("key `2` refused 5 times, dropped") && (f, p) >= start).then_some(last)
        },
    )
    .await;
    assert!(err.contains("`expect` not met"), "{err}");
    assert!(err.contains("$.offset"), "{err}");
    // Seven produces: five attempts at key 2, each answered at the poisoned offset, and one record
    // each for the neighbours, answered at the partition's own log end.
    let shape = fake_shape(&b);
    assert_eq!(
        shape
            .iter()
            .filter(|s| **s == (1, kafka_broker::Answer::AcceptAt { base: 5 }))
            .count(),
        5,
        "key 2 was answered at the poisoned offset once per attempt: {shape:?}"
    );
    assert_eq!(
        shape
            .iter()
            .filter(|s| **s == (1, kafka_broker::Answer::Accept))
            .count(),
        2,
        "the two neighbours were each answered once: {shape:?}"
    );
    assert_eq!(shape.len(), 7, "{shape:?}");
    // The broker took key 2 five times: a refusal by `expect` is the target's verdict on the answer,
    // and the records the answer named are in the partition regardless. The neighbours, once each.
    assert!(
        fake_arrivals(&b, &[("1", 1), ("2", 5), ("3", 1)]),
        "the broker took what `expect` refused: {:?}",
        b.key_arrivals("orders")
    );
    let at_five: Vec<i64> = b
        .stored("orders")
        .iter()
        .filter(|s| s.key.as_deref() == Some("2"))
        .map(|s| s.offset)
        .collect();
    assert_eq!(
        at_five,
        vec![5; 5],
        "every refused record at the named offset"
    );
    let dropped = warn_lines(&["undelivered", "rule=kf_expect", "key=2", "`expect` not met"]);
    assert_eq!(
        dropped.len(),
        1,
        "the refusal is not in the log: {dropped:?}"
    );
    assert!(dropped[0].contains("strikes=5"), "{:?}", dropped[0]);
    inst.stop().await;
}

/// A produce the broker leaves unanswered is decided by the target's own time limit, not by the
/// suite's: every record of the batch is left "not known to be in", the keys wait and go out again,
/// and the second answer lands them once. Nothing is struck and nothing is dropped, and the
/// unanswered request stays unanswered — the fake was told to say nothing and said nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kafka_a_produce_that_is_not_answered_waits_and_is_sent_again() {
    let root = need_db!();
    let b = kafka_broker::KafkaBroker::start().await;
    b.topic("orders", 1);
    let first = Arc::new(std::sync::atomic::AtomicBool::new(true));
    {
        let first = first.clone();
        b.on_produce(move |_| {
            if first.swap(false, std::sync::atomic::Ordering::SeqCst) {
                kafka_broker::Answer::Silence
            } else {
                kafka_broker::Answer::Accept
            }
        });
    }
    let db = Db::fresh(&root, "kf_silent").await;
    // The target's own limit, not the suite's: 700 ms of no answer is what ends the first attempt.
    kafka_fake_setup(
        &db,
        "kf_silent",
        &format!("kafka://{}/orders", b.endpoint()),
        "batch",
        700,
        Some(KAFKA_EXPECT),
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;
    let start = binlog_end(&db).await;
    db.exec(KAFKA_FAKE_ROWS).await;
    wait_for(
        Duration::from_secs(90),
        "the three keys, after the unanswered produce",
        || async { (b.stored_count("orders") == 3).then_some(()) },
    )
    .await;
    assert_eq!(
        fake_shape(&b),
        [
            (3, kafka_broker::Answer::Silence),
            (3, kafka_broker::Answer::Accept)
        ],
        "the batch was sent once into silence and once again"
    );
    // The row's own verdict on the unanswered produce, waited for rather than slept past:
    // `last_error` and the position beside it arrive on the status cadence, and the fixed 1.5 s in
    // front of them lost on a busy runner (main's ci, the MariaDB 10.6.28 leg, 2026-12-05:
    // "the target's own verdict is not in `last_error`: None", 165 passed / 1 failed).
    let (f, p, _, _) = wait_rule_verdict(&db, "kf_silent", "no produce answer within").await;
    assert!(
        (f.clone(), p) >= start,
        "the position did not move on: {f}:{p}"
    );
    assert!(
        fake_arrivals(&b, &[("1", 1), ("2", 1), ("3", 1)]),
        "a key was lost or sent twice: {:?}",
        b.key_arrivals("orders")
    );
    let dropped = warn_lines(&["undelivered", "rule=kf_silent"]);
    assert!(
        dropped.is_empty(),
        "an unanswered produce dropped a key: {dropped:?}"
    );
    inst.stop().await;
}

/// A produce whose connection is cut under the client is neither a refusal nor a verdict: rskafka
/// notices the broken stream, drops that connection and sends the same batch again on a new one. The
/// engine sees one call that succeeded and no key is struck; the only evidence the wire broke at all
/// is the broker's own log of the two produces — and the topic holds each record exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kafka_a_broken_connection_is_sent_again_on_a_new_one() {
    let root = need_db!();
    let b = kafka_broker::KafkaBroker::start().await;
    b.topic("orders", 1);
    let first = Arc::new(std::sync::atomic::AtomicBool::new(true));
    {
        let first = first.clone();
        b.on_produce(move |_| {
            if first.swap(false, std::sync::atomic::Ordering::SeqCst) {
                kafka_broker::Answer::HangUp
            } else {
                kafka_broker::Answer::Accept
            }
        });
    }
    let db = Db::fresh(&root, "kf_cut").await;
    kafka_fake_setup(
        &db,
        "kf_cut",
        &format!("kafka://{}/orders", b.endpoint()),
        "batch",
        3000,
        Some(KAFKA_EXPECT),
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;
    let start = binlog_end(&db).await;
    db.exec(KAFKA_FAKE_ROWS).await;
    wait_for(
        Duration::from_secs(90),
        "the three keys, after the cut connection",
        || async { (b.stored_count("orders") == 3).then_some(()) },
    )
    .await;
    assert_eq!(
        fake_shape(&b),
        [
            (3, kafka_broker::Answer::HangUp),
            (3, kafka_broker::Answer::Accept)
        ],
        "the batch was sent once into a cut connection and once again"
    );
    let produced = b.produced();
    assert_eq!(produced.len(), 2, "one action, two produces: {produced:?}");
    assert!(
        fake_arrivals(&b, &[("1", 1), ("2", 1), ("3", 1)]),
        "a cut connection lost or duplicated a record: {:?}",
        b.key_arrivals("orders")
    );
    // The engine never heard about the break: rskafka dropped the broken connection and sent the
    // same batch again inside the one call, so there is no failed produce for the engine to report
    // on and no key was struck. The two produces for one action are the only evidence it happened.
    // And an absent verdict is only evidence once the row is known to have been written AFTER the
    // action, which is what the 1.5 s sleep here never established: the cadence that writes
    // `last_error` runs longer than that, so a quiet row could have been merely an unwritten one.
    // What is waited for is the persist that moved the position past the rows this test inserted —
    // the row that attests the action — and the absences are read from that row.
    let (_, _, _, last) = wait_rule_past(&db, "kf_cut", &start).await;
    let last = last.as_deref().unwrap_or("");
    for failed in ["refused", "no produce answer", "not known to be complete"] {
        assert!(
            !last.contains(failed),
            "the engine was told about a produce its client healed: {last:?}"
        );
    }
    let dropped = warn_lines(&["undelivered", "rule=kf_cut"]);
    assert!(
        dropped.is_empty(),
        "a cut connection dropped a key: {dropped:?}"
    );
    inst.stop().await;
}

/// Three answers that took the batch but cannot be matched to the request they answer: another
/// topic's name, another partition's, and no partition at all. No offset can be read out of any of
/// them, so the records are "not known to be in" — which is exactly what the engine is built for:
/// they go out again and land, and the partition ends up holding each of them TWICE, once from the
/// answer nobody could read. That is at-least-once, shown rather than claimed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kafka_an_answer_the_client_cannot_match_is_not_a_loss() {
    let root = need_db!();
    let b = kafka_broker::KafkaBroker::start().await;
    b.topic("orders", 1);
    // Each key is answered wrongly once, by its own shape of wrong, and normally from then on.
    let wronged: Arc<Mutex<std::collections::BTreeSet<String>>> = Arc::default();
    {
        let wronged = wronged.clone();
        b.on_produce(move |p| {
            let key = p
                .records
                .first()
                .and_then(|r| r.key.clone())
                .unwrap_or_default();
            let wrong = match key.as_str() {
                "1" => kafka_broker::Answer::WrongTopic,
                "2" => kafka_broker::Answer::WrongPartition,
                "3" => kafka_broker::Answer::NoPartition,
                _ => return kafka_broker::Answer::Accept,
            };
            if wronged.lock().unwrap().insert(key) {
                wrong
            } else {
                kafka_broker::Answer::Accept
            }
        });
    }
    let db = Db::fresh(&root, "kf_unmatch").await;
    // One key per fire, so each of the three shapes of wrong answer belongs to one record.
    kafka_fake_setup(
        &db,
        "kf_unmatch",
        &format!("kafka://{}/orders", b.endpoint()),
        "key",
        3000,
        Some(KAFKA_EXPECT),
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;
    let start = binlog_end(&db).await;
    db.exec(KAFKA_FAKE_ROWS).await;
    wait_for(
        Duration::from_secs(90),
        "each key twice: the unmatchable answer and the one that landed",
        || async { (b.key_arrivals("orders").values().copied().sum::<usize>() == 6).then_some(()) },
    )
    .await;
    // No sleep in front of the produce log: a produce is in it before its record can be on the
    // partition, so the six arrivals the wait above just saw already put all six produces there.
    let produced = b.produced();
    assert_eq!(
        produced.len(),
        6,
        "one unmatchable answer and one good one per key: {produced:?}"
    );
    for (key, answer) in [
        ("1", kafka_broker::Answer::WrongTopic),
        ("2", kafka_broker::Answer::WrongPartition),
        ("3", kafka_broker::Answer::NoPartition),
    ] {
        let wrong: Vec<&kafka_broker::Produced> = produced
            .iter()
            .filter(|p| p.answer == answer && p.has_key(key))
            .collect();
        assert_eq!(
            wrong.len(),
            1,
            "{key} was not answered by {answer:?} exactly once"
        );
        assert_eq!(
            produced
                .iter()
                .filter(|p| p.answer == kafka_broker::Answer::Accept && p.has_key(key))
                .count(),
            1,
            "{key} did not land exactly once after the unmatchable answer"
        );
    }
    assert!(
        fake_arrivals(&b, &[("1", 2), ("2", 2), ("3", 2)]),
        "the partition does not hold each key twice: {:?}",
        b.key_arrivals("orders")
    );
    // The verdict on the unmatchable answers, waited for rather than slept past: it reaches the row
    // on the status cadence, together with the position beside it.
    let (f, p, _, _) = wait_rule_verdict(&db, "kf_unmatch", "not known to be complete").await;
    assert!(
        (f.clone(), p) >= start,
        "the position did not move on: {f}:{p}"
    );
    let dropped = warn_lines(&["undelivered", "rule=kf_unmatch"]);
    assert!(
        dropped.is_empty(),
        "an unreadable answer dropped a key: {dropped:?}"
    );
    inst.stop().await;
}

/// A topic the broker does not list is refused BEFORE any produce: the metadata read is the whole
/// check (the target never creates a topic), and the answer says which topic the target asked for.
/// The refusal covers every key of the flush at once, so nothing is booked and no key is struck —
/// the keys wait, with `last_error` naming the target's own mistake, instead of being given up at
/// the fifth strike (`judge_strikes`, `src/engine.rs:243`; README, "Undelivered keys"). No record
/// reaches the wire.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kafka_a_topic_the_broker_does_not_list_refuses_before_any_produce() {
    let root = need_db!();
    let b = kafka_broker::KafkaBroker::start().await;
    // The broker is up and serves a topic; it simply has no `orders`.
    b.topic("other", 1);
    let db = Db::fresh(&root, "kf_ntopic").await;
    kafka_fake_setup(
        &db,
        "kf_ntopic",
        &format!("kafka://{}/orders", b.endpoint()),
        "batch",
        3000,
        Some(KAFKA_EXPECT),
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;
    let start = binlog_end(&db).await;
    db.exec(KAFKA_FAKE_ROWS).await;
    let err = wait_for(
        Duration::from_secs(90),
        "the missing topic named in `last_error`",
        || async {
            let (f, p, _, last) = db.status("kf_ntopic").await?;
            let last = last?;
            (last.contains("the topic `orders` is unknown to the broker") && (f, p) >= start)
                .then_some(last)
        },
    )
    .await;
    // The name in the message is the one the target was pointed at, and the sentence says the
    // target does not create topics: this is a configuration the operator can fix.
    assert!(err.contains("orders"), "{err}");
    assert!(err.contains("does not create"), "{err}");
    // The whole check was the metadata read: the target asked the broker what topics it has, and
    // produced nothing.
    let (api_versions, metadata, produces) = b.requests();
    assert!(
        api_versions >= 1 && metadata >= 1,
        "the topic check never reached the broker: {api_versions} ApiVersions, {metadata} Metadata"
    );
    assert_eq!(
        produces, 0,
        "a topic the broker does not list is never produced to"
    );
    assert_eq!(b.stored_count("orders"), 0);
    let dropped = warn_lines(&["undelivered", "rule=kf_ntopic"]);
    assert!(
        dropped.is_empty(),
        "an unknown topic gave a key up: {dropped:?}"
    );
    inst.stop().await;
}

// ---------------------------------------------------------------------------------------------
// The servicebus kind against RabbitMQ 4 speaking AMQP 1.0 (`LAZYWF_TEST_SERVICEBUS=
// 127.0.0.1:34610`, the compose `amqp` profile's RabbitMQ: its 5672 answers both 0-9-1 and 1.0
// and picks by itself, and 34610 is that port published for this kind). RabbitMQ has no `$cbs`
// node, so the SAS path cannot run here: the target connects with SASL PLAIN (`vars.username`,
// `vars.password`), which is what a broker that is not Service Bus takes. The queue is declared
// and read over AMQP 0-9-1 with lapin, as the `amqp` tests do: what arrives is the target's own
// message seen from the other protocol of the same broker.

/// The rendered action: one message per key (message i takes key i), each with its document.
const SB_PUT: &str = r#"POST / HTTP/1.1
Content-Type: application/json

{"messages": [{{#each docs}}{"value": {{json doc}}}{{#unless @last}}, {{/unless}}{{/each}}]}"#;

/// The target's `expect`: the send answered with the entity the message went to.
const SB_EXPECT: &str = "JSON_EXTRACT(body, '$.entity') IS NOT NULL";

/// The broker's `host:port`, when the suite has one.
fn servicebus_broker() -> Option<String> {
    common::queues::queue_endpoint("the servicebus tests", "LAZYWF_TEST_SERVICEBUS")
}

macro_rules! need_servicebus {
    () => {
        match servicebus_broker() {
            Some(b) => b,
            None => return,
        }
    };
}

/// One test at a time on the shared broker (the restart test stops it).
static SB_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// The shared RabbitMQ of the suite (the compose project `lazywf-test`).
const SB_CONTAINER: &str = "lazywf-test-rabbitmq-1";

/// The password of the broker's test user, by reference as the kind demands it.
const SB_PW_VAR: &str = "LWF_TEST_SB_PW";

/// The container's health as the compose health check sees it (`rabbitmq-diagnostics -q ping`).
fn sb_container_health() -> String {
    std::process::Command::new("docker")
        .args([
            "inspect",
            "--format",
            "{{.State.Health.Status}}",
            SB_CONTAINER,
        ])
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_default()
}

/// The shared RabbitMQ container, kept up when a test ends between its stop and its start.
struct SbRestart {
    down: bool,
}

impl SbRestart {
    fn new() -> Self {
        Self { down: false }
    }
    /// Stops the container (graceful: what the broker holds is meant to survive).
    fn stop(&mut self) {
        docker(&["stop", "-t", "10", SB_CONTAINER]);
        self.down = true;
    }
    fn start(&mut self) {
        docker(&["start", SB_CONTAINER]);
        self.down = false;
    }
    /// Waits for the started broker to answer its own health check.
    async fn healthy(&self) {
        wait_for(
            Duration::from_secs(120),
            "the broker healthy again",
            || async { (sb_container_health() == "healthy").then_some(()) },
        )
        .await;
    }
}

impl Drop for SbRestart {
    fn drop(&mut self) {
        if self.down {
            let _ = std::process::Command::new("docker")
                .args(["start", SB_CONTAINER])
                .status();
        }
    }
}

/// One message of a queue as the test reads it over AMQP 0-9-1.
#[derive(Debug, Clone)]
struct SbMsg {
    message_id: String,
    content_type: String,
    durable: bool,
    body: Value,
}

/// The test's view of the broker: declares its queue and reads it back. One connection per call,
/// so a broker that went away and came back is met with a fresh one.
struct Sbus {
    url: String,
}

impl Sbus {
    fn new(broker: &str) -> Sbus {
        Sbus {
            url: format!("amqp://lwftest:lwftest@{broker}/%2f"),
        }
    }

    async fn channel(&self) -> Option<lapin::Channel> {
        let conn = lapin::Connection::connect(&self.url, lapin::ConnectionProperties::default())
            .await
            .ok()?;
        conn.create_channel().await.ok()
    }

    /// (Re)creates the durable queue, empty: a rerun does not see an earlier run's messages.
    async fn declare(&self, queue: &str) {
        use lapin::options::{QueueDeclareOptions, QueueDeleteOptions};
        let conn = lapin::Connection::connect(&self.url, lapin::ConnectionProperties::default())
            .await
            .unwrap();
        let chan = conn.create_channel().await.unwrap();
        chan.queue_delete(queue.into(), QueueDeleteOptions::default())
            .await
            .ok();
        chan.queue_declare(
            queue.into(),
            QueueDeclareOptions {
                durable: true,
                ..Default::default()
            },
            lapin::types::FieldTable::default(),
        )
        .await
        .unwrap();
    }

    /// How many messages the queue holds now (a passive declare); `None` while the broker is
    /// down or the queue is gone.
    async fn depth(&self, queue: &str) -> Option<u32> {
        use lapin::options::QueueDeclareOptions;
        let chan = self.channel().await?;
        chan.queue_declare(
            queue.into(),
            QueueDeclareOptions {
                passive: true,
                ..Default::default()
            },
            lapin::types::FieldTable::default(),
        )
        .await
        .ok()
        .map(|q| q.message_count())
    }

    /// Every message waiting on the queue now, taken (acked) from it.
    async fn take(&self, queue: &str) -> Vec<SbMsg> {
        use lapin::options::BasicGetOptions;
        let Some(chan) = self.channel().await else {
            return Vec::new();
        };
        let mut out = Vec::new();
        loop {
            let Ok(Some(m)) = chan
                .basic_get(queue.into(), BasicGetOptions { no_ack: true })
                .await
            else {
                return out;
            };
            let d = m.delivery;
            let p = &d.properties;
            out.push(SbMsg {
                message_id: p
                    .message_id()
                    .as_ref()
                    .map(|s| s.to_string())
                    .unwrap_or_default(),
                content_type: p
                    .content_type()
                    .as_ref()
                    .map(|s| s.to_string())
                    .unwrap_or_default(),
                durable: *p.delivery_mode() == Some(2),
                body: serde_json::from_slice(&d.data).unwrap_or(Value::Null),
            });
        }
    }
}

/// Reads the queue into `seen` (a `take` acks, so what was read must be kept) and returns
/// everything seen so far.
async fn sb_read(sb: &Sbus, queue: &str, seen: &std::sync::Mutex<Vec<SbMsg>>) -> Vec<SbMsg> {
    let mut new = sb.take(queue).await;
    let mut all = seen.lock().unwrap();
    if !new.is_empty() {
        all.append(&mut new);
    }
    all.clone()
}

/// Waits until `n` messages have arrived on the queue and returns them all.
async fn sb_arrived(sb: &Sbus, queue: &str, n: usize) -> Vec<SbMsg> {
    let seen = std::sync::Mutex::new(Vec::new());
    wait_for(
        Duration::from_secs(60),
        &format!("{n} servicebus messages on {queue}"),
        || async {
            let all = sb_read(sb, queue, &seen).await;
            (all.len() >= n).then_some(all)
        },
    )
    .await
}

/// The target row: one endpoint, plain TLS (a local broker may be plain), SASL PLAIN as the
/// kind's own vars demand them (`vars.password` by reference only).
async fn sb_target(db: &Db, broker: &str, queue: &str, extra_vars: Value) {
    std::env::set_var(SB_PW_VAR, "lwftest");
    let mut vars = json!({"username": "lwftest", "password": format!("env://{SB_PW_VAR}")});
    if let Some(extra) = extra_vars.as_object() {
        vars.as_object_mut().unwrap().extend(extra.clone());
    }
    db.exec_params(
        "INSERT INTO lazy_wire_fire_target (name, kind, endpoints, tls, expect, vars, timeout_ms) \
         VALUES ('sb', 'servicebus', ?, 'off', ?, ?, 8000)",
        (
            format!("sb://{broker}/queues/{queue}"),
            SB_EXPECT,
            vars.to_string(),
        ),
    )
    .await;
}

/// The rule that turns every changed order into one message of the action.
async fn sb_rule(db: &Db, fire_per: &str) {
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms) \
         VALUES ('orders', 'sb', ?, ?, ?, 100)",
        (
            fire_per,
            "SELECT id AS _key, sku, qty FROM orders WHERE id IN (:keys)",
            SB_PUT,
        ),
    )
    .await;
    db.trigger("orders", "orders", Some("{{new.id}}"), None)
        .await;
}

/// Every changed key arrives once, as its own message, with its document, the JSON content type
/// and a durable header; `vars.dedup` puts the key-and-content id on the wire.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn servicebus_every_key_arrives_once() {
    let root = need_db!();
    let broker = need_servicebus!();
    let _lock = SB_LOCK.lock().await;
    let sb = Sbus::new(&broker);
    let queue = format!("lwf-sb-every-{}", common::run_suffix());
    sb.declare(&queue).await;
    let db = Db::fresh(&root, "sb_every").await;
    db.exec("CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(20), qty INT)")
        .await;
    tables(&db).await;
    sb_target(&db, &broker, &queue, json!({"dedup": true})).await;
    sb_rule(&db, "batch").await;
    let inst = Instance::ready(config(&db, &[])).await;
    let start = binlog_end(&db).await;

    db.exec(
        "INSERT INTO orders VALUES (1,'A-1',3),(2,'B-2',1),(3,'C-3',5),(4,'D-4',2),(5,'E-5',9)",
    )
    .await;
    let got = sb_arrived(&sb, &queue, 5).await;
    assert_eq!(got.len(), 5, "nothing arrives twice: {got:?}");
    let docs = [
        ("1", "A-1", 3),
        ("2", "B-2", 1),
        ("3", "C-3", 5),
        ("4", "D-4", 2),
        ("5", "E-5", 9),
    ];
    let of = |key: &str| -> Vec<SbMsg> {
        got.iter()
            .filter(|g| {
                g.body.get("sku").and_then(Value::as_str)
                    == Some(docs.iter().find(|d| d.0 == key).unwrap().1)
            })
            .cloned()
            .collect()
    };
    for (key, sku, qty) in docs {
        let m = &of(key);
        assert_eq!(m.len(), 1, "key {key} arrives once: {got:?}");
        assert_eq!(m[0].body, json!({"sku": sku, "qty": qty}), "key {key}");
        assert_eq!(m[0].content_type, "application/json", "key {key}");
        assert!(m[0].durable, "key {key}: the message is durable");
    }
    // `vars.dedup`: the id is the hex sha256 of key + NUL + value, so it is 64 hex characters
    // and two keys holding the same document still differ (the id is not only the content).
    for m in &got {
        // First of all: the document has to be the body a consumer of the entity reads. The
        // rest of the test is worthless if it is not, and a `Data` section that arrived as
        // something else would otherwise only show up as a key "not arriving".
        assert!(
            m.body.get("sku").and_then(Value::as_str).is_some(),
            "the document is the body of the message: {m:?}"
        );
        assert_eq!(m.message_id.len(), 64, "dedup id: {m:?}");
        assert!(
            m.message_id
                .chars()
                .all(|c| c.is_ascii_digit() || ('a'..='f').contains(&c)),
            "dedup id is hex: {m:?}"
        );
    }
    assert_eq!(
        got.iter()
            .map(|m| m.message_id.clone())
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        5,
        "the ids are distinct per key: {got:?}"
    );
    inst.quiet().await;
    // The status row appears when the engine next saves its position, which is its own cadence
    // — so it is waited for, not assumed. And nothing failed on the way.
    let (f, p, _, err) = wait_for(
        Duration::from_secs(30),
        "the status row of the rule",
        || async { db.status("orders").await },
    )
    .await;
    let shown = format!("{f}:{p} {}", err.as_deref().unwrap_or("no error"));
    assert!(
        (f, p) > start,
        "the position has moved past the insert: {shown}"
    );
    assert!(err.is_none(), "nothing failed: {shown}");
    inst.stop().await;
}

/// One message the entity will not take is refused alone: its own strike, while its neighbours
/// of the same action go through. Here the refusal is the target's own size check — a value over
/// the entity's `vars.max_message_size` never goes on the wire, because the broker would only
/// refuse it with a this-message condition.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn servicebus_refusal() {
    let root = need_db!();
    let broker = need_servicebus!();
    let _lock = SB_LOCK.lock().await;
    let sb = Sbus::new(&broker);
    let queue = format!("lwf-sb-refusal-{}", common::run_suffix());
    sb.declare(&queue).await;
    let db = Db::fresh(&root, "sb_refusal").await;
    db.exec("CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(20), payload TEXT)")
        .await;
    tables(&db).await;
    // The entity takes 200 bytes a message: keys 1 and 3 fit, key 2 does not.
    sb_target(&db, &broker, &queue, json!({"max_message_size": 200})).await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms) \
         VALUES ('orders', 'sb', 'batch', ?, ?, 100)",
        (
            "SELECT id AS _key, sku, payload FROM orders WHERE id IN (:keys)",
            SB_PUT,
        ),
    )
    .await;
    db.trigger("orders", "orders", Some("{{new.id}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;
    let start = binlog_end(&db).await;

    db.exec_params(
        "INSERT INTO orders VALUES (1, 'A-1', 'small'), (2, 'B-2', ?), (3, 'C-3', 'also small')",
        ("B".repeat(400),),
    )
    .await;
    let err = wait_for(
        Duration::from_secs(60),
        "the over-size message refused and the position moved on",
        || async {
            let (f, p, _, err) = db.status("orders").await?;
            let err = err?;
            (err.contains("`2` refused") && (f, p) >= start).then_some(err)
        },
    )
    .await;
    assert!(err.contains("maximum"), "{err}");

    let got = sb_arrived(&sb, &queue, 2).await;
    let skus: Vec<Option<&str>> = got
        .iter()
        .map(|g| g.body.get("sku").and_then(Value::as_str))
        .collect();
    assert_eq!(
        skus,
        [Some("A-1"), Some("C-3")],
        "the two small messages arrive: {got:?}"
    );
    inst.stop().await;
}

/// The broker goes down and comes back: the messages already in the entity are still there
/// (durable queue, durable messages), and a key fired while the broker was down is not lost — it
/// arrives after the heal, once, with the document of its fire.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn servicebus_restart() {
    let root = need_db!();
    let broker = need_servicebus!();
    let _lock = SB_LOCK.lock().await;
    let mut restart = SbRestart::new();
    let sb = Sbus::new(&broker);
    let queue = format!("lwf-sb-restart-{}", common::run_suffix());
    sb.declare(&queue).await;
    let db = Db::fresh(&root, "sb_restart").await;
    db.exec("CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(20), qty INT)")
        .await;
    tables(&db).await;
    sb_target(&db, &broker, &queue, json!({})).await;
    sb_rule(&db, "batch").await;
    let inst = Instance::ready(config(&db, &[])).await;

    db.exec("INSERT INTO orders VALUES (1,'A-1',3),(2,'B-2',1),(3,'C-3',5)")
        .await;
    wait_for(
        Duration::from_secs(60),
        "the first three in the entity",
        || async { (sb.depth(&queue).await == Some(3)).then_some(()) },
    )
    .await;
    inst.quiet().await;

    restart.stop();
    db.exec("INSERT INTO orders VALUES (4,'D-4',2),(5,'E-5',9)")
        .await;
    // The engine holds keys 4 and 5: their send cannot reach the broker.
    wait_for(
        Duration::from_secs(30),
        "keys 4 and 5 pending while the broker is down",
        || async {
            let s = inst.health.status();
            s["rules"]["orders"]["pending_keys"]
                .as_u64()
                .is_some_and(|n| n >= 1)
                .then_some(())
        },
    )
    .await;

    restart.start();
    restart.healthy().await;
    let got = sb_arrived(&sb, &queue, 5).await;
    inst.quiet().await;
    for m in &got {
        assert!(
            m.body.get("sku").and_then(Value::as_str).is_some(),
            "the document is the body of the message: {m:?}"
        );
    }
    let by_sku = |sku: &str| -> usize {
        got.iter()
            .filter(|g| g.body.get("sku").and_then(Value::as_str) == Some(sku))
            .count()
    };
    for sku in ["A-1", "B-2", "C-3"] {
        assert_eq!(by_sku(sku), 1, "{sku} survived the restart once: {got:?}");
    }
    // The stop is a kill in mid-wire and the kind is at-least-once: a send whose bytes the
    // broker took before it died has no answer coming back to the engine, so the retry
    // after the heal sends those keys again. The keys of the in-flight batch may each read
    // twice — and only they; nothing else may duplicate, and none may be missing.
    for sku in ["D-4", "E-5"] {
        let n = by_sku(sku);
        assert!(
            (1..=2).contains(&n),
            "{sku} must arrive after the heal, and only its own in-flight send may make \
             it appear twice: {got:?}"
        );
    }
    assert_eq!(
        got.iter()
            .filter(|g| g.body.get("qty").and_then(Value::as_i64) == Some(1))
            .count(),
        1,
        "key 2's document as it was when it fired: {got:?}"
    );
    inst.stop().await;
}

/// Commits the commit fence has written for lazywf (0 before the first one; the table is made by
/// the first flush).
async fn fence_count(db: &Db) -> u64 {
    let mut c = db.conn().await;
    let r: Result<Option<u64>, _> = c
        .exec_first(
            "SELECT n FROM lazy_wire_fire_fence WHERE id = ?",
            ("lazywf",),
        )
        .await;
    c.disconnect().await.ok();
    r.ok().flatten().unwrap_or(0)
}

/// Binlog events of `file` from `from`: (position, event type, info).
async fn binlog_events(db: &Db, file: &str, from: u64) -> Vec<(u64, String, String)> {
    let mut c = db.conn().await;
    let rows: Vec<(String, u64, String, u32, u64, String)> = c
        .query(format!("SHOW BINLOG EVENTS IN '{file}' FROM {from}"))
        .await
        .unwrap();
    c.disconnect().await.ok();
    rows.into_iter().map(|r| (r.1, r.2, r.5)).collect()
}

/// The Table_map info of `table` in `schema` (`table_id: 12 (schema.table)`).
fn table_info(schema: &str, table: &str) -> String {
    format!("({schema}.{table})")
}

/// A binlog event of a transaction the engine reads as foreign for the instance in `schema`: a
/// table but its own status and fence tables (the same table names in another schema are another
/// instance's, and foreign), or a statement other than the `BEGIN` of an autocommit transaction.
fn foreign(event: &(u64, String, String), schema: &str) -> bool {
    let (_, kind, info) = event;
    match kind.as_str() {
        "Table_map" => {
            !(info.contains(&table_info(schema, "lazy_wire_fire_status"))
                || info.contains(&table_info(schema, "lazy_wire_fire_fence")))
        }
        "Query" => !info.starts_with("BEGIN"),
        _ => false,
    }
}

/// MySQL without GTIDs (the commit fence): one write per flush boundary, never per row, and
/// the fence's own binlog transactions move no rule position.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commit_fence_writes_per_flush_and_moves_no_position() {
    let root = need_db!();
    let db = Db::fresh(&root, "fence").await;
    // The commit fence is for MySQL without GTIDs; GTID servers and MariaDB use their own paths.
    let mut c = db.conn().await;
    let mode: Option<String> = c
        .query_first("SELECT @@GLOBAL.gtid_mode")
        .await
        .unwrap_or(None);
    let oc: Option<String> = c
        .query_first("SELECT @@GLOBAL.binlog_order_commits")
        .await
        .unwrap_or(None);
    c.disconnect().await.ok();
    if mode.as_deref() != Some("OFF") {
        eprintln!(
            "gtid_mode is not OFF (MySQL without GTIDs only): skipping the commit fence test"
        );
        return;
    }
    // The `mysql80-noorder` variant (compose profile `fences`) is MySQL 8.0 without GTIDs too,
    // but commits there are NOT in binlog order: the probe answers Unordered and the fence
    // writes nothing on purpose (the `commit_fence_not_ordered_waits_the_delay` test reads that
    // server directly), so the full suite running on it skips this per-boundary-write check.
    if oc.is_some_and(|v| v == "0" || v.eq_ignore_ascii_case("OFF")) {
        eprintln!(
            "binlog_order_commits is OFF (the no-order variant): the commit fence writes no rows \
             here by design: skipping the commit fence test"
        );
        return;
    }
    db.exec("CREATE TABLE items (id INT PRIMARY KEY, v INT)")
        .await;
    db.exec("CREATE TABLE other (n INT)").await;
    tables(&db).await;
    let mock = Mock::start().await;
    mock.respond(|_| (200, "{}".into()));
    db.target("hook", "http", &mock.url(), None, "{}").await;
    db.exec("INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES ('i', 'hook', 'POST /i HTTP/1.1\n\n{{join keys \",\"}}', 50)")
        .await;
    db.trigger("i", "items", Some("{{new.id}}"), None).await;
    let start = binlog_end(&db).await;
    let inst = Instance::ready(config(&db, &[])).await;

    // One change at a time: each flush is a boundary of its own, so each writes the fence once.
    let n0 = fence_count(&db).await;
    for i in 1..=5 {
        db.exec(&format!("INSERT INTO items VALUES ({i}, 0)")).await;
        wait_for(Duration::from_secs(15), "a flush", || async {
            (mock.requests().len() >= i).then_some(())
        })
        .await;
        inst.quiet().await;
    }
    let n1 = fence_count(&db).await;
    assert_eq!(n1 - n0, 5, "one fence write per flush");

    // The rule's position may pass this instance's fence write only over a foreign transaction. The
    // suite runs other instances on this server at the same time (in other schemas, with the same
    // table names): their transactions are foreign to this one, and the engine moves past them.
    // So the check is on the binlog, for this schema's tables only: a position past one of our
    // fence writes with nothing foreign in between would mean the fence moved it.
    let (file, p1, _, _) = db.status("i").await.expect("status row");
    assert_eq!(file, start.0, "the test window stays in one binlog file");
    let events = binlog_events(&db, &start.0, start.1).await;
    let fence_table = table_info(&db.schema, "lazy_wire_fire_fence");
    let fences: Vec<u64> = events
        .iter()
        .filter(|e| e.1 == "Table_map" && e.2.contains(&fence_table))
        .map(|e| e.0)
        .collect();
    assert!(
        fences.len() >= 5,
        "the fence writes are in the binlog: {fences:?}"
    );
    if let Some(last) = fences.iter().copied().filter(|&f| f < p1).max() {
        if !events
            .iter()
            .any(|e| e.0 > last && e.0 < p1 && foreign(e, &db.schema))
        {
            // Diagnostic (kept for the next failure): every event from the fence write to the
            // position, and the fence writes the binlog holds (all schemas).
            eprintln!("fence writes in the binlog (table_map positions): {fences:?}");
            eprintln!("events from {last} to {p1} (position, type, info):");
            for e in events.iter().filter(|e| e.0 >= last && e.0 <= p1) {
                eprintln!("  {} {} {}", e.0, e.1, e.2);
            }
            panic!(
                "the position {p1} passed the fence write at {last} with no foreign transaction between"
            );
        }
    }

    // A foreign change does move it past the fence writes.
    db.exec("INSERT INTO other VALUES (1)").await;
    let end = binlog_end(&db).await;
    wait_for(
        Duration::from_secs(15),
        "the position to pass a foreign change",
        || async {
            let (f, p, _, _) = db.status("i").await?;
            (f == end.0 && p >= end.1).then_some(())
        },
    )
    .await;

    // A burst in one transaction is one flush and one write, not one per row.
    let before = fence_count(&db).await;
    let rows: Vec<String> = (100..150).map(|i| format!("({i}, 0)")).collect();
    db.exec(&format!("INSERT INTO items VALUES {}", rows.join(",")))
        .await;
    wait_for(Duration::from_secs(15), "the burst", || async {
        let all: String = mock.requests().iter().map(|r| r.body.clone()).collect();
        (100..150)
            .all(|k| all.contains(&k.to_string()))
            .then_some(())
    })
    .await;
    inst.quiet().await;
    let burst = fence_count(&db).await - before;
    assert!(
        (1..50).contains(&burst),
        "{burst} fence writes for a burst of 50 rows"
    );
    inst.stop().await;
}

// ---------------------------------------------------------------------------------------------
// The visibility fence's own arms, and a reset step that fails and tries again (coverage PR-3).
//
// `action::fence` decides, per flush, which of four waits the flush pays: a GTID set the server
// has to report executed, the flavor's consistent-snapshot position when that position is a
// watermark of committed transactions, one autocommit row of the commit fence when the server
// commits in binlog order, and `LAZYWF_VISIBILITY_DELAY_MS` when none of those apply. Every one of
// them is an answer about the SERVER's start-up configuration, so a test of an arm needs a server
// started with that setting — never a `SET GLOBAL` on a shared server. Three of the four are
// reachable on the run's own server (GTIDs are on there, and a direct call can name any GTID set);
// the two that are not — `binlog_order_commits=OFF`, and a MariaDB with no binary log to report a
// snapshot position from — are compose services of the `fences` profile (`mysql80-noorder` on
// 34185, `mariadb1011-nobin` on 34191) and their tests say so and skip when the port answers
// nothing:
//
// ```text
// docker compose -p lazywf-test -f docker-compose.test.yml --profile fences \
//   up -d --wait mysql80-noorder mariadb1011-nobin
// ```
//
// Where an arm is reachable on the run's own server the test calls `action::fence` directly: the
// wait does not read the binlog or the rule, and `Env`, `Env::new` and `fence` are `pub` — asking
// it about a position, rather than driving a whole engine to a flush and hoping the flush lands on
// the arm under test, is how the arms are separated at all.

/// The fence table name the engine installs at startup (`model::FENCE`), installed here for a
/// direct `action::fence` call. `fence::set_table` is a `OnceLock` whose first call wins, and both
/// set the same name, so the order of an engine test and a direct call in one process cannot
/// matter.
fn fence_table() {
    lazyview::fence::set_table(lazy_wire_fire::model::FENCE);
}

/// An `action::Env` for a direct `action::fence` call on `dsn`: the five arguments the engine
/// builds for its own flushes, with one pool serving both accounts (a fence reads only server
/// state and its own table). The caller is done with it: `pool.disconnect().await`.
fn fence_env(
    dsn: &str,
    flavor: lazyview::source::Flavor,
    delay: Duration,
) -> lazy_wire_fire::action::Env {
    fence_table();
    let pool = mysql_async::Pool::new(mysql_async::Opts::from_url(dsn).unwrap());
    lazy_wire_fire::action::Env::new(pool.clone(), pool, flavor, delay, 4)
}

/// One direct `action::fence` call for the boundary `(file, pos)`, with GTID set `gtid`: the
/// result as text and how long the wait took. The elapsed time is what tells a fence that waited
/// for the server from one that gave up and slept `LAZYWF_VISIBILITY_DELAY_MS`, so a test sets the
/// delay far from the arm's own timing and reads this.
async fn fence_call(
    env: &lazy_wire_fire::action::Env,
    file: &str,
    pos: u64,
    gtid: Option<String>,
) -> (Result<(), String>, Duration) {
    let started = std::time::Instant::now();
    let r = lazy_wire_fire::action::fence(
        env,
        &lazy_wire_fire::action::FenceSpec {
            gtid,
            pos: lazyview::source::Position {
                file: file.to_string(),
                pos,
            },
        },
    )
    .await;
    (r.map_err(|e| format!("{e:#}")), started.elapsed())
}

/// The flavor of the server behind `db`, as the engine detects it at connect: `VERSION()` plus
/// `@@GLOBAL.version_comment`, which is how Percona tells itself from MySQL.
async fn server_flavor(db: &Db) -> lazyview::source::Flavor {
    let mut c = db.conn().await;
    let version: String = c.query_first("SELECT VERSION()").await.unwrap().unwrap();
    let comment: Option<String> = c
        .query_first("SELECT @@GLOBAL.version_comment")
        .await
        .unwrap_or(None);
    quit(c).await;
    lazyview::source::Flavor::from_version_comment(&version, comment.as_deref().unwrap_or(""))
}

/// A root DSN for `port` on the same host the run's server is on: the fence variants are compose
/// services of the same file, started with different arguments.
fn root_at(root: &str, port: u16) -> String {
    let (head, _) = root
        .rsplit_once(':')
        .expect("a root DSN of the form scheme://user:pw@host:port");
    format!("{head}:{port}")
}

/// A server of compose's `fences` profile, and the four answers about itself the fence branches on.
/// `None`: nothing answers at that port (`make servers` and CI do not start the profile) or the
/// server there is not the flavor the test is written for — in both cases the test says so and
/// skips rather than asserting against a server it did not start.
struct Variant {
    root: String,
    flavor: lazyview::source::Flavor,
    log_bin: String,
    gtid_mode: String,
    order_commits: String,
}

impl Variant {
    /// The same server as a `Db` of its own, in schema `lwf_<name>` (the harness drops the schema
    /// names it can read from `Db::fresh` calls in `tests/`, so this one is cleaned up too).
    async fn db(&self, name: &str) -> Db {
        Db::fresh(&self.root, name).await
    }
}

/// Reads a `fences`-profile server up on `port`: whether it is MariaDB (`mariadb`) or not, and
/// what it says about `log_bin`, `gtid_mode` and `binlog_order_commits` (empty for a variable the
/// server does not have, as MariaDB has no `binlog_order_commits`).
async fn variant(root: &str, port: u16, mariadb: bool) -> Option<Variant> {
    let cand = root_at(root, port);
    if !server_up(&cand).await {
        return None;
    }
    let dsn = format!("{cand}/?prefer_socket=false");
    let mut c = mysql_async::Conn::new(mysql_async::Opts::from_url(&dsn).ok()?)
        .await
        .ok()?;
    let version: Option<String> = c.query_first("SELECT VERSION()").await.unwrap_or(None);
    let log_bin: Option<String> = c
        .query_first("SELECT @@GLOBAL.log_bin")
        .await
        .unwrap_or(None);
    let gtid_mode: Option<String> = c
        .query_first("SELECT @@GLOBAL.gtid_mode")
        .await
        .unwrap_or(None);
    let order_commits: Option<String> = c
        .query_first("SELECT @@GLOBAL.binlog_order_commits")
        .await
        .unwrap_or(None);
    let comment: Option<String> = c
        .query_first("SELECT @@GLOBAL.version_comment")
        .await
        .unwrap_or(None);
    quit(c).await;
    let version = version?;
    if version.to_lowercase().contains("mariadb") != mariadb {
        return None;
    }
    Some(Variant {
        root: cand,
        flavor: lazyview::source::Flavor::from_version_comment(
            &version,
            comment.as_deref().unwrap_or(""),
        ),
        log_bin: log_bin.unwrap_or_default(),
        gtid_mode: gtid_mode.unwrap_or_default(),
        order_commits: order_commits.unwrap_or_default(),
    })
}

/// Whether any server answers at `root` within 3 s.
async fn server_up(root: &str) -> bool {
    let dsn = format!("{root}/?prefer_socket=false");
    let Ok(opts) = mysql_async::Opts::from_url(&dsn) else {
        return false;
    };
    match tokio::time::timeout(Duration::from_secs(3), mysql_async::Conn::new(opts)).await {
        Ok(Ok(c)) => {
            quit(c).await;
            true
        }
        _ => false,
    }
}

/// A MariaDB with the binary log on, to fence on: the run's own server when the suite runs against
/// MariaDB, and the compose `mariadb1011` service (34111) when it runs against MySQL and that
/// service is up — which `make servers` and the coverage job both leave up. `None`: nothing to
/// fence on in this process, so the test skips.
async fn mariadb_root(root: &str) -> Option<String> {
    for cand in [root.to_string(), root_at(root, 34111)] {
        if !server_up(&cand).await {
            continue;
        }
        let dsn = format!("{cand}/?prefer_socket=false");
        let Ok(mut c) = mysql_async::Conn::new(mysql_async::Opts::from_url(&dsn).ok()?).await
        else {
            continue;
        };
        let version: Option<String> = c.query_first("SELECT VERSION()").await.unwrap_or(None);
        let log_bin: Option<String> = c
            .query_first("SELECT @@GLOBAL.log_bin")
            .await
            .unwrap_or(None);
        quit(c).await;
        let committed_log = log_bin.as_deref() == Some("1");
        if version.is_some_and(|v| v.to_lowercase().contains("mariadb")) && committed_log {
            return Some(cand);
        }
    }
    None
}

/// `SHOW GLOBAL STATUS LIKE '<name>'` as a number; absent or unparsable: 0. `name` is a literal of
/// the test, so the statement holds nothing but the test's own text.
async fn global_status(db: &Db, name: &str) -> u64 {
    let mut c = db.conn().await;
    let rows: Vec<(String, String)> = c
        .query(format!(
            "SHOW GLOBAL STATUS LIKE '{}'",
            name.replace('\'', "''")
        ))
        .await
        .unwrap_or_default();
    quit(c).await;
    rows.into_iter()
        .next()
        .and_then(|(_, v)| v.parse().ok())
        .unwrap_or(0)
}

/// The account of a fence test: a name of its own, the grants its arm needs, and a DSN to it. The
/// fence reads `@@GLOBAL` variables (no privilege), counts its own table in `information_schema`
/// (any grant on the schema makes the schema visible) and then creates or writes the fence table —
/// which is the privilege a test withholds to make the arm fail.
async fn fence_user(db: &Db, user: &str, pw: &str, root: &str, grants: &str) -> String {
    db.exec(&format!("DROP USER IF EXISTS '{user}'@'%'")).await;
    db.exec(&format!("CREATE USER '{user}'@'%' IDENTIFIED BY '{pw}'"))
        .await;
    db.exec(&format!(
        "GRANT {grants} ON `{}`.* TO '{user}'@'%'",
        db.schema
    ))
    .await;
    let (scheme, rest) = root.split_once("://").unwrap();
    let host = rest.rsplit_once('@').map_or(rest, |(_, h)| h);
    format!(
        "{scheme}://{user}:{pw}@{host}/{}/?prefer_socket=false",
        db.schema
    )
}

/// The GTID wait says no. `action::fence` asks the server to wait 5 s for the transaction the
/// flush covers; the answer `1` means it gave up, and the fence refuses the flush rather than let
/// a read start before the transaction it covers is visible — the rule's position does not move,
/// so the flush runs again and no key is lost. The set here is one no server has ever executed
/// (a UUID nobody generated), which is the same answer a transaction still in flight gives, and it
/// is the only arm of the wait the suite can name: the `0` arm (visible) is what every flush of
/// every MySQL test on this server already pays, so it is not proved twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fence_bails_when_a_gtid_never_becomes_visible() {
    let root = need_db!();
    let db = Db::fresh(&root, "fegtid").await;
    let flavor = server_flavor(&db).await;
    let mode: Option<String> = {
        let mut c = db.conn().await;
        let m: Option<String> = c
            .query_first("SELECT @@GLOBAL.gtid_mode")
            .await
            .unwrap_or(None);
        quit(c).await;
        m
    };
    if !flavor.is_mysql_family() || mode.as_deref() != Some("ON") {
        eprintln!(
            "not a MySQL-family server with GTIDs on ({flavor:?} / {mode:?}): the GTID wait is \
             only that server's: skipping"
        );
        return;
    }
    let (file, pos) = binlog_end(&db).await;
    // A delay longer than the wait's own 5 s: nothing here can look like the fallback.
    let env = fence_env(&db.dsn, flavor, Duration::from_secs(30));
    let never = "11111111-2222-3333-4444-555555555555:1".to_string();
    let (r, took) = fence_call(&env, &file, pos, Some(never.clone())).await;
    env.pool.disconnect().await.ok();
    let err = r.expect_err("a transaction no server has executed does not become visible");
    assert!(err.contains("not visible after 5 s"), "{err}");
    assert!(
        err.contains("11111111-2222-3333-4444-555555555555"),
        "the line names the transaction it waited for: {err}"
    );
    assert!(
        took >= Duration::from_secs(4),
        "the server's own 5 s wait, not a quick refusal: {took:?}"
    );
    assert!(
        took < Duration::from_secs(20),
        "it gave up at the wait's deadline, not at the 30 s delay: {took:?}"
    );
    assert_eq!(
        fence_count(&db).await,
        0,
        "the GTID arm decides before the commit fence's table is ever made"
    );
}

/// A GTID set the server will not parse is not a flush the fence can approve by waiting: the
/// statement errors (ER 1772 for a malformed set), the fence notes that at DEBUG — it is the
/// server's answer, not a fault of the rule — and goes on to the commit fence, which writes one
/// row per flush boundary and none at all for a boundary it has already fenced. The three calls are
/// the three arms of `commit_fence`'s write: a new boundary writes, the same boundary again is
/// `already_fenced`, the next boundary writes again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fence_falls_to_the_commit_fence_on_a_malformed_gtid() {
    let root = need_db!();
    let db = Db::fresh(&root, "fegbad").await;
    let flavor = server_flavor(&db).await;
    let (mode, oc) = {
        let mut c = db.conn().await;
        let mode: Option<String> = c
            .query_first("SELECT @@GLOBAL.gtid_mode")
            .await
            .unwrap_or(None);
        let oc: Option<String> = c
            .query_first("SELECT @@GLOBAL.binlog_order_commits")
            .await
            .unwrap_or(None);
        quit(c).await;
        (mode, oc)
    };
    if !flavor.is_mysql_family() || mode.as_deref() != Some("ON") {
        eprintln!("not a MySQL-family server with GTIDs on: skipping the malformed-GTID test");
        return;
    }
    let ordered = oc
        .as_deref()
        .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("ON"));
    if !ordered {
        eprintln!(
            "binlog_order_commits is {oc:?}: this test reads the commit fence's writes, which \
             need ordered commits: skipping"
        );
        return;
    }
    let (file, p1) = binlog_end(&db).await;
    let env = fence_env(&db.dsn, flavor, Duration::from_secs(2));
    let bad = "this is not a gtid set".to_string();

    let (r, _) = fence_call(&env, &file, p1, Some(bad.clone())).await;
    assert!(
        r.is_ok(),
        "the fence took over from the unusable wait: {r:?}"
    );
    assert_eq!(
        fence_count(&db).await,
        1,
        "the boundary is fenced by one row of the fence table"
    );

    // The same boundary again: the probe is remembered for the connection and the boundary is the
    // one already fenced, so this call touches neither the table nor the delay.
    let (r, took) = fence_call(&env, &file, p1, Some(bad.clone())).await;
    assert!(r.is_ok(), "{r:?}");
    assert!(
        took < Duration::from_millis(1500),
        "already fenced: neither a second write nor the 2 s delay: {took:?}"
    );
    assert_eq!(fence_count(&db).await, 1, "one write per boundary");

    // A new boundary writes again.
    db.tick().await;
    let (f2, p2) = binlog_end(&db).await;
    let (r, _) = fence_call(&env, &f2, p2, Some(bad)).await;
    assert!(r.is_ok(), "{r:?}");
    env.pool.disconnect().await.ok();
    assert_eq!(
        fence_count(&db).await,
        2,
        "the next boundary is a write of its own"
    );
}

/// A probe the server refuses is not a flush the engine loses: the account may read the schema and
/// the server's variables but not create, so `fence::probe`'s `CREATE TABLE` is refused (ER 1142),
/// the fence remembers the connection as one it cannot fence on, says why once, and the flush waits
/// `LAZYWF_VISIBILITY_DELAY_MS` instead. The refusal is the point: a fence that could not be exact
/// degrades to the delay rather than failing the flush or pretending to be exact. The boundary is
/// asked for with no GTID set — the answer a MySQL server without GTIDs gives every transaction, and
/// equivalent to the malformed set of the test above: either way the flush reaches the commit fence
/// because the exact wait was not available, and what the fence then does with the connection does
/// not depend on which of the two brought it here.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fence_probe_failure_falls_back_to_the_delay() {
    let root = need_db!();
    let db = Db::fresh(&root, "feprobe").await;
    let flavor = server_flavor(&db).await;
    if !flavor.is_mysql_family() {
        eprintln!(
            "MariaDB fences on its snapshot position, never on the commit fence: skipping the \
             probe-failure test"
        );
        return;
    }
    let user = "lwf_feprobe";
    let dsn = fence_user(&db, user, "probe-pw", &root, "SELECT").await;
    logs();
    let (file, pos) = binlog_end(&db).await;
    let env = fence_env(&dsn, flavor, Duration::from_millis(400));
    let (r, took) = fence_call(&env, &file, pos, None).await;
    let w = warn_lines(&["commit fence probe failed", "lwf_feprobe"]);
    env.pool.disconnect().await.ok();
    db.exec(&format!("DROP USER '{user}'@'%'")).await;

    assert!(
        r.is_ok(),
        "an inexact fence is a delay, not a failed flush: {r:?}"
    );
    assert!(
        took >= Duration::from_millis(400),
        "the flush paid LAZYWF_VISIBILITY_DELAY_MS: {took:?}"
    );
    assert_eq!(
        w.len(),
        1,
        "one WARN for the refused probe, naming the account: {w:?}"
    );
    assert!(w[0].contains("CREATE"), "the probe failed on: {}", w[0]);
    assert!(w[0].contains("1142"), "the server's own refusal: {}", w[0]);
    assert_eq!(
        fence_count(&db).await,
        0,
        "the probe that was refused created no table"
    );
}

/// The write of an exact fence failing, rather than the probe: the fence table is there (created by
/// the account that administers the schema, so the probe sees it and answers that commits are
/// ordered), and it is the fence's own `INSERT` the server refuses (ER 1142). Two calls at one
// boundary say two things: both paid the delay, because a fence whose write was refused did NOT
/// mark the boundary fenced — the next flush must try again rather than trust a binlog event that
/// was never written — and the WARN for the cause is one line, whatever the number of flushes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fence_write_failure_falls_back_to_the_delay() {
    let root = need_db!();
    let db = Db::fresh(&root, "fewrite").await;
    let flavor = server_flavor(&db).await;
    if !flavor.is_mysql_family() {
        eprintln!("not the MySQL family: the commit fence is not this server's: skipping");
        return;
    }
    let oc = {
        let mut c = db.conn().await;
        let oc: Option<String> = c
            .query_first("SELECT @@GLOBAL.binlog_order_commits")
            .await
            .unwrap_or(None);
        quit(c).await;
        oc
    };
    let ordered = oc
        .as_deref()
        .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("ON"));
    if !ordered {
        eprintln!(
            "binlog_order_commits is {oc:?}: the write of the commit fence is only reached where \
             commits are in binlog order: skipping"
        );
        return;
    }
    db.exec(&format!(
        "CREATE TABLE {} (`id` VARCHAR(64) NOT NULL PRIMARY KEY, `n` BIGINT UNSIGNED NOT NULL) \
         ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
        lazy_wire_fire::model::FENCE
    ))
    .await;
    let user = "lwf_fewrite";
    // CREATE, so the probe is satisfied by the table that is already there, and nothing else: the
    // fence's own row change is what the account is refused.
    let dsn = fence_user(&db, user, "write-pw", &root, "CREATE").await;
    logs();
    let (file, pos) = binlog_end(&db).await;
    let env = fence_env(&dsn, flavor, Duration::from_millis(400));
    let (r1, t1) = fence_call(&env, &file, pos, None).await;
    let (r2, t2) = fence_call(&env, &file, pos, None).await;
    let w = warn_lines(&["commit fence write failed", "lwf_fewrite"]);
    env.pool.disconnect().await.ok();
    db.exec(&format!("DROP USER '{user}'@'%'")).await;

    assert!(
        r1.is_ok() && r2.is_ok(),
        "a refused write degrades: {r1:?} / {r2:?}"
    );
    assert!(
        t1 >= Duration::from_millis(400) && t2 >= Duration::from_millis(400),
        "both flushes waited the delay: a refused write leaves the boundary unfenced: {t1:?} / {t2:?}"
    );
    assert_eq!(w.len(), 1, "one WARN per cause, not one per flush: {w:?}");
    assert!(w[0].contains("1142"), "the server's own refusal: {}", w[0]);
    assert_eq!(
        fence_count(&db).await,
        0,
        "the refused write left the fence table empty"
    );
}

/// MariaDB's own fence: its consistent-snapshot position is a watermark of committed
/// transactions, so `action::fence` opens a snapshot and reads the pair back, and the flush may
/// read as soon as that pair has reached the boundary it covers. Three calls, one Env: a boundary
/// the server has passed is visible at once (the pair is read, the memo records that the server
/// reports it, and the delay — set longer here than the loop's whole 5 s — is never slept); a
/// boundary the server will never reach is refused at the loop's deadline, naming the position; and
/// a boundary reached afterwards is fenced again at once, which is what the memoization of the
/// server's answer buys.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mariadb_snapshot_fence_waits_and_bails() {
    let root = need_db!();
    let Some(mari) = mariadb_root(&root).await else {
        eprintln!(
            "no MariaDB with the binary log on answers (this run is against MySQL and nothing is \
             listening on the mariadb1011 service's port 34111): skipping"
        );
        return;
    };
    let db = Db::fresh(&mari, "fesnap").await;
    let flavor = server_flavor(&db).await;
    if flavor != lazyview::source::Flavor::MariaDb {
        eprintln!("{flavor:?} at {mari}: the snapshot fence is MariaDB's: skipping");
        return;
    }
    let env = fence_env(&db.dsn, flavor, Duration::from_secs(30));

    // (a) The position the server is at is visible to a snapshot started now.
    let (file, pos) = binlog_end(&db).await;
    let (r, took) = fence_call(&env, &file, pos, None).await;
    assert!(r.is_ok(), "the server's own position is visible: {r:?}");
    assert!(
        took < Duration::from_secs(2),
        "the snapshot said so, not the 30 s delay: {took:?}"
    );

    // (b) A position past the end of the binlog: the loop asks until its 5 s are up and says what
    // it was waiting for. An `Err` is the whole point — the delay path answers `Ok`, so a fence
    // that had fallen back would have hidden the unreachable position.
    let (file, _) = binlog_end(&db).await;
    let (r, took) = fence_call(&env, &file, u64::MAX / 4, None).await;
    let err = r.expect_err("a position the server has not reached is not visible");
    assert!(err.contains("not visible after 5 s"), "{err}");
    assert!(err.contains(&file), "the line names the position: {err}");
    assert!(
        took >= Duration::from_secs(4) && took < Duration::from_secs(10),
        "the loop's own deadline, not the 30 s delay and not a quick give-up: {took:?}"
    );

    // (c) The server's answer is remembered: a reachable boundary after the failure is fenced at
    // once, so the failure did not put the connection out of use.
    db.tick().await;
    let (f2, p2) = binlog_end(&db).await;
    let (r, took) = fence_call(&env, &f2, p2, None).await;
    env.pool.disconnect().await.ok();
    assert!(r.is_ok(), "the fence is still fencing: {r:?}");
    assert!(
        took < Duration::from_secs(2),
        "the position, the pair and the memo again: {took:?}"
    );
}

/// A server that reports no consistent-snapshot pair has ruled itself out as a fence: MariaDB
/// without the binary log answers the pair with an empty file, and the fence notes that once
/// (`snapshot_fence = 2`) and stops opening snapshots for the life of the instance. The evidence is
/// the server's own counter: the first fence opened a transaction (`Com_begin` moved) and the
/// second opened none at all, while both paid the delay it fell back to.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn snapshot_fence_falls_back_when_the_server_reports_no_pair() {
    let root = need_db!();
    let Some(v) = variant(&root, 34191, true).await else {
        eprintln!(
            "nothing answers as a MariaDB on 34191 (compose profile `fences`, service \
             `mariadb1011-nobin`: make servers does not start it): skipping"
        );
        return;
    };
    if v.log_bin != "0" {
        eprintln!("the server on 34191 has log_bin = {}: skipping", v.log_bin);
        return;
    }
    let db = v.db("feno").await;
    let env = fence_env(&db.dsn, v.flavor, Duration::from_secs(1));
    // What the boundary is does not matter to this arm: the server's answer about the snapshot is
    // the empty file that rules the fence out before the position is compared.
    let begins = global_status(&db, "Com_begin").await;
    let (r, took) = fence_call(&env, "mysql-bin.000001", 4, None).await;
    assert!(r.is_ok(), "the fence degrades to the delay: {r:?}");
    assert!(
        took >= Duration::from_secs(1),
        "no pair, so the delay: {took:?}"
    );
    let after_first = global_status(&db, "Com_begin").await;
    assert!(
        after_first > begins,
        "the loop opened a transaction before the empty pair gave the answer away: \
         {begins} -> {after_first}"
    );

    // The second fence of the same instance asks the server nothing: no transaction is opened.
    let (r, took) = fence_call(&env, "mysql-bin.000001", 4, None).await;
    env.pool.disconnect().await.ok();
    assert!(r.is_ok(), "{r:?}");
    assert!(
        took >= Duration::from_secs(1) && took < Duration::from_secs(4),
        "the delay only, and not the 5 s of a loop the memo closed: {took:?}"
    );
    assert_eq!(
        global_status(&db, "Com_begin").await,
        after_first,
        "the second fence opened no transaction at all: the server's answer is remembered"
    );
}

/// The commit fence on the one server whose probe sees `binlog_order_commits` present and `OFF`
/// (MySQL started without it, which cannot coexist with GTIDs — so this server has neither). With
/// commits not in binlog order, a row of the fence would return before the transactions it is
/// supposed to have waited for are committed, so the fence writes nothing at all, says why once, and
/// the flush waits the delay. The absence is what is proved: no fence table in this schema, and no
/// wait that could have been the commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commit_fence_not_ordered_waits_the_delay() {
    let root = need_db!();
    let Some(v) = variant(&root, 34185, false).await else {
        eprintln!(
            "nothing answers as MySQL on 34185 (compose profile `fences`, service \
             `mysql80-noorder`: make servers does not start it): skipping"
        );
        return;
    };
    if v.gtid_mode != "OFF"
        || !(v.order_commits == "0" || v.order_commits.eq_ignore_ascii_case("OFF"))
    {
        eprintln!(
            "the server on 34185 says gtid_mode = {} / binlog_order_commits = {}: skipping",
            v.gtid_mode, v.order_commits
        );
        return;
    }
    let db = v.db("fenord").await;
    let (file, pos) = binlog_end(&db).await;
    logs();
    let env = fence_env(&db.dsn, v.flavor, Duration::from_secs(1));
    // The WARN of this cause names no schema and no account (it is about a server variable), so the
    // test attributes it by what it owns: the count of that line before and after a call of its
    // own, on a server no other test of this file reads.
    let before = warn_lines(&["binlog_order_commits is OFF"]).len();
    let (r, took) = fence_call(&env, &file, pos, None).await;
    let after = warn_lines(&["binlog_order_commits is OFF"]).len();
    env.pool.disconnect().await.ok();

    assert!(
        r.is_ok(),
        "unordered commits are the fence's no, not a failed flush: {r:?}"
    );
    assert!(
        took >= Duration::from_secs(1) && took < Duration::from_secs(4),
        "the delay, and neither the GTID nor the snapshot loop: {took:?}"
    );
    assert!(
        after > before,
        "one WARN saying why there is no commit fence: {before} -> {after} lines"
    );
    assert_eq!(
        fence_count(&db).await,
        0,
        "commits out of binlog order: a fence row would be a lie, so none is written"
    );
}

/// A reset step the target refuses is not a reset that gave up. A `500` is a transient failure, so
/// the step stays the step it was — the reset does not skip ahead and does not start over from a
/// step that already ran — and the same step is sent again after the reset's backoff. What the
/// target sees is the evidence: the refused request twice, the first answer a refusal, the second
/// the one that counted; and the run continues through the steps after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failing_reset_step_retries_with_backoff() {
    let root = need_db!();
    let db = Db::fresh(&root, "fstp").await;
    db.exec("CREATE TABLE items (id INT PRIMARY KEY, v INT)")
        .await;
    db.exec("INSERT INTO items VALUES (1,1),(2,2),(3,3),(4,4),(5,5)")
        .await;
    tables(&db).await;
    let mock = Mock::start().await;
    // The first request for the `once` step is refused; the step's second attempt is answered.
    // Arrivals and answers are counted apart: a refusal arrived, it was never delivered.
    let arrived = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let answered_ok = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (a, o) = (arrived.clone(), answered_ok.clone());
    mock.respond(move |r| {
        if r.path == "/fstp/c" {
            if a.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                return (500, "not now".into());
            }
            o.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        (200, "{}".into())
    });
    db.target("hook", "http", &mock.url(), None, "{}").await;
    let steps = json!([
        {"once": true, "template": "POST /fstp/c HTTP/1.1\n\n"},
        {"for_each": "snapshot"}
    ]);
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, selects, snapshot_keys_sql, template, reset_steps, debounce_ms) \
         VALUES ('fstp', 'hook', 'SELECT id AS _key, v FROM items WHERE id IN (:keys)', \
         'SELECT id AS _key FROM items', \
         'POST /fstp/bulk HTTP/1.1\n\n{{#each docs}}{{key}}={{doc.v}};{{/each}}', ?, 100)",
        (steps.to_string(),),
    )
    .await;
    db.trigger("fstp", "items", Some("{{new.id}}"), None).await;
    logs();
    let inst = Instance::ready(config(&db, &[])).await;

    let warn = wait_for(
        Duration::from_secs(30),
        "the refused step logged as failed and retried",
        || async {
            warn_lines(&["fstp", "reset step 1 failed", "retrying"])
                .first()
                .cloned()
        },
    )
    .await;
    assert!(
        warn.contains("status 500"),
        "the line says what the target answered: {warn}"
    );
    let (_, _, _, err) = wait_for(
        Duration::from_secs(15),
        "the status row holding the refusal",
        || async {
            let s = db.status("fstp").await?;
            (s.3.as_ref()?.contains("status 500")).then_some(s)
        },
    )
    .await;
    assert!(
        err.as_deref().is_some_and(|e| e.contains("status 500")),
        "the status row says what the step answered: {err:?}"
    );

    wait_for(
        Duration::from_secs(30),
        "the reset done with every key of the snapshot sent",
        || async {
            let (f, _, state, _) = db.status("fstp").await?;
            if !f.is_empty() && state.starts_with("done") {
                let all: String = mock
                    .requests()
                    .iter()
                    .filter(|r| r.path == "/fstp/bulk")
                    .map(|r| r.body.clone())
                    .collect();
                (1..=5)
                    .all(|k| all.contains(&format!("{k}={k}")))
                    .then_some(())
            } else {
                None
            }
        },
    )
    .await;
    let reqs = mock.requests();
    let once = reqs.iter().filter(|r| r.path == "/fstp/c").count();
    assert_eq!(
        once, 2,
        "the refused step arrived twice, once refused once answered"
    );
    assert_eq!(
        answered_ok.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "and the step was answered exactly once"
    );
    let first_bulk = reqs
        .iter()
        .position(|r| r.path == "/fstp/bulk" && r.body.contains("5=5"));
    let last_once = reqs.iter().rposition(|r| r.path == "/fstp/c");
    assert!(
        first_bulk.is_some() && last_once.is_some_and(|l| l < first_bulk.unwrap()),
        "the retried `once` step still precedes the snapshot step: {reqs:?}"
    );
    inst.stop().await;
}

/// The snapshot step's own key read failing: the keys come from a SQL statement the configuration
/// defines, and when the server cannot run it the step does not report an empty snapshot — an empty
/// snapshot would let the reset finish with nothing fired. The engine notes the
/// read failed, keeps the step, and runs it again after the backoff; here the statement reads a
/// view whose base table has gone, and the reset finishes once the table is back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_keys_read_failure_retries_the_step() {
    let root = need_db!();
    let db = Db::fresh(&root, "fsnap").await;
    db.exec("CREATE TABLE snap (id INT PRIMARY KEY, v INT)")
        .await;
    db.exec("INSERT INTO snap VALUES (1,1),(2,2),(3,3),(4,4),(5,5)")
        .await;
    db.exec("CREATE VIEW v_snap AS SELECT id, v FROM snap")
        .await;
    tables(&db).await;
    let mock = Mock::start().await;
    mock.respond(|_| (200, "{}".into()));
    db.target("hook", "http", &mock.url(), None, "{}").await;
    let steps = json!([{"for_each": "snapshot"}]);
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, selects, snapshot_keys_sql, template, reset_steps, debounce_ms) \
         VALUES ('fsnap', 'hook', 'SELECT id AS _key, v FROM v_snap WHERE id IN (:keys)', \
         'SELECT id AS _key FROM v_snap', \
         'POST /fsnap/bulk HTTP/1.1\n\n{{#each docs}}{{key}}={{doc.v}};{{/each}}', ?, 100)",
        (steps.to_string(),),
    )
    .await;
    db.trigger("fsnap", "snap", Some("{{new.id}}"), None).await;
    logs();
    let inst = Instance::ready(config(&db, &[])).await;
    let delivered = || {
        let all: String = mock
            .requests()
            .iter()
            .filter(|r| r.path == "/fsnap/bulk")
            .map(|r| r.body.clone())
            .collect();
        all
    };
    wait_for(Duration::from_secs(30), "the first reset done", || async {
        let (_, _, state, _) = db.status("fsnap").await?;
        (state.starts_with("done") && (1..=5).all(|k| delivered().contains(&format!("{k}={k}"))))
            .then_some(())
    })
    .await;

    // The base table of the view is gone. Replacing a table the rule reads is itself a reason the
    // engine gives the rule to run its reset again (it cannot know from row events what the
    // statement now reads), so the step runs with nothing else asked of it.
    inst.quiet().await;
    mock.clear();
    db.exec("DROP TABLE snap").await;
    let warn = wait_for(
        Duration::from_secs(30),
        "the snapshot key read failing",
        || async {
            warn_lines_in(&db, &["reading the snapshot keys failed"])
                .first()
                .cloned()
        },
    )
    .await;
    // Which words the server uses for a view whose base table is gone is the server's own: MySQL
    // says the view references invalid tables (1356), MariaDB names the missing base table (1146).
    // What is the test's own is the schema (`warn_lines_in`) and this rule's view or table.
    assert!(
        warn.contains("snap") && (warn.contains("1356") || warn.contains("1146")),
        "the server's own words about the statement it could not run: {warn}"
    );
    let (_, _, _, err) = wait_for(
        Duration::from_secs(15),
        "the status row holding the reason",
        || async {
            let s = db.status("fsnap").await?;
            s.3.as_deref()?.contains("snap").then_some(s)
        },
    )
    .await;
    assert!(
        err.as_deref().is_some_and(|e| e.contains("snap")),
        "the status row holds the reason: {err:?}"
    );

    // The step is still there: with the table back, the same reset finishes.
    db.exec("CREATE TABLE snap (id INT PRIMARY KEY, v INT)")
        .await;
    db.exec("INSERT INTO snap VALUES (1,1),(2,2),(3,3),(4,4),(5,5)")
        .await;
    wait_for(
        Duration::from_secs(30),
        "the reset done after the table came back",
        || async {
            let (_, _, state, _) = db.status("fsnap").await?;
            (state.starts_with("done")
                && (1..=5).all(|k| delivered().contains(&format!("{k}={k}"))))
            .then_some(())
        },
    )
    .await;
    inst.stop().await;
}

/// The stray step's listing failing is a step failure of its own: the target answered the list
/// request with a `500`, so the engine does not call the empty listing a set of no strays (that
/// would end the reset with nothing deleted) — it notes the listing failed and runs the step again.
/// The retry is what makes the two keys that are the target's and nobody's get their delete: the
/// listing that succeeded is the second one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stray_listing_failure_retries_the_step() {
    let root = need_db!();
    let db = Db::fresh(&root, "fstray").await;
    db.exec("CREATE TABLE items (id INT PRIMARY KEY, v INT)")
        .await;
    db.exec("INSERT INTO items VALUES (1,1),(2,2),(3,3),(4,4),(5,5)")
        .await;
    tables(&db).await;
    let mock = Mock::start().await;
    let listed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let l = listed.clone();
    mock.respond(move |r| {
        if r.path.starts_with("/fstray/_ids") {
            if l.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                return (500, "the index is down".into());
            }
            return (200, r#"{"ids":["1","98","99"],"next":null}"#.into());
        }
        (200, "{}".into())
    });
    db.target("idx", "http", &mock.url(), None, "{}").await;
    let steps = json!([
        {"for_each": "snapshot"},
        {"for_each": "stray", "list_template": "GET /fstray/_ids HTTP/1.1\n\n",
         "keys": "JSON_EXTRACT(body, '$.ids')",
         "template": "POST /fstray/strays HTTP/1.1\n\n{{json reset.keys}}"}
    ]);
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, selects, snapshot_keys_sql, template, reset_steps, debounce_ms) \
         VALUES ('fstray', 'idx', 'SELECT id AS _key, v FROM items WHERE id IN (:keys)', \
         'SELECT id AS _key FROM items', \
         'POST /fstray/bulk HTTP/1.1\n\n{{#each docs}}{{key}}={{doc.v}};{{/each}}', ?, 100)",
        (steps.to_string(),),
    )
    .await;
    db.trigger("fstray", "items", Some("{{new.id}}"), None)
        .await;
    logs();
    let inst = Instance::ready(config(&db, &[])).await;

    let warn = wait_for(
        Duration::from_secs(30),
        "the listing failing once",
        || async {
            warn_lines(&["fstray", "listing the target's keys failed", "retrying"])
                .first()
                .cloned()
        },
    )
    .await;
    assert!(
        warn.contains("status 500"),
        "what the target answered: {warn}"
    );
    let (_, _, _, err) = wait_for(
        Duration::from_secs(15),
        "the status row holding it",
        || async {
            let s = db.status("fstray").await?;
            s.3.as_ref()?.contains("status 500").then_some(s)
        },
    )
    .await;
    assert!(
        err.as_deref().is_some_and(|e| e.contains("status 500")),
        "the status row says what the listing answered: {err:?}"
    );

    let strays = wait_for(
        Duration::from_secs(30),
        "the strays of the listing that worked",
        || async {
            let reqs = mock.requests();
            let r = reqs.iter().find(|r| r.path == "/fstray/strays")?;
            let keys: Vec<String> = serde_json::from_str(&r.body).ok()?;
            (!keys.is_empty()).then_some(keys)
        },
    )
    .await;
    assert_eq!(
        strays,
        vec!["98".to_string(), "99".to_string()],
        "the two keys the snapshot does not have, and only those"
    );
    assert!(
        listed.load(std::sync::atomic::Ordering::SeqCst) >= 2,
        "the listing was asked again after the refusal"
    );
    wait_for(Duration::from_secs(15), "the reset done", || async {
        let (_, _, state, _) = db.status("fstray").await?;
        state.starts_with("done").then_some(())
    })
    .await;
    inst.stop().await;
}

/// The documents of a snapshot batch, read from a select the configuration defines, failing: the
/// keys are known (they come from a table of their own), the rows behind them are not, and the
/// difference matters — a batch whose reads failed has no confirmed keys, so nothing of it counts as
/// done and the keys go back for the retry. The table the documents are read from is a table of the
/// rule, so replacing it is the reason the steps run again; the WARN names the step that failed, and
/// with the table back every key is delivered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_doc_read_failure_retries_the_snapshot_step() {
    let root = need_db!();
    let db = Db::fresh(&root, "fdocs").await;
    db.exec("CREATE TABLE keys_tbl (id INT PRIMARY KEY)").await;
    db.exec("INSERT INTO keys_tbl VALUES (1),(2),(3),(4),(5)")
        .await;
    db.exec("CREATE TABLE docs_tbl (id INT PRIMARY KEY, v INT)")
        .await;
    db.exec("INSERT INTO docs_tbl VALUES (1,1),(2,2),(3,3),(4,4),(5,5)")
        .await;
    tables(&db).await;
    let mock = Mock::start().await;
    mock.respond(|_| (200, "{}".into()));
    db.target("hook", "http", &mock.url(), None, "{}").await;
    let steps = json!([{"for_each": "snapshot"}]);
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, selects, snapshot_keys_sql, template, reset_steps, debounce_ms) \
         VALUES ('fdocs', 'hook', 'SELECT id AS _key, v FROM docs_tbl WHERE id IN (:keys)', \
         'SELECT id AS _key FROM keys_tbl', \
         'POST /fdocs/bulk HTTP/1.1\n\n{{#each docs}}{{key}}={{doc.v}};{{/each}}', ?, 100)",
        (steps.to_string(),),
    )
    .await;
    db.trigger("fdocs", "docs_tbl", Some("{{new.id}}"), None)
        .await;
    logs();
    let inst = Instance::ready(config(&db, &[])).await;
    let delivered = || {
        mock.requests()
            .iter()
            .filter(|r| r.path == "/fdocs/bulk")
            .map(|r| r.body.clone())
            .collect::<String>()
    };
    wait_for(Duration::from_secs(30), "the first reset done", || async {
        let (_, _, state, _) = db.status("fdocs").await?;
        (state.starts_with("done") && (1..=5).all(|k| delivered().contains(&format!("{k}={k}"))))
            .then_some(())
    })
    .await;

    // The table the documents are read from is gone, which is itself the reason the engine runs
    // the steps again; the read of the batch is what fails now, not the read of the keys.
    inst.quiet().await;
    mock.clear();
    db.exec("DROP TABLE docs_tbl").await;
    let warn = wait_for(
        Duration::from_secs(30),
        "the document read failing",
        || async {
            warn_lines_in(&db, &["fdocs", "reset step 1 failed"])
                .first()
                .cloned()
        },
    )
    .await;
    assert!(
        warn.contains("lwf_fdocs.docs_tbl"),
        "the server names the table it could not read: {warn}"
    );
    let (_, _, _, err) = wait_for(
        Duration::from_secs(15),
        "the status row holding the reason",
        || async {
            let s = db.status("fdocs").await?;
            s.3.as_deref()?.contains("docs_tbl").then_some(s)
        },
    )
    .await;
    assert!(
        err.as_deref().is_some_and(|e| e.contains("docs_tbl")),
        "the status row holds the reason: {err:?}"
    );

    db.exec("CREATE TABLE docs_tbl (id INT PRIMARY KEY, v INT)")
        .await;
    db.exec("INSERT INTO docs_tbl VALUES (1,1),(2,2),(3,3),(4,4),(5,5)")
        .await;
    wait_for(
        Duration::from_secs(40),
        "every key delivered after the table came back",
        || async {
            let (_, _, state, _) = db.status("fdocs").await?;
            (state.starts_with("done")
                && (1..=5).all(|k| delivered().contains(&format!("{k}={k}"))))
            .then_some(())
        },
    )
    .await;
    inst.stop().await;
}

// ---------------------------------------------------------------------------------------------
// The rabbitmq-stream kind against RabbitMQ's stream protocol (`LAZYWF_TEST_RABBITMQ_STREAM`,
// e.g. 127.0.0.1:34572; the `amqp` compose profile, which enables the stream plugin on the
// broker). Streams are managed through the official client's environment and read back with an
// AMQP 0-9-1 consumer: a stream is an append-only log, not `basic.get`-able, so the reader
// starts at its first offset and its acks are the credit that advances it.

/// The rendered action: one record per key, its value the `{key, op, doc}` document (the
/// shape the amqp tests assert). Plain streams ignore `routing_key`; the super stream tests
/// render it.
const RMQS_PUT: &str = r#"POST / HTTP/1.1
Content-Type: application/json

{"records": [{{#each docs}}{"value": {"key": {{json key}}, "op": {{json op}}, "doc": {{json doc}}}}{{#unless @last}}, {{/unless}}{{/each}}]}"#;

/// The target's `expect`: a publish the broker confirmed (see `Row::rabbitmq_stream`).
const RMQS_EXPECT: &str = "JSON_EXTRACT(body, '$.publishing_id') IS NOT NULL";

/// The broker's stream endpoint `host:port`, when the suite has one.
fn rabbitmq_stream_broker() -> Option<String> {
    common::queues::queue_endpoint("the rabbitmq-stream tests", "LAZYWF_TEST_RABBITMQ_STREAM")
}

/// The stream account of the compose broker (same user as the amqp tests).
fn rabbitmq_stream_vars() -> String {
    std::env::set_var("LWF_TEST_RMQS_PW", "lwftest");
    json!({"username": "lwftest", "password": "env://LWF_TEST_RMQS_PW"}).to_string()
}

/// The (host, port) of the stream endpoint (the default port when the value has none).
fn rabbitmq_stream_addr(broker: &str) -> (String, u16) {
    match broker.split_once(':') {
        Some((h, p)) => (h.to_string(), p.parse().expect("stream port")),
        None => (broker.to_string(), 5552),
    }
}

/// The test's own administration connection (the official client's environment).
async fn stream_env(broker: &str) -> rabbitmq_stream_client::Environment {
    let (host, port) = rabbitmq_stream_addr(broker);
    rabbitmq_stream_client::Environment::builder()
        .host(&host)
        .port(port)
        .username("lwftest")
        .password("lwftest")
        .build()
        .await
        .unwrap()
}

/// A fresh stream: deleted when one survives from an earlier run, then created.
async fn make_stream(broker: &str, stream: &str) {
    let env = stream_env(broker).await;
    env.delete_stream(stream).await.ok();
    env.stream_creator().create(stream).await.unwrap();
}

/// A fresh super stream of `n` partitions (`{name}-0` … `{name}-{n-1}`), leftover partitions
/// deleted with it.
async fn make_super_stream(broker: &str, name: &str, n: usize) {
    let env = stream_env(broker).await;
    env.delete_super_stream(name).await.ok();
    for i in 0..n {
        env.delete_stream(&format!("{name}-{i}")).await.ok();
    }
    env.stream_creator()
        .create_super_stream(name, n, None)
        .await
        .unwrap();
}

/// The partition stream a routing key goes to: the broker's own partition list
/// (`super_stream_partitions`) with murmur3 (seed 104729) modulo its length — the rule of the
/// client library's own super-stream producer, and the rule the kind uses. The broker's
/// `super_stream_route` command is not asked: this client decodes its answer (publisher items)
/// as a string list, so it reads back empty for every key.
async fn expected_partition(broker: &str, key: &str, super_stream: &str) -> String {
    use rabbitmq_stream_client::{Client, ClientOptions};
    let (host, port) = rabbitmq_stream_addr(broker);
    let opts = ClientOptions::builder()
        .host(&host)
        .port(port)
        .user("lwftest")
        .password("lwftest")
        .build();
    let client = Client::connect(opts).await.unwrap();
    let r = client.partitions(super_stream.to_string()).await.unwrap();
    client.close().await.ok();
    assert!(
        r.is_ok() && !r.streams.is_empty(),
        "the broker lists no partitions of {super_stream}"
    );
    let h = murmur3::murmur3_32(&mut std::io::Cursor::new(key), 104729).unwrap();
    r.streams[(h % r.streams.len() as u32) as usize].clone()
}

/// One record of a stream as the test consumer reads it: the key carried as the application
/// property `lazywf_key`, and the value.
#[derive(Debug, Clone, PartialEq)]
struct SRec {
    key: Option<String>,
    value: Value,
}

/// The keys of the records a test read, sorted; see [`keys`].
fn stream_keys(got: &[SRec]) -> Vec<&str> {
    let mut v: Vec<&str> = got
        .iter()
        .map(|r| r.key.as_deref().unwrap_or_default())
        .collect();
    v.sort_unstable();
    v
}

/// A reader over one stream: a consumer from its first offset with a prefetch and an ack per
/// delivery, collecting everything without removing anything from the log.
struct StreamRead {
    _conn: lapin::Connection,
    drain: tokio::task::JoinHandle<()>,
    got: Arc<std::sync::Mutex<Vec<SRec>>>,
}

impl StreamRead {
    /// One attempt at the AMQP 0-9-1 consumer of the stream, from the fresh connection to the
    /// subscribed consumer. A stream is read this way because the point is what a consumer of the
    /// stream sees: the `lazywf_key` of each record and the document, as appended by the kind.
    async fn attach(
        url: &str,
        stream: &str,
    ) -> anyhow::Result<(lapin::Connection, lapin::Consumer)> {
        use lapin::options::*;
        use lapin::types::AMQPValue;
        use lapin::ConnectionProperties;
        let conn = lapin::Connection::connect(url, ConnectionProperties::default()).await?;
        let chan = conn.create_channel().await?;
        chan.basic_qos(200, BasicQosOptions::default()).await?;
        let mut copts = lapin::types::FieldTable::default();
        copts.insert(
            "x-stream-offset".into(),
            AMQPValue::LongString("first".into()),
        );
        let consumer = chan
            .basic_consume(
                stream.into(),
                "lwf-reader".into(),
                BasicConsumeOptions::default(),
                copts,
            )
            .await?;
        Ok((conn, consumer))
    }

    /// Attaches a consumer of the whole stream — over the broker's **AMQP 0-9-1** endpoint, the way
    /// a stream is read: a consumer with `x-stream-offset: first` (the stream port itself speaks
    /// another protocol and would abort this handshake). The RabbitMQ of the shared compose file
    /// belongs to the host too and another agent can restart it while a suite runs, so attaching is
    /// retried for a while: what the test asserts is what the reader sees, not that the broker
    /// never restarts. A broker that stays gone is still a failure.
    async fn setup(stream: &str) -> StreamRead {
        use futures_util::StreamExt;
        let broker = amqp_broker()
            .filter(|v| !v.is_empty())
            .expect("LAZYWF_TEST_AMQP: a stream is read back by an AMQP 0-9-1 consumer, this port");
        let url = format!("amqp://lwftest:lwftest@{broker}/%2f");
        let (conn, mut consumer) = {
            let mut last = "never attempted".to_string();
            let mut out = None;
            for _ in 0..30 {
                match StreamRead::attach(&url, stream).await {
                    Ok(v) => {
                        out = Some(v);
                        break;
                    }
                    Err(e) => {
                        last = e.to_string();
                        tokio::time::sleep(std::time::Duration::from_millis(1000)).await;
                    }
                }
            }
            out.unwrap_or_else(|| panic!("the reader could not attach to {broker}: {last}"))
        };
        let got = Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = got.clone();
        let drain = tokio::spawn(async move {
            while let Some(delivery) = consumer.next().await {
                let Ok(d) = delivery else { break };
                let key = d
                    .properties
                    .headers()
                    .as_ref()
                    .and_then(|h| {
                        h.into_iter().find(|(k, _)| k.as_str() == "lazywf_key").map(
                            |(_, v)| match v {
                                lapin::types::AMQPValue::LongString(s) => s.to_string(),
                                _ => String::new(),
                            },
                        )
                    })
                    .filter(|k| !k.is_empty());
                sink.lock().unwrap().push(SRec {
                    key,
                    value: serde_json::from_slice(&d.data).unwrap_or(Value::Null),
                });
                let _ = d.ack(lapin::options::BasicAckOptions::default()).await;
            }
        });
        StreamRead {
            _conn: conn,
            drain,
            got,
        }
    }

    /// Waits until at least `n` records have been read from the log, and returns them all.
    async fn at_least(&self, n: usize) -> Vec<SRec> {
        wait_for(
            Duration::from_secs(30),
            &format!("{n} stream records"),
            || async {
                let all = self.got.lock().unwrap().clone();
                (all.len() >= n).then_some(all)
            },
        )
        .await
    }
}

impl Drop for StreamRead {
    fn drop(&mut self) {
        self.drain.abort();
    }
}

/// The `rabbitmq-stream` kind into a plain stream: every key arrives with its document
/// (insert, update, delete), the key also carried as the `lazywf_key` application property,
/// the target's `expect` met on every confirm.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rabbitmq_stream_target() {
    let root = need_db!();
    let Some(broker) = rabbitmq_stream_broker() else {
        return;
    };
    let db = Db::fresh(&root, "rabbitmq_stream_target").await;
    db.exec("CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(20), qty INT)")
        .await;
    tables(&db).await;
    let stream = "lwf.rabbitmq_stream_target";
    make_stream(&broker, stream).await;
    let read = StreamRead::setup(stream).await;

    db.target(
        "bus",
        "rabbitmq-stream",
        &format!("rabbitmq-stream://{broker}/{stream}"),
        Some(RMQS_EXPECT),
        &rabbitmq_stream_vars(),
    )
    .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms) \
         VALUES ('orders', 'bus', 'key', ?, ?, 100)",
        (
            "SELECT id AS _key, sku, qty, NULL AS _op FROM orders WHERE id IN (:keys)",
            RMQS_PUT,
        ),
    )
    .await;
    db.trigger("orders", "orders", Some("{{new.id}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;

    db.exec("INSERT INTO orders VALUES (1, 'A-1', 3), (2, 'B-2', 1)")
        .await;
    let got = read.at_least(2).await;
    assert_eq!(got.len(), 2, "one record per key, no duplicates: {got:?}");
    for (key, sku, qty) in [("1", "A-1", 3), ("2", "B-2", 1)] {
        let r = got.iter().find(|r| r.key.as_deref() == Some(key)).unwrap();
        assert_eq!(
            r.value,
            json!({"key": key, "op": "upsert", "doc": {"sku": sku, "qty": qty}})
        );
    }

    db.exec("UPDATE orders SET qty = 4 WHERE id = 1").await;
    let got = read.at_least(3).await;
    assert_eq!(
        got[2].value,
        json!({"key": "1", "op": "upsert", "doc": {"sku": "A-1", "qty": 4}})
    );

    db.exec("DELETE FROM orders WHERE id = 2").await;
    let got = read.at_least(4).await;
    assert_eq!(got[3].key.as_deref(), Some("2"));
    assert_eq!(got[3].value["op"], "delete", "{:?}", got[3]);
    // The `expect` held: an unmet expectation would have refused every record and the rule
    // would be striking keys.
    inst.quiet().await;
    inst.stop().await;
}

/// A stream the broker does not know: every action is refused at the declare (the target
/// never creates streams), the keys are struck until they are dropped, `last_error` names the
/// stream — and nothing is delivered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rabbitmq_stream_unknown_stream() {
    let root = need_db!();
    let Some(broker) = rabbitmq_stream_broker() else {
        return;
    };
    let db = Db::fresh(&root, "rabbitmq_stream_unknown_stream").await;
    db.exec("CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(20), qty INT)")
        .await;
    tables(&db).await;
    let stream = "lwf.rabbitmq_stream_no_such_stream";
    let env = stream_env(&broker).await;
    env.delete_stream(stream).await.ok();
    std::mem::forget(env);

    db.target(
        "bus",
        "rabbitmq-stream",
        &format!("rabbitmq-stream://{broker}/{stream}"),
        None,
        &rabbitmq_stream_vars(),
    )
    .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms) \
         VALUES ('orders', 'bus', 'key', ?, ?, 100)",
        (
            "SELECT id AS _key, sku, qty, NULL AS _op FROM orders WHERE id IN (:keys)",
            RMQS_PUT,
        ),
    )
    .await;
    db.trigger("orders", "orders", Some("{{new.id}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;

    db.exec("INSERT INTO orders VALUES (1, 'A-1', 3)").await;
    // The refusal is a link-level one (the declare), so it is the rule's last error and the key
    // is **not** struck: nothing of the batch arrived, so the answer says nothing about this key
    // on its own — the engine keeps the key pending and retries, as it does for kafka's unknown
    // topic, until the operator creates the stream or fixes the target.
    let err = wait_for(
        Duration::from_secs(90),
        "the unknown stream refused at link level",
        || async {
            let (_, _, _, last) = db.status("orders").await?;
            let err = last?;
            (err.contains(stream) && err.contains("unknown to the broker")).then_some(err)
        },
    )
    .await;
    assert!(err.contains("the target does not create it"), "{err}");
    inst.stop().await;
}

/// The connection is cut and the instance restarts over the broker: the keys changed meanwhile
/// are re-sent and the stream holds every one of them (read back from its first offset), none
/// lost. A re-send may store a record twice (at-least-once); keys are checked deduplicated.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rabbitmq_stream_restart() {
    let root = need_db!();
    let Some(broker) = rabbitmq_stream_broker() else {
        return;
    };
    let db = Db::fresh(&root, "rabbitmq_stream_restart").await;
    db.exec("CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(20), qty INT)")
        .await;
    tables(&db).await;
    let stream = "lwf.rabbitmq_stream_restart";
    make_stream(&broker, stream).await;
    let read = StreamRead::setup(stream).await;

    let upstream: &'static str = Box::leak(broker.clone().into_boxed_str());
    let proxy = Flaky::start(upstream).await;
    let cfg = config(&db, &[]);
    db.target(
        "bus",
        "rabbitmq-stream",
        &format!("rabbitmq-stream://127.0.0.1:{}/{stream}", proxy.port),
        None,
        &rabbitmq_stream_vars(),
    )
    .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms) \
         VALUES ('orders', 'bus', 'key', ?, ?, 100)",
        (
            "SELECT id AS _key, sku, qty, NULL AS _op FROM orders WHERE id IN (:keys)",
            RMQS_PUT,
        ),
    )
    .await;
    db.trigger("orders", "orders", Some("{{new.id}}"), None)
        .await;
    let inst = Instance::ready(cfg.clone()).await;

    db.exec("INSERT INTO orders VALUES (1, 'A-1', 3), (2, 'B-2', 1)")
        .await;
    assert_eq!(read.at_least(2).await.len(), 2);

    // The broker goes away; a key changes meanwhile and cannot be confirmed. The instance is
    // then stopped: its position did not pass key 3, so the new instance re-sends it.
    proxy.cut();
    db.exec("INSERT INTO orders VALUES (3, 'C-3', 7)").await;
    wait_for(Duration::from_secs(30), "a refused connection", || async {
        (proxy.refused() >= 1).then_some(())
    })
    .await;
    let envelope = |k: &str, sku: &str, qty: i64| json!({"key": k, "op": "upsert", "doc": {"sku": sku, "qty": qty}});
    let want = |r: &SRec| match r.key.as_deref() {
        Some("1") => envelope("1", "A-1", 3),
        Some("2") => envelope("2", "B-2", 1),
        Some("3") => envelope("3", "C-3", 7),
        other => panic!("key {other:?} arrived from this test's three inserts: {r:?}"),
    };
    // Nothing may land on the stream while the broker is cut off: a re-send needs a
    // connection, every new one is refused, and the key-3 publish — inserted after the cut,
    // with the instance stopped before the heal — has not been sent and cannot be.
    let settled = read.got.lock().unwrap().clone();
    assert_eq!(
        stream_keys(&settled),
        ["1", "2"],
        "nothing may land on the stream while the broker is cut off: a re-send needs a \
         connection, new ones are refused, and key 3 has not been sent"
    );
    for r in &settled {
        assert_eq!(
            r.value,
            want(r),
            "a settled record carries a value its flush does not: {r:?}"
        );
    }
    inst.stop().await;
    proxy.heal();

    let inst = Instance::ready(cfg).await;
    // Wait by content, not count: the restarted instance replays the flush its lane owed at
    // the cut before key 3, so three records are no witness that every key has arrived. The
    // bound is the one in `amqp_restart`: only the owed flush may read twice, key 3 exactly
    // once, and every copy content-identical.
    let got = wait_for(
        Duration::from_secs(30),
        "keys 1, 2 and 3 on the stream",
        || async {
            let all = read.got.lock().unwrap().clone();
            let got = stream_keys(&all);
            (got.contains(&"1") && got.contains(&"2") && got.contains(&"3")).then_some(all)
        },
    )
    .await;
    let all = stream_keys(&got);
    eprintln!("rabbitmq_stream_restart owed tail: {all:?}");
    assert_owed_tail(&all);
    for r in &got {
        assert_eq!(
            r.value,
            want(r),
            "a record carries a value the flush does not: {r:?}"
        );
    }
    inst.stop().await;
}

/// A super stream routed by key: records with a `routing_key` land on the partition the broker's
/// partition list and the hash rule give (checked per key against the partition they were read
/// from), every key exactly once across the three partitions.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rabbitmq_stream_super_stream() {
    let root = need_db!();
    let Some(broker) = rabbitmq_stream_broker() else {
        return;
    };
    let db = Db::fresh(&root, "rabbitmq_stream_super_stream").await;
    db.exec("CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(20), qty INT)")
        .await;
    tables(&db).await;
    let super_name = "lwf.rabbitmq_stream_super_stream";
    make_super_stream(&broker, super_name, 3).await;
    let parts = [
        "lwf.rabbitmq_stream_super_stream-0",
        "lwf.rabbitmq_stream_super_stream-1",
        "lwf.rabbitmq_stream_super_stream-2",
    ];
    let mut reads = Vec::new();
    for p in parts {
        reads.push(StreamRead::setup(p).await);
    }

    let template = r#"POST / HTTP/1.1
Content-Type: application/json

{"records": [{{#each docs}}{"value": {"key": {{json key}}, "op": {{json op}}, "doc": {{json doc}}}, "routing_key": {{json key}}}{{#unless @last}}, {{/unless}}{{/each}}]}"#;
    db.target(
        "bus",
        "rabbitmq-stream",
        &format!("rabbitmq-stream://{broker}/{super_name}"),
        Some(RMQS_EXPECT),
        &rabbitmq_stream_vars(),
    )
    .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms) \
         VALUES ('orders', 'bus', 'batch', ?, ?, 100)",
        (
            "SELECT id AS _key, sku, qty, NULL AS _op FROM orders WHERE id IN (:keys)",
            template,
        ),
    )
    .await;
    db.trigger("orders", "orders", Some("{{new.id}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;

    db.exec("INSERT INTO orders VALUES (1, 'A-1', 3), (2, 'B-2', 1), (3, 'C-3', 7), (4, 'D-4', 2)")
        .await;
    // (key, partition) of every record read so far, taken fresh on each look.
    let seen: Vec<(String, String)> =
        wait_for(Duration::from_secs(60), "the four records", || async {
            let mut got: Vec<(String, String)> = Vec::new();
            for (i, r) in reads.iter().enumerate() {
                for rec in r.got.lock().unwrap().iter() {
                    if let Some(k) = &rec.key {
                        got.push((k.clone(), parts[i].to_string()));
                    }
                }
            }
            (got.len() >= 4).then_some(got)
        })
        .await;
    let mut uniq: Vec<&String> = seen.iter().map(|(k, _)| k).collect();
    uniq.sort();
    let before = uniq.len();
    uniq.dedup();
    assert_eq!(before, uniq.len(), "a key arrived twice: {seen:?}");
    assert_eq!(uniq, ["1", "2", "3", "4"], "every key once: {seen:?}");
    // The partition of each key is the one the broker's partition list and the hash rule give.
    for key in ["1", "2", "3", "4"] {
        let want = expected_partition(&broker, key, super_name).await;
        let got = seen
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, p)| p.as_str())
            .unwrap();
        assert_eq!(got, want.as_str(), "key {key} on the wrong partition");
    }
    inst.stop().await;
}

/// One record the target refuses alone (a super stream record with no routing key: nothing to
/// route by): its neighbours of the same batch go through, only it is struck, and the position
/// moves on — `last_error` says why.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rabbitmq_stream_refused_alone() {
    let root = need_db!();
    let Some(broker) = rabbitmq_stream_broker() else {
        return;
    };
    let db = Db::fresh(&root, "rabbitmq_stream_refused_alone").await;
    db.exec("CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(20), qty INT)")
        .await;
    tables(&db).await;
    let super_name = "lwf.rabbitmq_stream_refused_alone";
    make_super_stream(&broker, super_name, 3).await;
    let parts: Vec<String> = (0..3).map(|i| format!("{super_name}-{i}")).collect();
    let mut reads = Vec::new();
    for p in &parts {
        reads.push(StreamRead::setup(p).await);
    }

    // Key 2 renders a null routing_key: the broker cannot place it, and no retry changes that.
    let template = r#"POST / HTTP/1.1
Content-Type: application/json

{"records": [{{#each docs}}{"value": {"key": {{json key}}, "op": {{json op}}, "doc": {{json doc}}}, "routing_key": {{#if (eq key "2")}}null{{else}}{{json key}}{{/if}}}{{#unless @last}}, {{/unless}}{{/each}}]}"#;
    db.target(
        "bus",
        "rabbitmq-stream",
        &format!("rabbitmq-stream://{broker}/{super_name}"),
        None,
        &rabbitmq_stream_vars(),
    )
    .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms) \
         VALUES ('orders', 'bus', 'batch', ?, ?, 100)",
        (
            "SELECT id AS _key, sku, qty, NULL AS _op FROM orders WHERE id IN (:keys)",
            template,
        ),
    )
    .await;
    db.trigger("orders", "orders", Some("{{new.id}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;
    let start = binlog_end(&db).await;

    db.exec("INSERT INTO orders VALUES (1, 'A-1', 3), (2, 'B-2', 1), (3, 'C-3', 7)")
        .await;
    // Keys 1 and 3 arrive; key 2 never does: its neighbours of the batch went through, so the
    // answer is about that record alone, it is struck five times and dropped, and the position
    // moves on (`last_error` is the engine's drop line, engine.rs `judge_strikes`).
    let err = wait_for(
        Duration::from_secs(60),
        "key 2 refused alone and the position moved on",
        || async {
            let (f, p, _, last) = db.status("orders").await?;
            let err = last?;
            (err.contains("`2` refused") && (f, p) >= start).then_some(err)
        },
    )
    .await;
    assert!(err.contains("routing_key"), "{err}");
    let mut keys: Vec<String> = Vec::new();
    for r in &reads {
        keys.extend(r.got.lock().unwrap().iter().filter_map(|x| x.key.clone()));
    }
    keys.sort();
    keys.dedup();
    assert_eq!(keys, ["1", "3"], "the neighbours went through: {keys:?}");
    inst.stop().await;
}

/// The confirm the broker answers per record is checked per record: the record whose own confirm
/// `expect` will not have is the ONLY one the answer refuses — the message names its place in the
/// batch and the check that would not have it, and no other record of that publish is struck or
/// resent. A stream confirm names the record it belongs to by its publishing id (the publisher's
/// own counter, per connection), so the check holds the records to an id above 1: the first record
/// of the batch is the one the answer refuses. It waits, is sent again, and is confirmed the
/// second time — the refusal was the answer's verdict on that one record, not on the batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rabbitmq_stream_expect_refuses_only_the_record_it_names() {
    let root = need_db!();
    let Some(broker) = rabbitmq_stream_broker() else {
        return;
    };
    let db = Db::fresh(&root, "rabbitmq_stream_expect_verdict").await;
    db.exec("CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(20), qty INT)")
        .await;
    tables(&db).await;
    let stream = "lwf.rabbitmq_stream_expect_verdict";
    make_stream(&broker, stream).await;
    let read = StreamRead::setup(stream).await;

    // The three records of one publish are confirmed with publishing ids 1, 2, 3 (the publisher's
    // own counter, per connection). The check holds every record to an id above 1, so the answer
    // refuses the first record of the batch and vouches for the other two.
    db.target(
        "bus",
        "rabbitmq-stream",
        &format!("rabbitmq-stream://{broker}/{stream}"),
        Some("JSON_EXTRACT(body, '$.publishing_id') > 1"),
        &rabbitmq_stream_vars(),
    )
    .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms) \
         VALUES ('rms_expect', 'bus', 'batch', ?, ?, 100)",
        (
            "SELECT id AS _key, sku, qty, NULL AS _op FROM orders WHERE id IN (:keys)",
            RMQS_PUT,
        ),
    )
    .await;
    db.trigger("rms_expect", "orders", Some("{{new.id}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;
    let start = binlog_end(&db).await;

    db.exec("INSERT INTO orders VALUES (1, 'A-1', 3), (2, 'B-2', 1), (3, 'C-3', 7)")
        .await;
    // The answer's verdict, in the engine's own words: WHICH record of the batch the confirm
    // refused, at which stream, with the check that would not have it. The line carries no schema,
    // so the rule name (`rms_expect`, this test's own) is what attributes it.
    let refused = wait_for(
        Duration::from_secs(90),
        "record 0 refused by `expect`",
        || async {
            let r = warn_lines(&[
                "flush failed",
                "rule=rms_expect",
                "record 0 of",
                &format!("rabbitmq-stream://{broker}/{stream}"),
                "`expect` not met",
                "publishing_id",
            ]);
            (!r.is_empty()).then_some(r)
        },
    )
    .await;
    assert!(
        refused[0].contains("retrying"),
        "a refused record waits, it is not a failed send: {:?}",
        refused[0]
    );
    // The verdict is about that record and no other: no line of this rule refuses record 1 or 2.
    for other in ["record 1 of", "record 2 of"] {
        let named = warn_lines(&["flush failed", "rule=rms_expect", other]);
        assert!(named.is_empty(), "the answer refused {other}: {named:?}");
    }
    // A refused record is a strike, not a lost key: five refusals would have dropped it, and the
    // answer only refused this one, so it is never given up.
    let dropped = warn_lines(&["undelivered", "rule=rms_expect"]);
    assert!(
        dropped.is_empty(),
        "the refused record was given up: {dropped:?}"
    );
    let (f, p, _, _) = db.status("rms_expect").await.expect("a status row");
    assert!(
        (f.clone(), p) >= start,
        "the position did not move on: {f}:{p}"
    );

    // Four publishes for three records: the record the answer refused went out again, and the two
    // it vouched for went exactly once each.
    read.at_least(4).await;
    sleep_ms(1000).await;
    let got = read.got.lock().unwrap().clone();
    let n = |k: &str| got.iter().filter(|r| r.key.as_deref() == Some(k)).count();
    assert_eq!(n("1"), 2, "the refused record sent again: {got:?}");
    assert_eq!(n("2"), 1, "a confirmed neighbour resent: {got:?}");
    assert_eq!(n("3"), 1, "a confirmed neighbour resent: {got:?}");
    let r = got.iter().find(|r| r.key.as_deref() == Some("3")).unwrap();
    assert_eq!(
        r.value,
        json!({"key": "3", "op": "upsert", "doc": {"sku": "C-3", "qty": 7}})
    );
    inst.stop().await;
}

/// A publish the broker never confirms within the target's own time limit is not a refusal of the
/// records: nothing says they are not in, so every record of the batch waits and is sent again,
/// and the keys arrive once the confirm is allowed to come back. Nothing is struck, nothing is
/// dropped — a late answer is the target's, not the record's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rabbitmq_stream_a_confirm_that_never_arrives_waits_and_is_sent_again() {
    let root = need_db!();
    let Some(broker) = rabbitmq_stream_broker() else {
        return;
    };
    let db = Db::fresh(&root, "rabbitmq_stream_confirm_lost").await;
    db.exec("CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(20), qty INT)")
        .await;
    tables(&db).await;
    let stream = "lwf.rabbitmq_stream_confirm_lost";
    make_stream(&broker, stream).await;
    let read = StreamRead::setup(stream).await;

    // The kind's own confirm timeout, and a proxy that holds every byte of the broker's answer
    // long past it: the publishes go out, the confirms come back too late to be seen.
    const CONFIRM_MS: u64 = 1_200;
    let px = common::fault::FaultProxy::start(&broker, "rmqs-confirm", None).await;
    let via = px.addr();
    db.target(
        "bus",
        "rabbitmq-stream",
        &format!("rabbitmq-stream://{via}/{stream}"),
        Some(RMQS_EXPECT),
        &rabbitmq_stream_vars(),
    )
    .await;
    db.exec(&format!(
        "UPDATE lazy_wire_fire_target SET timeout_ms = {CONFIRM_MS} WHERE name = 'bus'"
    ))
    .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms) \
         VALUES ('orders', 'bus', 'batch', ?, ?, 100)",
        (
            "SELECT id AS _key, sku, qty, NULL AS _op FROM orders WHERE id IN (:keys)",
            RMQS_PUT,
        ),
    )
    .await;
    db.trigger("orders", "orders", Some("{{new.id}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;

    // One publish over the live proxy first: the connection and its publisher exist before the
    // fault, so the wait below is about the CONFIRM and nothing else.
    db.exec("INSERT INTO orders VALUES (0, 'W-0', 1)").await;
    read.at_least(1).await;
    let start = binlog_end(&db).await;

    px.latency(3_000);
    db.exec("INSERT INTO orders VALUES (1, 'A-1', 3), (2, 'B-2', 1)")
        .await;
    let err = wait_for(
        Duration::from_secs(90),
        "both records left without a confirm",
        || async {
            let (_, _, _, last) = db.status("orders").await?;
            let last = last?;
            (last.contains("no publish confirm within") && last.contains("record 1 of"))
                .then_some(last)
        },
    )
    .await;
    // The answer that never came, in the kind's own words: which record of the batch it is about,
    // which stream, and that the wait ran out.
    assert!(err.contains(stream), "{err}");
    assert!(err.contains("the connection may be gone"), "{err}");
    // A late answer is no reason to give a key up: nothing is struck and nothing dropped.
    let dropped = warn_lines(&["refused 5 times", stream]);
    assert!(
        dropped.is_empty(),
        "a late confirm dropped a key: {dropped:?}"
    );

    // …and when the confirm may come back, the same keys arrive: the engine sent them again, and
    // the flush commits. A duplicate is legitimate here (the record may have been in all along);
    // what may not happen is a key that is never delivered.
    px.heal();
    let got = read.at_least(3).await;
    for k in ["1", "2"] {
        assert!(
            got.iter().any(|r| r.key.as_deref() == Some(k)),
            "the key of a lost confirm never arrived: {got:?}"
        );
    }
    let (f, p, _, last) = db.status("orders").await.expect("a status row");
    assert!(
        (f.clone(), p) >= (start.0.clone(), start.1),
        "the flush never committed: {f}:{p}"
    );
    assert!(
        !last.as_deref().unwrap_or("").contains("refused 5 times"),
        "a lost confirm was answered as a refusal: {last:?}"
    );
    inst.stop().await;
}

// ---------------------------------------------------------------------------------------------
// `pubsub` targets, against Google's Pub/Sub emulator (`LAZYWF_TEST_PUBSUB`, e.g.
// http://127.0.0.1:34563; the `pubsub` compose profile). The tests read the messages back
// through a subscription on the emulator (its REST API, project `lwf-test`).

const PUBSUB_PUBLISH: &str = r#"POST /v1/projects/{{endpoint.project}}/topics/{{endpoint.topic}}:publish HTTP/1.1
Content-Type: application/json

{"messages": [{{#each docs}}{"data": {{json (base64 (json doc))}}, "attributes": {"key": {{json key}}, "op": {{json op}}}{{#if @root.target.vars.ordering}}, "orderingKey": {{json key}}{{/if}}}{{#unless @last}}, {{/unless}}{{/each}}]}"#;

fn pubsub_root() -> Option<String> {
    common::queues::queue_endpoint("the pubsub tests", "LAZYWF_TEST_PUBSUB")
}

macro_rules! need_pubsub {
    () => {
        match pubsub_root() {
            Some(u) => u,
            None => return,
        }
    };
}

/// The Pub/Sub REST API of the emulator.
struct Pubsub {
    host: String,
    client: lazy_wire_fire::http::Client,
}

impl Pubsub {
    fn new(root: &str) -> Pubsub {
        Pubsub {
            host: root.trim_start_matches("http://").to_string(),
            client: lazy_wire_fire::http::Client::new(
                lazy_wire_fire::http::BaseUrl::parse(root).unwrap(),
                &lazy_wire_fire::tls::TlsSpec::parse(None).unwrap(),
            )
            .unwrap(),
        }
    }

    async fn call(&self, method: &str, path: &str, body: Value) -> Value {
        let mut req = lazy_wire_fire::http::RawRequest {
            method: method.into(),
            target: path.into(),
            headers: Vec::new(),
            body: body.to_string().into_bytes(),
        };
        req.set_header("Host", self.host.clone());
        req.set_header("Content-Type", "application/json".into());
        let resp = self
            .client
            .send(&req, Duration::from_secs(10))
            .await
            .unwrap();
        assert!(
            (200..300).contains(&resp.status),
            "{method} {path}: {} {}",
            resp.status,
            resp.body_snippet()
        );
        serde_json::from_slice(&resp.body).unwrap_or(Value::Null)
    }

    /// Creates a topic; the endpoint the target uses is `gc-pubsub://lwf-test/<topic>`.
    async fn topic(&self, name: &str) {
        self.call(
            "PUT",
            &format!("/v1/projects/lwf-test/topics/{name}"),
            json!({}),
        )
        .await;
    }

    async fn subscription(&self, topic: &str, name: &str, ordering: bool) {
        // The emulator keeps subscriptions across runs: start each test from an empty one.
        let path = format!("/v1/projects/lwf-test/subscriptions/{name}");
        let mut req = lazy_wire_fire::http::RawRequest {
            method: "DELETE".into(),
            target: path.clone(),
            headers: Vec::new(),
            body: Vec::new(),
        };
        req.set_header("Host", self.host.clone());
        self.client
            .send(&req, Duration::from_secs(10))
            .await
            .unwrap();
        self.call(
            "PUT",
            &path,
            json!({"topic": format!("projects/lwf-test/topics/{topic}"), "enableMessageOrdering": ordering}),
        )
        .await;
    }

    /// The messages the subscription holds now; they are acknowledged, so each comes once.
    async fn pull(&self, sub: &str) -> Vec<Value> {
        let v = self
            .call(
                "POST",
                &format!("/v1/projects/lwf-test/subscriptions/{sub}:pull"),
                // The emulator holds an empty pull for ~10 s unless told to return at once.
                json!({"maxMessages": 100, "returnImmediately": true}),
            )
            .await;
        let got = v
            .get("receivedMessages")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let ids: Vec<Value> = got.iter().filter_map(|m| m.get("ackId").cloned()).collect();
        if !ids.is_empty() {
            self.call(
                "POST",
                &format!("/v1/projects/lwf-test/subscriptions/{sub}:acknowledge"),
                json!({"ackIds": ids}),
            )
            .await;
        }
        got.into_iter()
            .filter_map(|m| m.get("message").cloned())
            .collect()
    }
}

/// Pulls until `n` messages have arrived (or the time is up).
async fn pubsub_pull_until(ps: &Pubsub, sub: &str, n: usize, secs: u64) -> Vec<Value> {
    let deadline = std::time::Instant::now() + Duration::from_secs(secs);
    let mut got = Vec::new();
    loop {
        got.extend(ps.pull(sub).await);
        if got.len() >= n {
            return got;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out with {} of {n} messages",
            got.len()
        );
        sleep_ms(100).await;
    }
}

/// A message's document, key and op (`data` is base64 of the document's JSON).
fn pubsub_decoded(m: &Value) -> (Value, String, String) {
    use base64::Engine as _;
    let data = base64::engine::general_purpose::STANDARD
        .decode(m["data"].as_str().unwrap())
        .unwrap();
    let doc: Value = serde_json::from_slice(&data).unwrap();
    let key = m["attributes"]["key"].as_str().unwrap().to_string();
    let op = m["attributes"]["op"].as_str().unwrap().to_string();
    (doc, key, op)
}

/// A customers table, a topic with a subscription, and the rule `queue` that publishes each
/// changed row to the topic (`ordering`: the key is the ordering key).
async fn pubsub_rule(
    db: &Db,
    ps: &Pubsub,
    topic: &str,
    sub: &str,
    ordering: bool,
    selects: &str,
) -> String {
    db.exec("CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(50), rev INT NULL)")
        .await;
    tables(db).await;
    ps.topic(topic).await;
    ps.subscription(topic, sub, ordering).await;
    let vars = if ordering {
        r#"{"ordering": true}"#
    } else {
        "{}"
    };
    db.target(
        "queue",
        "pubsub",
        &format!(
            "gc-pubsub://lwf-test/{topic}?endpoint={}",
            pubsub_root().unwrap()
        ),
        Some("JSON_LENGTH(JSON_EXTRACT(body, '$.messageIds')) > 0"),
        vars,
    )
    .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, batch_max_keys, selects, template, debounce_ms) \
         VALUES ('queue', 'queue', 'batch', 1000, ?, ?, 100)",
        (selects, PUBSUB_PUBLISH),
    )
    .await;
    db.trigger("queue", "customers", Some("{{new.id}}"), None)
        .await;
    pubsub_root().unwrap()
}

const PUBSUB_SELECT: &str =
    "SELECT c.id AS _key, c.id, c.name, c.rev, NULL AS _op FROM customers c WHERE c.id IN (:keys)";

/// Every changed key arrives once, with its document as `data` and `key` / `op` attributes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pubsub_every_key_arrives_with_data_and_attributes() {
    let root = need_db!();
    let ps = Pubsub::new(&need_pubsub!());
    let db = Db::fresh(&root, "pubsub_all").await;
    let topic = format!("lwf_all_{}", common::run_suffix());
    pubsub_rule(&db, &ps, &topic, "all-s", false, PUBSUB_SELECT).await;
    let inst = Instance::ready(config(&db, &[])).await;
    db.exec("INSERT INTO customers (id, name, rev) VALUES (1,'Ann',1),(2,'Bob',1),(3,'Cy',1)")
        .await;
    let got = pubsub_pull_until(&ps, "all-s", 3, 30).await;
    sleep_ms(1000).await;
    let more = ps.pull("all-s").await;
    assert!(more.is_empty(), "a key was sent twice: {more:?}");
    let mut keys: Vec<String> = got
        .iter()
        .map(|m| {
            let (doc, key, op) = pubsub_decoded(m);
            assert_eq!(
                doc["id"].as_i64().unwrap().to_string(),
                key,
                "key attribute"
            );
            assert_eq!(op, "upsert");
            assert_eq!(
                doc["name"].as_str().unwrap(),
                match key.as_str() {
                    "1" => "Ann",
                    "2" => "Bob",
                    _ => "Cy",
                }
            );
            key
        })
        .collect();
    keys.sort();
    assert_eq!(keys, vec!["1", "2", "3"]);
    inst.stop().await;
}

/// An update is a new message with the new document; a delete arrives with `op` delete.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pubsub_update_and_delete_arrive_as_ops() {
    let root = need_db!();
    let ps = Pubsub::new(&need_pubsub!());
    let db = Db::fresh(&root, "pubsub_upd").await;
    let topic = format!("lwf_upd_{}", common::run_suffix());
    pubsub_rule(&db, &ps, &topic, "upd-s", false, PUBSUB_SELECT).await;
    let inst = Instance::ready(config(&db, &[])).await;
    db.exec("INSERT INTO customers (id, name, rev) VALUES (1,'Ann',1)")
        .await;
    let first = pubsub_pull_until(&ps, "upd-s", 1, 30).await;
    assert_eq!(pubsub_decoded(&first[0]).2, "upsert");
    db.exec("UPDATE customers SET name = 'Anna', rev = 2 WHERE id = 1")
        .await;
    let second = pubsub_pull_until(&ps, "upd-s", 1, 30).await;
    let (doc, key, op) = pubsub_decoded(&second[0]);
    assert_eq!(
        (key.as_str(), op.as_str(), doc["name"].as_str()),
        ("1", "upsert", Some("Anna"))
    );
    db.exec("DELETE FROM customers WHERE id = 1").await;
    let third = pubsub_pull_until(&ps, "upd-s", 1, 30).await;
    let (_, key, op) = pubsub_decoded(&third[0]);
    assert_eq!(
        (key.as_str(), op.as_str()),
        ("1", "delete"),
        "third pull: {third:?}"
    );
    inst.stop().await;
}

/// With `ordering` on, the messages of one key arrive in the order they were sent, and the
/// newest state is the last one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pubsub_ordering_keeps_the_order_of_a_key() {
    let root = need_db!();
    let ps = Pubsub::new(&need_pubsub!());
    let db = Db::fresh(&root, "pubsub_ord").await;
    let topic = format!("lwf_ord_{}", common::run_suffix());
    pubsub_rule(&db, &ps, &topic, "ord-s", true, PUBSUB_SELECT).await;
    let inst = Instance::ready(config(&db, &[])).await;
    db.exec("INSERT INTO customers (id, name, rev) VALUES (1,'v1',1)")
        .await;
    pubsub_pull_until(&ps, "ord-s", 1, 30).await;
    db.exec("UPDATE customers SET name = 'v2', rev = 2 WHERE id = 1")
        .await;
    pubsub_pull_until(&ps, "ord-s", 1, 30).await;
    db.exec("UPDATE customers SET name = 'v3', rev = 3 WHERE id = 1")
        .await;
    let last = pubsub_pull_until(&ps, "ord-s", 1, 30).await;
    let (doc, _, _) = pubsub_decoded(last.last().unwrap());
    assert_eq!(doc["rev"].as_i64(), Some(3), "the newest state is not last");
    inst.stop().await;
}

/// An outage of the endpoint is retried: keys changed during it are not lost, and arrive
/// after the heal. Nothing is delivered while the stand-in refuses connections.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pubsub_retry_after_an_outage_loses_nothing() {
    let root = need_db!();
    let direct = need_pubsub!();
    let ps = Pubsub::new(&direct);
    let upstream: &'static str = Box::leak(
        direct
            .trim_start_matches("http://")
            .to_string()
            .into_boxed_str(),
    );
    let flaky = Flaky::start(upstream).await;
    let db = Db::fresh(&root, "pubsub_retry").await;
    let topic = format!("lwf_retry_{}", common::run_suffix());
    ps.topic(&topic).await;
    ps.subscription(&topic, "retry-s", false).await;
    db.exec("CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(50), rev INT NULL)")
        .await;
    tables(&db).await;
    db.target(
        "queue",
        "pubsub",
        &format!(
            "gc-pubsub://lwf-test/{topic}?endpoint=http://127.0.0.1:{}",
            flaky.port
        ),
        Some("JSON_LENGTH(JSON_EXTRACT(body, '$.messageIds')) > 0"),
        "{}",
    )
    .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, batch_max_keys, selects, template, debounce_ms) \
         VALUES ('queue', 'queue', 'batch', 1000, ?, ?, 100)",
        (PUBSUB_SELECT, PUBSUB_PUBLISH),
    )
    .await;
    db.trigger("queue", "customers", Some("{{new.id}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;
    flaky.cut();
    db.exec("INSERT INTO customers (id, name, rev) VALUES (1,'Ann',1),(2,'Bob',1)")
        .await;
    wait_for(Duration::from_secs(20), "refused connections", || async {
        (flaky.refused() > 0).then_some(())
    })
    .await;
    // The cut aborts the relay between the proxy and the emulator, and the kind is
    // at-least-once: a publish whose bytes the proxy had already handed on lands in the
    // topic although the engine never reads the answer, and the retry then sends the same
    // batch again after the heal. So each of the two keys may arrive twice — once from the
    // publish that was in flight at the cut, once from the retry — and every message must
    // be one of the two expected ones. A lost key fails the wait below; a stray, a wrong
    // document or a third copy of a key fails here (one lane carries one flush at a time,
    // so the cut can strand at most one publish).
    let mut got = ps.pull("retry-s").await;
    flaky.heal();
    got.extend(pubsub_pull_until(&ps, "retry-s", 2, 60).await);
    for m in &got {
        let (doc, key, _) = pubsub_decoded(m);
        match key.as_str() {
            "1" => assert_eq!(doc["name"], "Ann", "the message of key 1: {m:?}"),
            "2" => assert_eq!(doc["name"], "Bob", "the message of key 2: {m:?}"),
            other => panic!("key {other} arrived from this test's two inserts: {m:?}"),
        }
        assert_eq!(
            doc["rev"], 1,
            "the message of key {key} is not the row as it was written"
        );
    }
    for key in ["1", "2"] {
        let n = got.iter().filter(|m| pubsub_decoded(m).1 == key).count();
        assert!(
            (1..=2).contains(&n),
            "key {key} arrived {n} times: both keys arrive at least once, and only the \
             publish that was in flight at the cut may make one of them twice: {got:?}"
        );
    }
    inst.stop().await;
}

/// A publish the service refuses (here: a document over the 10 MB request limit) is bisected:
/// the other keys arrive, and the refused key alone takes the strikes and is dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pubsub_oversized_key_is_refused_alone() {
    let root = need_db!();
    let ps = Pubsub::new(&need_pubsub!());
    let db = Db::fresh(&root, "pubsub_big").await;
    let topic = format!("lwf_big_{}", common::run_suffix());
    let selects = "SELECT c.id AS _key, c.id, CASE WHEN c.id = 99 THEN REPEAT('x', 10500000) ELSE c.name END AS name, c.rev, NULL AS _op FROM customers c WHERE c.id IN (:keys)";
    pubsub_rule(&db, &ps, &topic, "big-s", false, selects).await;
    let inst = Instance::ready(config(&db, &[])).await;
    db.exec("INSERT INTO customers (id, name, rev) VALUES (1,'Ann',1),(2,'Bob',1),(99,'Big',1)")
        .await;
    let got = pubsub_pull_until(&ps, "big-s", 2, 30).await;
    let mut keys: Vec<String> = got.iter().map(|m| pubsub_decoded(m).1).collect();
    keys.sort();
    assert_eq!(keys, vec!["1", "2"]);
    wait_for(
        Duration::from_secs(90),
        "key 99 dropped after its strikes",
        || async {
            db.status("queue")
                .await
                .and_then(|s| s.3)
                .filter(|e| e.contains("key `99`"))
                .map(|_| ())
        },
    )
    .await;
    assert!(
        ps.pull("big-s").await.is_empty(),
        "the refused key was sent"
    );
    inst.stop().await;
}

/// Reads one HTTP request (head and body by Content-Length) from a connection.
async fn pubsub_read_request(s: &mut tokio::net::TcpStream) -> Option<(String, Vec<u8>)> {
    use tokio::io::AsyncReadExt;
    let mut buf: Vec<u8> = Vec::new();
    let mut chunk = [0u8; 8192];
    let head_end = loop {
        if let Some(p) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break p;
        }
        let n = s.read(&mut chunk).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
    let len = head
        .lines()
        .find_map(|l| {
            l.to_ascii_lowercase()
                .strip_prefix("content-length:")
                .and_then(|v| v.trim().parse::<usize>().ok())
        })
        .unwrap_or(0);
    while buf.len() < head_end + 4 + len {
        let n = s.read(&mut chunk).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    Some((head, buf[head_end + 4..head_end + 4 + len].to_vec()))
}

/// A TCP stand-in in front of the emulator. The `nth` publish request is answered 500 and never
/// forwarded; every other request is forwarded on its own connection (closed after the answer).
struct PubsubInject {
    port: u16,
}

impl PubsubInject {
    async fn start(upstream: &'static str, nth: usize) -> PubsubInject {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let publishes = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let publishes = publishes.clone();
                tokio::spawn(PubsubInject::serve(client, upstream, nth, publishes));
            }
        });
        PubsubInject { port }
    }

    async fn serve(
        mut client: tokio::net::TcpStream,
        upstream: &'static str,
        nth: usize,
        publishes: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    ) {
        use tokio::io::AsyncWriteExt;
        let Some((head, body)) = pubsub_read_request(&mut client).await else {
            return;
        };
        let first = head.lines().next().unwrap_or("").to_string();
        if first.contains(":publish") {
            let n = publishes.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
            if n == nth {
                let text = r#"{"error":{"code":500,"status":"INTERNAL","message":"injected"}}"#;
                let resp = format!(
                    "HTTP/1.1 500 Internal Server Error\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{text}",
                    text.len()
                );
                let _ = client.write_all(resp.as_bytes()).await;
                let _ = client.shutdown().await;
                return;
            }
        }
        let Ok(mut up) = tokio::net::TcpStream::connect(upstream).await else {
            return;
        };
        let rest = head.split_once("\r\n").map(|(_, r)| r).unwrap_or("");
        let mut fwd = format!("{first}\r\nConnection: close\r\n{rest}\r\n\r\n").into_bytes();
        fwd.extend_from_slice(&body);
        if up.write_all(&fwd).await.is_err() {
            return;
        }
        // The answer by its Content-Length (the emulator keeps the connection open otherwise).
        let Some((rhead, rbody)) = pubsub_read_request(&mut up).await else {
            return;
        };
        let mut answer = format!("{rhead}\r\n\r\n").into_bytes();
        answer.extend_from_slice(&rbody);
        let _ = client.write_all(&answer).await;
        let _ = client.shutdown().await;
    }
}

/// With ordering on, a transient failure of one ordered publish is retried, and the messages of
/// the key still arrive in publish order (the newest state last). No resume call is made.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pubsub_ordering_survives_a_transient_failure_in_order() {
    let root = need_db!();
    let direct = need_pubsub!();
    let ps = Pubsub::new(&direct);
    let upstream: &'static str = Box::leak(
        direct
            .trim_start_matches("http://")
            .to_string()
            .into_boxed_str(),
    );
    // The second publish request of the rule fails once (the second update of the key).
    let proxy = PubsubInject::start(upstream, 2).await;
    let db = Db::fresh(&root, "pubsub_ordfail").await;
    let topic = format!("lwf_ordfail_{}", common::run_suffix());
    ps.topic(&topic).await;
    ps.subscription(&topic, "ordfail-s", true).await;
    db.exec("CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(50), rev INT NULL)")
        .await;
    tables(&db).await;
    db.target(
        "queue",
        "pubsub",
        &format!(
            "gc-pubsub://lwf-test/{topic}?endpoint=http://127.0.0.1:{}",
            proxy.port
        ),
        Some("JSON_LENGTH(JSON_EXTRACT(body, '$.messageIds')) > 0"),
        r#"{"ordering": true}"#,
    )
    .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, batch_max_keys, selects, template, debounce_ms) \
         VALUES ('queue', 'queue', 'batch', 1000, ?, ?, 100)",
        (PUBSUB_SELECT, PUBSUB_PUBLISH),
    )
    .await;
    db.trigger("queue", "customers", Some("{{new.id}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;
    // One change at a time: each is delivered before the next is made, so the second publish
    // (v2) is the one the proxy refuses, and v3 waits behind its retry.
    db.exec("INSERT INTO customers (id, name, rev) VALUES (1,'v1',1)")
        .await;
    let mut got = pubsub_pull_until(&ps, "ordfail-s", 1, 60).await;
    db.exec("UPDATE customers SET name = 'v2', rev = 2 WHERE id = 1")
        .await;
    got.extend(pubsub_pull_until(&ps, "ordfail-s", 1, 60).await);
    db.exec("UPDATE customers SET name = 'v3', rev = 3 WHERE id = 1")
        .await;
    got.extend(pubsub_pull_until(&ps, "ordfail-s", 1, 60).await);
    let revs: Vec<i64> = got
        .iter()
        .map(|m| {
            let (doc, key, _) = pubsub_decoded(m);
            assert_eq!(key, "1");
            doc["rev"].as_i64().unwrap()
        })
        .collect();
    assert_eq!(
        revs,
        vec![1, 2, 3],
        "the messages of the key are out of order"
    );
    assert!(
        ps.pull("ordfail-s").await.is_empty(),
        "a key was sent twice"
    );
    inst.stop().await;
}

/// `LAZYWF_ALLOWED_HOSTS`: a target whose endpoint host is not listed is refused at load, and
/// its rule's `last_error` names the host and the setting; a listed host delivers. The names
/// are matched as written (`localhost` is not `127.0.0.1`, and nothing is resolved).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn allowed_hosts_refuse_unlisted_endpoints() {
    let root = need_db!();
    let db = Db::fresh(&root, "allowlist").await;
    shop(&db).await;
    let mock = Mock::start().await;
    let listed = mock.url();
    let unlisted = listed.replace("127.0.0.1", "localhost");
    db.target("listed", "http", &listed, None, "{}").await;
    db.target("unlisted", "http", &unlisted, None, "{}").await;
    for (rule, target) in [("ok", "listed"), ("no", "unlisted")] {
        db.exec_params(
            "INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES (?, ?, 'POST /hook HTTP/1.1\n\n{{join keys \",\"}}', 100)",
            (rule, target),
        )
        .await;
        db.trigger(rule, "orders", Some("{{new.id}}"), None).await;
    }
    let inst = Instance::ready(config(&db, &[("LAZYWF_ALLOWED_HOSTS", "127.0.0.1")])).await;
    db.exec("INSERT INTO orders VALUES (7, 1, 'new', 1)").await;
    db.tick().await;
    wait_for(
        Duration::from_secs(10),
        "the listed target delivers",
        || async { mock.requests().iter().any(|r| r.body == "7").then_some(()) },
    )
    .await;
    wait_for(
        Duration::from_secs(10),
        "the unlisted rule's error",
        || async {
            let (_, _, _, err) = db.status("no").await?;
            err.filter(|e| e.contains("localhost")).map(|_| ())
        },
    )
    .await;
    let (_, _, _, err) = db.status("no").await.unwrap();
    assert!(
        err.as_deref()
            .is_some_and(|e| e.contains("LAZYWF_ALLOWED_HOSTS")),
        "{err:?}"
    );
    // Only the listed target was called, and only with the listed rule's key.
    assert!(mock.requests().iter().all(|r| r.body == "7"));
    inst.stop().await;
}

/// The default of `LAZYWF_ALLOWED_HOSTS` denies every target: with the variable unset (the empty
/// value is the unset one) the target is refused at load, its rule's `last_error` names the
/// variable and the `*` opt-out, and the backend is never called. `*` brings it back to life.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn allowed_hosts_unset_denies_every_target() {
    let root = need_db!();
    let db = Db::fresh(&root, "allowdeny").await;
    shop(&db).await;
    let mock = Mock::start().await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES (?, ?, 'POST /hook HTTP/1.1\n\n{{join keys \",\"}}', 100)",
        ("hook", "hook"),
    )
    .await;
    db.trigger("hook", "orders", Some("{{new.id}}"), None).await;

    let inst = Instance::ready(config(&db, &[("LAZYWF_ALLOWED_HOSTS", "")])).await;
    db.exec("INSERT INTO orders VALUES (8, 1, 'new', 1)").await;
    db.tick().await;
    wait_for(
        Duration::from_secs(10),
        "the denied rule's error",
        || async {
            let (_, _, _, err) = db.status("hook").await?;
            err.filter(|e| e.contains("LAZYWF_ALLOWED_HOSTS is not set"))
                .map(|_| ())
        },
    )
    .await;
    let (_, _, _, err) = db.status("hook").await.unwrap();
    let err = err.unwrap();
    assert!(err.contains("127.0.0.1"), "{err}");
    assert!(err.contains('*'), "{err}");
    // The refused target's backend never heard from the engine.
    assert!(mock.requests().is_empty(), "{:?}", mock.requests());
    inst.stop().await;

    // `*` is the opt out: the same rule delivers now. The denied key of the first phase was
    // never struck (nothing was sent, so nothing was judged), so it comes along in the batch.
    mock.clear();
    let inst = Instance::ready(config(&db, &[("LAZYWF_ALLOWED_HOSTS", "*")])).await;
    db.exec("INSERT INTO orders VALUES (9, 1, 'new', 1)").await;
    db.tick().await;
    wait_for(
        Duration::from_secs(10),
        "the allowed target delivers",
        || async {
            mock.requests()
                .iter()
                .any(|r| r.body.split(',').any(|k| k == "9"))
                .then_some(())
        },
    )
    .await;
    inst.stop().await;
}

/// An http endpoint whose URL is a secret (`env://NAME` / `file:///path`): the incoming webhook of a
/// business app, where everything below the host *is* the credential. The URL is resolved on every
/// request, so a rotated file applies without a reload; the template context, the log and
/// `last_error` see the origin only; the request line calls the webhook exactly as the file gives
/// it, with no trailing slash added; and `LAZYWF_ALLOWED_HOSTS` is checked against the host the
/// reference holds at that moment, not the one the target was loaded with.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_secret_endpoint_calls_the_webhook_exactly_as_given() {
    let root = need_db!();
    let db = Db::fresh(&root, "secretep").await;
    shop(&db).await;
    let mock = Mock::start().await;
    // The same secret directory the other reference tests use (it is one process-wide setting).
    let dir = std::env::current_dir().unwrap().join("tmp/out/secrets");
    std::fs::create_dir_all(&dir).unwrap();
    let hook = dir.join("incoming-webhook");
    std::env::set_var("LAZYWF_SECRET_DIRS", dir.display().to_string());
    // Everything after the host is the credential.
    std::fs::write(
        &hook,
        format!(
            "http://{}/services/T0000/B0000/WEbhook5ecret?token=Qz9x\n",
            mock.addr
        ),
    )
    .unwrap();

    db.target(
        "hook",
        "http",
        &format!("file://{}", hook.display()),
        None,
        "{}",
    )
    .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES (?, ?, ?, 100)",
        (
            "hook",
            "hook",
            r#"POST / HTTP/1.1
Content-Type: application/json

{"keys":{{join keys ","}},"url":{{json endpoint.url}}}"#,
        ),
    )
    .await;
    db.trigger("hook", "orders", Some("{{new.id}}"), None).await;

    let inst = Instance::ready(config(&db, &[("LAZYWF_ALLOWED_HOSTS", "127.0.0.1")])).await;
    db.exec("INSERT INTO orders VALUES (7, 1, 'new', 1)").await;
    db.tick().await;
    let got = wait_for(Duration::from_secs(30), "the webhook is called", || async {
        mock.requests()
            .into_iter()
            .find(|r| r.path == "/services/T0000/B0000/WEbhook5ecret?token=Qz9x")
    })
    .await;
    // Called exactly as the file gives it: the endpoint's own path and query, nothing appended,
    // and the `Host` of the resolved URL.
    assert_eq!(got.method, "POST");
    assert_eq!(got.header("host"), Some(mock.addr.to_string().as_str()));
    // What the template sees of the endpoint: the origin, and nothing below it.
    assert_eq!(
        got.body,
        format!("{{\"keys\":7,\"url\":\"http://{}/…\"}}", mock.addr)
    );

    // Rotated to a host the operator did not allow: refused before anything is sent, and the
    // rule's `last_error` names the host and the setting — never the path it stands for.
    mock.clear();
    std::fs::write(
        &hook,
        format!(
            "http://localhost:{}/services/T0000/B0000/ROTATED-path-9f2?token=Qz9x\n",
            mock.addr.port()
        ),
    )
    .unwrap();
    db.exec("INSERT INTO orders VALUES (8, 1, 'paid', 2)").await;
    db.tick().await;
    wait_for(
        Duration::from_secs(30),
        "the unlisted host is refused",
        || async {
            let (_, _, _, err) = db.status("hook").await?;
            err.filter(|e| e.contains("localhost") && e.contains("LAZYWF_ALLOWED_HOSTS"))
                .map(|_| ())
        },
    )
    .await;
    assert!(
        mock.requests().iter().all(|r| !r.path.contains("ROTATED")),
        "an unlisted host was called: {:?}",
        mock.requests()
            .iter()
            .map(|r| r.path.clone())
            .collect::<Vec<_>>()
    );

    // Rotated back, to another path: the next request uses it without a reload, still exactly as
    // the file gives it.
    mock.clear();
    std::fs::write(&hook, format!("http://{}/hooks/rotated-4c1\n", mock.addr)).unwrap();
    db.exec("INSERT INTO orders VALUES (9, 1, 'sent', 3)").await;
    db.tick().await;
    let got = wait_for(
        Duration::from_secs(30),
        "the rotated secret delivers",
        || async {
            mock.requests()
                .into_iter()
                .find(|r| r.path == "/hooks/rotated-4c1")
        },
    )
    .await;
    assert_eq!(got.path, "/hooks/rotated-4c1");
    // The document the template built names the origin, and nothing below it. (Which keys it
    // carries is the engine's business: a key the flush lost waits in the buffer and rides out
    // with the next one.)
    assert!(
        got.body
            .contains(&format!("\"url\":\"http://{}/…\"", mock.addr)),
        "{}",
        got.body
    );
    assert!(!got.body.contains("rotated-4c1"), "{}", got.body);
    inst.stop().await;
}

// `eventbridge` targets, against moto (`LAZYWF_TEST_EVENTBRIDGE`, e.g. http://127.0.0.1:34569;
// the `eventbridge` compose profile). The bus is read back the way AWS delivers: a rule on the
// bus with an SQS queue as its target, the queue drained through the SQS API. An entry's
// `DetailType` is the key, its `Detail` the document; the queue message is the event envelope.

const EB_PUT_EVENTS: &str = r#"POST / HTTP/1.1
X-Amz-Target: AWSEvents.PutEvents
Content-Type: application/x-amz-json-1.1

{"Entries": [{{#each docs}}{"Source": "lazywf", "DetailType": {{json key}}, "Detail": {{json (json doc)}}, "EventBusName": {{json endpoint.bus}}}{{#unless @last}}, {{/unless}}{{/each}}]}"#;

/// The same, for the `rev` column: the entry of a row whose `rev` is NULL carries `not-json`
/// as its `Detail`, which EventBridge refuses entry by entry (`MalformedDetail`).
const EB_PUT_EVENTS_BAD_DETAIL: &str = r#"POST / HTTP/1.1
X-Amz-Target: AWSEvents.PutEvents
Content-Type: application/x-amz-json-1.1

{"Entries": [{{#each docs}}{"Source": "lazywf", "DetailType": {{json key}}, "Detail": {{#if doc.rev}}{{json (json doc)}}{{else}}{{json "not-json"}}{{/if}}, "EventBusName": {{json endpoint.bus}}}{{#unless @last}}, {{/unless}}{{/each}}]}"#;

fn eventbridge_root() -> Option<String> {
    common::queues::queue_endpoint("the eventbridge tests", "LAZYWF_TEST_EVENTBRIDGE")
}

/// What waiting for a cold moto costs, in seconds: the `moto:` healthcheck's budget in
/// docker-compose.test.yml (`interval` x `retries`, sized 2026-12-06 from measured cold starts —
/// ~5 s on a busy host, one recorded start past 30 s under host pressure, which is the #276
/// eventbridge flake). `moto_waits_are_gated_by_a_compose_healthcheck` pins this number equal to
/// the healthcheck's; change one, change both.
const MOTO_UP_BUDGET_SECS: u64 = 120;

/// The compose healthcheck is what makes the suites wait on moto the way they wait on the
/// databases: `make test-e2e-queues` and `coverage-e2e` run `up -d --wait`, which now returns
/// only when moto ANSWERS (before FLAKE-17 it had none, `up --wait` returned when the container
/// merely ran, and the first test that called moto died in `Moto::new` at its fixed budget).
/// This test pins the two budgets — the healthcheck's and `MOTO_UP_BUDGET_SECS`, the in-test
/// fallback — so neither can drift into a re-break or a silent skip of the proof.
#[test]
fn moto_waits_are_gated_by_a_compose_healthcheck() {
    let compose = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/docker-compose.test.yml"
    ))
    .unwrap();
    let mut hc: Option<String> = None;
    let mut in_moto = false;
    for line in compose.lines() {
        if line == "  moto:" {
            in_moto = true;
            continue;
        }
        if !in_moto {
            continue;
        }
        if line.starts_with("  ") && !line.starts_with("    ") && line.ends_with(':') {
            break; // the next service
        }
        if let Some(rest) = line.trim().strip_prefix("healthcheck:") {
            hc = Some(rest.to_string());
        }
    }
    let hc = hc.expect(
        "the moto service of docker-compose.test.yml has no healthcheck: `up -d --wait` would \
         return when the container merely runs, which is the #276 eventbridge flake",
    );
    let number = |key: &str| -> u64 {
        let at = hc
            .find(key)
            .unwrap_or_else(|| panic!("moto healthcheck has no {key}: {hc}"));
        hc[at + key.len()..]
            .trim_start()
            .chars()
            .take_while(char::is_ascii_digit)
            .collect::<String>()
            .parse()
            .unwrap_or_else(|_| panic!("moto healthcheck: unreadable {key} in {hc}"))
    };
    let (interval, retries) = (number("interval:"), number("retries:"));
    assert_eq!(
        interval * retries,
        MOTO_UP_BUDGET_SECS,
        "the moto healthcheck budget (interval {interval} s x retries {retries} = {} s) and the \
         in-test fallback MOTO_UP_BUDGET_SECS ({MOTO_UP_BUDGET_SECS} s) are one number, sized \
         from the measured cold starts (docker-compose.test.yml): edit them together",
        interval * retries,
    );
    assert!(
        hc.contains("http://127.0.0.1:5000/"),
        "the moto healthcheck must answer-check the server's own port 5000, as Moto::new does: {hc}"
    );
    // And the failure message must state the budget it enforces (the repo's habit: an assertion
    // that names its own number, so a raised budget that left the message behind is caught here).
    let harness =
        std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/e2e.rs")).unwrap();
    assert!(
        harness.contains(&format!("did not come up within {MOTO_UP_BUDGET_SECS} s")),
        "Moto::new's failure message must state the budget it enforces ({MOTO_UP_BUDGET_SECS} s)"
    );
}

macro_rules! need_eventbridge {
    () => {
        match eventbridge_root() {
            Some(u) => u,
            None => return,
        }
    };
}

/// moto: the EventBridge JSON API (the very API the target calls) and the SQS JSON API the
/// read-back queues are created and drained with. moto answers as the account 123456789012,
/// does not check signatures, and dispatches by the service of the credential scope.
struct Moto {
    root: String,
    client: lazy_wire_fire::http::Client,
}

impl Moto {
    /// Waits for the server. The compose healthcheck (the databases' precedent, see the `moto:`
    /// service of docker-compose.test.yml) is the real gate: the suites `up -d --wait` on it, so
    /// by the time a test runs, moto already answers. This loop is the fallback for a server
    /// started without `--wait`, and its budget is the healthcheck's — the fixed 30 s it carried
    /// before FLAKE-17 was #276's flake: moto imported all of botocore late on a loaded box, and
    /// the first test that called it died here while the `sns` one seconds later passed.
    async fn new(root: &str) -> Moto {
        let moto = Moto {
            root: root.to_string(),
            client: lazy_wire_fire::http::Client::new(
                lazy_wire_fire::http::BaseUrl::parse(root).unwrap(),
                &lazy_wire_fire::tls::TlsSpec::parse(None).unwrap(),
            )
            .unwrap(),
        };
        let mut req = lazy_wire_fire::http::RawRequest {
            method: "GET".into(),
            target: "/".into(),
            headers: Vec::new(),
            body: Vec::new(),
        };
        req.set_header("Host", root.trim_start_matches("http://").to_string());
        let deadline = std::time::Instant::now() + Duration::from_secs(MOTO_UP_BUDGET_SECS);
        loop {
            if matches!(moto.client.send(&req, Duration::from_secs(2)).await, Ok(r) if r.status < 500)
            {
                return moto;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "moto at {root} did not come up within 120 s"
            );
            sleep_ms(200).await;
        }
    }

    async fn call(&self, target: &str, service: &str, body: Value) -> Value {
        let mut req = lazy_wire_fire::http::RawRequest {
            method: "POST".into(),
            target: "/".into(),
            headers: Vec::new(),
            body: body.to_string().into_bytes(),
        };
        req.set_header("Host", self.root.trim_start_matches("http://").to_string());
        req.set_header("Content-Type", "application/x-amz-json-1.1".into());
        req.set_header("X-Amz-Target", target.into());
        req.set_header(
            "Authorization",
            format!("AWS4-HMAC-SHA256 Credential=lazywf/20260101/us-east-1/{service}/aws4_request, SignedHeaders=content-type;host;x-amz-target, Signature=00"),
        );
        let resp = self
            .client
            .send(&req, Duration::from_secs(5))
            .await
            .unwrap();
        assert!(
            resp.status == 200,
            "{target}: {} {}",
            resp.status,
            resp.body_snippet()
        );
        if resp.body.is_empty() {
            return Value::Null;
        }
        serde_json::from_slice(&resp.body).unwrap()
    }

    async fn eb(&self, action: &str, body: Value) -> Value {
        self.call(&format!("AWSEvents.{action}"), "events", body)
            .await
    }

    async fn sqs(&self, action: &str, body: Value) -> Value {
        self.call(&format!("AmazonSQS.{action}"), "sqs", body).await
    }

    /// Creates the bus and a queue, and the rule on the bus that delivers every event of it
    /// to the queue (the SQS target, as AWS would); the queue URL.
    async fn pipe(&self, bus: &str, queue: &str) -> String {
        self.eb("CreateEventBus", json!({"Name": bus})).await;
        self.sqs("CreateQueue", json!({"QueueName": queue})).await;
        let url = format!("{}/123456789012/{queue}", self.root);
        self.eb(
            "PutRule",
            json!({"Name": format!("{bus}-rule"), "EventBusName": bus, "EventPattern": "{}"}),
        )
        .await;
        self.eb(
            "PutTargets",
            json!({"EventBusName": bus, "Rule": format!("{bus}-rule"),
                   "Targets": [{"Id": "sqs",
                                "Arn": format!("arn:aws:sqs:us-east-1:123456789012:{queue}")}]}),
        )
        .await;
        url
    }

    async fn count(&self, url: &str) -> u64 {
        let v = self
            .sqs(
                "GetQueueAttributes",
                json!({"QueueUrl": url, "AttributeNames": ["ApproximateNumberOfMessages"]}),
            )
            .await;
        v["Attributes"]["ApproximateNumberOfMessages"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0)
    }

    /// The messages of the queue as the service holds them, each received once (received
    /// messages stay hidden): `Body` as written and the attributes (`MessageGroupId` and
    /// `MessageDeduplicationId` of a FIFO subscription among them).
    async fn receive(&self, url: &str) -> Vec<Value> {
        let mut out = Vec::new();
        loop {
            let v = self
                .sqs(
                    "ReceiveMessage",
                    json!({"QueueUrl": url, "MaxNumberOfMessages": 10, "WaitTimeSeconds": 0,
                           "VisibilityTimeout": 600, "AttributeNames": ["All"]}),
                )
                .await;
            let got = v
                .get("Messages")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            if got.is_empty() {
                return out;
            }
            out.extend(got);
        }
    }

    /// The event envelopes of the queue, each message received once (received messages stay
    /// hidden): what the rule with its SQS target delivered.
    async fn drain(&self, url: &str) -> Vec<Value> {
        self.receive(url)
            .await
            .iter()
            .map(|m| serde_json::from_str(m["Body"].as_str().unwrap()).unwrap())
            .collect()
    }
}

fn eventbridge_creds() -> String {
    std::env::set_var("LWF_TEST_EVENTBRIDGE_AK", "lazywf");
    std::env::set_var("LWF_TEST_EVENTBRIDGE_SK", "lazywfsecret");
    json!({"access_key_ref": "env://LWF_TEST_EVENTBRIDGE_AK",
           "secret_key_ref": "env://LWF_TEST_EVENTBRIDGE_SK"})
    .to_string()
}

/// A customers table (with a `rev` column) and the rule `bus` that puts each changed row to
/// `bus` (one PutEvents per flush, `batch_max_keys` at the documented maximum of 10).
async fn eventbridge_rule(db: &Db, root: &str, bus: &str, template: &str, selects: &str) {
    db.exec("CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(50), rev INT NULL)")
        .await;
    tables(db).await;
    db.target(
        "bus",
        "eventbridge",
        &format!("aws-eventbridge://us-east-1/{bus}?endpoint={root}"),
        Some("JSON_EXTRACT(body, '$.EventId') IS NOT NULL"),
        &eventbridge_creds(),
    )
    .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, batch_max_keys, selects, template, debounce_ms) \
         VALUES ('bus', 'bus', 'batch', 10, ?, ?, 100)",
        (selects, template),
    )
    .await;
    db.trigger("bus", "customers", Some("{{new.id}}"), None)
        .await;
}

/// Every changed key arrives once, as an event on the bus: `DetailType` is the key, `Detail`
/// the document, read back through the rule with its SQS target.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn eventbridge_every_changed_key_arrives_as_an_event() {
    let root = need_db!();
    let endpoint = need_eventbridge!();
    let moto = Moto::new(&endpoint).await;
    let bus = format!("lwf-eb-every-{}", common::run_suffix());
    let db = Db::fresh(&root, "eb_every").await;
    let url = moto.pipe(&bus, &bus.replace('-', "_")).await;
    eventbridge_rule(
        &db,
        &endpoint,
        &bus,
        EB_PUT_EVENTS,
        "SELECT c.id AS _key, c.id, c.name FROM customers c WHERE c.id IN (:keys)",
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;
    db.exec(
        "INSERT INTO customers (id, name) VALUES (1,'Ann'),(2,'Bob'),(3,'Cy'),(4,'Di'),(5,'Ed')",
    )
    .await;
    wait_for(Duration::from_secs(20), "five events", || async {
        (moto.count(&url).await == 5).then_some(())
    })
    .await;
    sleep_ms(2000).await;
    assert_eq!(moto.count(&url).await, 5, "a key was sent twice");
    let mut events = moto.drain(&url).await;
    assert_eq!(events.len(), 5);
    events.sort_by_key(|e| e["detail-type"].as_str().unwrap_or("").to_string());
    let names = ["Ann", "Bob", "Cy", "Di", "Ed"];
    for (i, e) in events.iter().enumerate() {
        assert_eq!(e["source"], "lazywf", "the source of the event");
        assert_eq!(
            e["detail-type"],
            Value::from((i + 1).to_string()),
            "the detail-type is the row key"
        );
        assert_eq!(
            e["detail"],
            json!({"id": i + 1, "name": names[i]}),
            "the detail is the document"
        );
    }
    assert!(
        db.status("bus").await.and_then(|s| s.3).is_none(),
        "accepted entries left an error"
    );
    inst.stop().await;
}

/// One entry of a batch carries a `Detail` that is not JSON: the service refuses that entry
/// (`MalformedDetail`) and the other entries of the same request are delivered; only the
/// refused key drops.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn eventbridge_refuses_a_bad_entry_and_delivers_the_good_ones() {
    let root = need_db!();
    let endpoint = need_eventbridge!();
    let moto = Moto::new(&endpoint).await;
    let bus = format!("lwf-eb-bad-{}", common::run_suffix());
    let db = Db::fresh(&root, "eb_bad").await;
    let url = moto.pipe(&bus, &bus.replace('-', "_")).await;
    eventbridge_rule(
        &db,
        &endpoint,
        &bus,
        EB_PUT_EVENTS_BAD_DETAIL,
        "SELECT c.id AS _key, c.id, c.name, c.rev FROM customers c WHERE c.id IN (:keys)",
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;
    // Key 4 is the one whose `Detail` renders as `not-json` (its `rev` is NULL).
    db.exec("INSERT INTO customers (id, name, rev) VALUES (1,'Ann',1),(2,'Bob',1),(3,'Cy',1),(4,'Di',NULL)")
        .await;
    wait_for(Duration::from_secs(30), "three events", || async {
        (moto.count(&url).await == 3).then_some(())
    })
    .await;
    wait_for(Duration::from_secs(30), "the refused entry", || async {
        db.status("bus")
            .await
            .and_then(|s| s.3)
            .filter(|e| e.contains("MalformedDetail"))
            .map(|_| ())
    })
    .await;
    sleep_ms(2000).await;
    assert_eq!(moto.count(&url).await, 3, "the refused key was sent");
    let mut keys: Vec<String> = moto
        .drain(&url)
        .await
        .iter()
        .map(|e| e["detail-type"].as_str().unwrap_or("").to_string())
        .collect();
    keys.sort();
    assert_eq!(keys, ["1", "2", "3"], "the good entries went through");
    inst.stop().await;
}

// ---------------------------------------------------------------------------------------------
// `sns` targets, against moto (`LAZYWF_TEST_SNS`, e.g. http://127.0.0.1:34569; the `sns` compose
// profile). One action is one `PublishBatch` in the query protocol: a form body whose entries are
// `PublishBatchRequestEntries.member.<n>.<Field>` with `n` from 1 (`{{add @index 1}}`), and an XML
// answer that says per entry what happened. The topic is read back the way AWS delivers: a
// subscription of an SQS queue on the topic, the queue drained through the SQS API, which gives
// the notification envelope with the published message in its `Message` field.

const SNS_PUBLISH_BATCH: &str = r#"POST / HTTP/1.1
Content-Type: application/x-www-form-urlencoded

Action=PublishBatch&Version=2010-03-31&TopicArn={{url_encode endpoint.topic_arn}}{{#each docs}}&PublishBatchRequestEntries.member.{{add @index 1}}.Id={{@index}}&PublishBatchRequestEntries.member.{{add @index 1}}.Message={{url_encode (json doc)}}{{/each}}"#;

/// The same, for a FIFO topic: every entry carries the key as its `MessageGroupId` and the row's
/// `version` as its `MessageDeduplicationId` (both required of a FIFO topic's messages).
const SNS_PUBLISH_FIFO: &str = r#"POST / HTTP/1.1
Content-Type: application/x-www-form-urlencoded

Action=PublishBatch&Version=2010-03-31&TopicArn={{url_encode endpoint.topic_arn}}{{#each docs}}&PublishBatchRequestEntries.member.{{add @index 1}}.Id={{@index}}&PublishBatchRequestEntries.member.{{add @index 1}}.Message={{url_encode (json doc)}}&PublishBatchRequestEntries.member.{{add @index 1}}.MessageGroupId={{url_encode key}}&PublishBatchRequestEntries.member.{{add @index 1}}.MessageDeduplicationId={{url_encode doc.version}}{{/each}}"#;

/// The same without the `MessageGroupId`, which a FIFO topic requires: the target is to refuse it
/// before the request goes out (`sns::entries_ok`).
const SNS_PUBLISH_NO_GROUP: &str = r#"POST / HTTP/1.1
Content-Type: application/x-www-form-urlencoded

Action=PublishBatch&Version=2010-03-31&TopicArn={{url_encode endpoint.topic_arn}}{{#each docs}}&PublishBatchRequestEntries.member.{{add @index 1}}.Id={{@index}}&PublishBatchRequestEntries.member.{{add @index 1}}.Message={{url_encode (json doc)}}&PublishBatchRequestEntries.member.{{add @index 1}}.MessageDeduplicationId={{url_encode doc.version}}{{/each}}"#;

fn sns_root() -> Option<String> {
    common::queues::queue_endpoint("the sns tests", "LAZYWF_TEST_SNS")
}

macro_rules! need_sns {
    () => {
        match sns_root() {
            Some(u) => u,
            None => return,
        }
    };
}

impl Moto {
    /// One call of the query protocol (`Action=…&Version=…`, the `param.n` notation), which is
    /// how the SNS API documents itself; the status and the answer's text. The values of these
    /// calls hold no `&` or `=`, so they go in as they are.
    async fn query(&self, service: &str, params: &[(String, String)]) -> (u16, String) {
        let mut pairs: Vec<String> = Vec::new();
        for (k, v) in params {
            pairs.push(format!("{k}={v}"));
        }
        let mut req = lazy_wire_fire::http::RawRequest {
            method: "POST".into(),
            target: "/".into(),
            headers: Vec::new(),
            body: pairs.join("&").into_bytes(),
        };
        req.set_header("Host", self.root.trim_start_matches("http://").to_string());
        req.set_header(
            "Content-Type",
            "application/x-www-form-urlencoded".to_string(),
        );
        req.set_header(
            "Authorization",
            format!("AWS4-HMAC-SHA256 Credential=lazywf/20260101/us-east-1/{service}/aws4_request, SignedHeaders=content-type;host, Signature=00"),
        );
        let resp = self
            .client
            .send(&req, Duration::from_secs(10))
            .await
            .unwrap();
        (
            resp.status,
            String::from_utf8_lossy(&resp.body).into_owned(),
        )
    }

    async fn sns(&self, action: &str, params: &[(&str, &str)]) -> String {
        let mut pairs: Vec<(String, String)> = vec![
            ("Action".to_string(), action.to_string()),
            ("Version".to_string(), "2010-03-31".to_string()),
        ];
        pairs.extend(params.iter().map(|(k, v)| (k.to_string(), v.to_string())));
        let (status, xml) = self.query("sns", &pairs).await;
        assert_eq!(status, 200, "SNS {action}: {xml}");
        xml
    }

    /// The text of the first `<tag>…</tag>` of an answer.
    fn tag(xml: &str, name: &str) -> String {
        let open = format!("<{name}>");
        let close = format!("</{name}>");
        let from = xml
            .find(&open)
            .unwrap_or_else(|| panic!("no {open} in {xml}"))
            + open.len();
        let end = xml[from..]
            .find(&close)
            .unwrap_or_else(|| panic!("no {close} in {xml}"));
        xml[from..from + end].to_string()
    }

    /// Creates the topic (a FIFO one when `name` ends in `.fifo`) and returns its ARN.
    async fn create_topic(&self, name: &str) -> String {
        let mut params: Vec<(&str, &str)> = vec![("Name", name)];
        if name.ends_with(".fifo") {
            params.push(("Attributes.entry.1.key", "FifoTopic"));
            params.push(("Attributes.entry.1.value", "true"));
        }
        let xml = self.sns("CreateTopic", &params).await;
        Self::tag(&xml, "TopicArn")
    }

    /// Creates the queue (FIFO when `fifo`) and returns its URL, as the read-back of a topic.
    async fn create_queue(&self, name: &str, fifo: bool) -> String {
        let body = if fifo {
            json!({"QueueName": name, "Attributes": {"FifoQueue": "true", "ContentBasedDeduplication": "true"}})
        } else {
            json!({"QueueName": name})
        };
        self.sqs("CreateQueue", body).await;
        format!("{}/123456789012/{name}", self.root)
    }

    /// Subscribes the queue (by its ARN) to the topic: what AWS then delivers to the queue.
    async fn subscribe(&self, topic_arn: &str, queue_arn: &str) {
        self.sns(
            "Subscribe",
            &[
                ("TopicArn", topic_arn),
                ("Protocol", "sqs"),
                ("Endpoint", queue_arn),
            ],
        )
        .await;
    }

    /// The topic with one queue subscribed to it: the ARN (what the target publishes to) and the
    /// queue URL (what the test drains).
    async fn pipe_topic(&self, topic: &str, queue: &str, fifo: bool) -> (String, String) {
        let arn = self.create_topic(topic).await;
        let url = self.create_queue(queue, fifo).await;
        self.subscribe(&arn, &format!("arn:aws:sqs:us-east-1:123456789012:{queue}"))
            .await;
        (arn, url)
    }
}

fn sns_vars(extra: Option<(&str, Value)>) -> String {
    std::env::set_var("LWF_TEST_SNS_AK", "lazywf");
    std::env::set_var("LWF_TEST_SNS_SK", "lazywfsecret");
    let mut vars = json!({"access_key_ref": "env://LWF_TEST_SNS_AK",
                          "secret_key_ref": "env://LWF_TEST_SNS_SK"});
    if let Some((k, v)) = extra {
        vars.as_object_mut().unwrap().insert(k.into(), v);
    }
    vars.to_string()
}

/// A customers table (with `rev` and a `payload`) and the rule `topic` that publishes each
/// changed row to `topic` (one PublishBatch per flush, `batch_max_keys` at the documented
/// maximum of 10). `extra` adds target vars (a raised `maximum_message_size`).
async fn sns_rule(
    db: &Db,
    root: &str,
    topic: &str,
    template: &str,
    selects: &str,
    extra: Option<(&str, Value)>,
) {
    db.exec(
        "CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(50), rev INT NULL, payload MEDIUMTEXT NULL)",
    )
    .await;
    tables(db).await;
    db.target(
        "topic",
        "sns",
        &format!("aws-sns://us-east-1/123456789012/{topic}?endpoint={root}"),
        Some("JSON_EXTRACT(body, '$.MessageId') IS NOT NULL"),
        &sns_vars(extra),
    )
    .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, fire_per, batch_max_keys, selects, template, debounce_ms) \
         VALUES ('topic', 'topic', 'batch', 10, ?, ?, 100)",
        (selects, template),
    )
    .await;
    db.trigger("topic", "customers", Some("{{new.id}}"), None)
        .await;
}

/// The documents of the messages the queue holds, in key order: what a subscription of the topic
/// delivered, each message received once. A message is the document, as the template published it.
async fn published(moto: &Moto, url: &str) -> Vec<Value> {
    let mut docs: Vec<Value> = moto
        .drain(url)
        .await
        .iter()
        .map(|e| {
            let message = e["Message"].as_str().unwrap_or_default();
            serde_json::from_str(message)
                .unwrap_or_else(|e| panic!("the message is not the document: {message}: {e}"))
        })
        .collect();
    docs.sort_by_key(|d| d["id"].as_i64().unwrap_or(0));
    docs
}

/// The documents of the FIFO messages the queue holds, with what the subscription carried of
/// each: `(document, MessageGroupId, MessageDeduplicationId)`, in key order.
async fn published_fifo(moto: &Moto, url: &str) -> Vec<(Value, String, String)> {
    let mut docs: Vec<(Value, String, String)> = moto
        .receive(url)
        .await
        .iter()
        .map(|e| {
            let envelope = e["Body"].as_str().unwrap_or_default();
            let envelope: Value = serde_json::from_str(envelope)
                .unwrap_or_else(|err| panic!("the body is not a notification: {envelope}: {err}"));
            let message = envelope["Message"].as_str().unwrap_or_default();
            (
                serde_json::from_str(message).unwrap_or_else(|err| {
                    panic!("the message is not the document: {message}: {err}")
                }),
                e["Attributes"]["MessageGroupId"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string(),
                e["Attributes"]["MessageDeduplicationId"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string(),
            )
        })
        .collect();
    docs.sort_by_key(|(d, _, _)| d["id"].as_i64().unwrap_or(0));
    docs
}

/// Every changed key arrives once, as a message of the topic: the document is the message, read
/// back through the SQS subscription.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sns_every_changed_key_arrives_as_a_message() {
    let root = need_db!();
    let endpoint = need_sns!();
    let moto = Moto::new(&endpoint).await;
    let topic = format!("lwf-sns-every-{}", common::run_suffix());
    let queue = topic.replace('-', "_");
    let db = Db::fresh(&root, "sns_every").await;
    let (_arn, url) = moto.pipe_topic(&topic, &queue, false).await;
    sns_rule(
        &db,
        &endpoint,
        &topic,
        SNS_PUBLISH_BATCH,
        "SELECT c.id AS _key, c.id, c.name FROM customers c WHERE c.id IN (:keys)",
        None,
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;
    db.exec(
        "INSERT INTO customers (id, name) VALUES (1,'Ann'),(2,'Bob'),(3,'Cy'),(4,'Di'),(5,'Ed')",
    )
    .await;
    wait_for(Duration::from_secs(20), "five messages", || async {
        (moto.count(&url).await == 5).then_some(())
    })
    .await;
    sleep_ms(2000).await;
    assert_eq!(moto.count(&url).await, 5, "a key was sent twice");
    let names = ["Ann", "Bob", "Cy", "Di", "Ed"];
    let docs = published(&moto, &url).await;
    assert_eq!(docs.len(), 5);
    for (i, d) in docs.iter().enumerate() {
        assert_eq!(
            *d,
            json!({"id": i as i64 + 1, "name": names[i]}),
            "the message is the document of its key"
        );
    }
    assert!(
        db.status("topic").await.and_then(|s| s.3).is_none(),
        "accepted entries left an error"
    );
    inst.stop().await;
}

/// One message of a batch is larger than the topic takes (its document holds a 300 KB `payload`):
/// the service refuses that entry (`InvalidParameter`: Message too long) while the other entries
/// of the same request are delivered, and only the refused key drops. The target states the
/// topic's `MaximumMessageSize` as 1 MiB, which is what lets the large message be sent at all; the
/// topic's own attribute is the default 256 KiB, so it is the service's answer that ends that key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sns_batch_with_one_message_too_long_refuses_only_that_key() {
    let root = need_db!();
    let endpoint = need_sns!();
    let moto = Moto::new(&endpoint).await;
    let topic = format!("lwf-sns-long-{}", common::run_suffix());
    let queue = topic.replace('-', "_");
    let db = Db::fresh(&root, "sns_long").await;
    let (_arn, url) = moto.pipe_topic(&topic, &queue, false).await;
    sns_rule(
        &db,
        &endpoint,
        &topic,
        SNS_PUBLISH_BATCH,
        "SELECT c.id AS _key, c.id, c.name, c.payload FROM customers c WHERE c.id IN (:keys)",
        Some(("maximum_message_size", json!(1_048_576))),
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;
    // Key 4 is the one whose message is over the topic's 256 KiB.
    db.exec(
        "INSERT INTO customers (id, name, payload) VALUES \
         (1,'Ann','a'),(2,'Bob','b'),(3,'Cy','c'),(4,'Di',REPEAT('x',300000))",
    )
    .await;
    wait_for(Duration::from_secs(30), "three messages", || async {
        (moto.count(&url).await == 3).then_some(())
    })
    .await;
    wait_for(Duration::from_secs(30), "the refused entry", || async {
        db.status("topic")
            .await
            .and_then(|s| s.3)
            .filter(|e| e.contains("Message too long"))
            .map(|_| ())
    })
    .await;
    sleep_ms(2000).await;
    assert_eq!(moto.count(&url).await, 3, "the refused key was sent");
    let ids: Vec<i64> = published(&moto, &url)
        .await
        .iter()
        .map(|d| d["id"].as_i64().unwrap_or(0))
        .collect();
    assert_eq!(ids, [1, 2, 3], "the good entries went through");
    inst.stop().await;
}

/// A FIFO topic: every entry carries its `MessageGroupId` (the key) and its
/// `MessageDeduplicationId` (the row's `version`), and the batch goes out and arrives once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sns_fifo_topic_delivers_each_key_once() {
    let root = need_db!();
    let endpoint = need_sns!();
    let moto = Moto::new(&endpoint).await;
    let topic = format!("lwf-sns-fifo-{}.fifo", common::run_suffix());
    let queue = topic.replace('-', "_");
    let db = Db::fresh(&root, "sns_fifo").await;
    let (_arn, url) = moto.pipe_topic(&topic, &queue, true).await;
    sns_rule(
        &db,
        &endpoint,
        &topic,
        SNS_PUBLISH_FIFO,
        "SELECT c.id AS _key, c.id, c.name, c.rev AS version FROM customers c WHERE c.id IN (:keys)",
        None,
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;
    // Every row has its own version: the emulator's FIFO queue deduplicates by
    // `MessageDeduplicationId` alone, where AWS scopes the dedup to the message group (the key),
    // so four rows at version 1 would arrive as one message here. Distinct versions are what a
    // stream of updates holds anyway, and they let the test tell the group from the dedup id.
    db.exec(
        "INSERT INTO customers (id, name, rev) VALUES (1,'Ann',7),(2,'Bob',8),(3,'Cy',9),(4,'Di',10)",
    )
    .await;
    wait_for(Duration::from_secs(20), "four messages", || async {
        (moto.count(&url).await == 4).then_some(())
    })
    .await;
    sleep_ms(2000).await;
    assert_eq!(moto.count(&url).await, 4, "a key was sent twice");
    let names = ["Ann", "Bob", "Cy", "Di"];
    let got = published_fifo(&moto, &url).await;
    for (i, (doc, group, dedup)) in got.iter().enumerate() {
        let key = i as i64 + 1;
        assert_eq!(
            *doc,
            json!({"id": key, "name": names[i], "version": 6 + key}),
            "the message is the document of its key"
        );
        // What the two fields of the entry are for: the key keeps the messages of one row in
        // order, the row's version is what a redelivery of the same change is deduplicated by.
        assert_eq!(
            group,
            &key.to_string(),
            "the group of a FIFO entry is its key"
        );
        assert_eq!(
            dedup,
            &(6 + key).to_string(),
            "the dedup id of a FIFO entry is the row's version"
        );
    }
    assert!(
        db.status("topic").await.and_then(|s| s.3).is_none(),
        "accepted entries left an error"
    );
    inst.stop().await;
}

/// A FIFO entry without its `MessageGroupId` is refused where it is rendered, before the request
/// goes out: the status names the field, and nothing reaches the topic (a request that went out
/// would answer `InvalidParameter` instead).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sns_fifo_entry_without_a_group_id_is_refused_before_it_is_sent() {
    let root = need_db!();
    let endpoint = need_sns!();
    let moto = Moto::new(&endpoint).await;
    let topic = format!("lwf-sns-nogroup-{}.fifo", common::run_suffix());
    let queue = topic.replace('-', "_");
    let db = Db::fresh(&root, "sns_nogroup").await;
    let (_arn, url) = moto.pipe_topic(&topic, &queue, true).await;
    sns_rule(
        &db,
        &endpoint,
        &topic,
        SNS_PUBLISH_NO_GROUP,
        "SELECT c.id AS _key, c.id, c.name, c.rev AS version FROM customers c WHERE c.id IN (:keys)",
        None,
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;
    db.exec("INSERT INTO customers (id, name, rev) VALUES (1,'Ann',1),(2,'Bob',1)")
        .await;
    wait_for(Duration::from_secs(30), "the refusal", || async {
        db.status("topic")
            .await
            .and_then(|s| s.3)
            .filter(|e| e.contains("MessageGroupId"))
            .map(|_| ())
    })
    .await;
    let error = db.status("topic").await.and_then(|s| s.3).unwrap();
    assert!(
        error.contains("non-empty value"),
        "the refusal says what is missing: {error}"
    );
    assert_eq!(moto.count(&url).await, 0, "a refused batch was sent");
    inst.stop().await;
}

// ---------------------------------------------------------------------------------------------
// The pgoutput SOURCE (issue #57): a PostgreSQL publisher with wal_level=logical — the compose
// `pgsrc` service (`LAZYWF_TEST_PG=1`, `make test-e2e-pgsrc`). lazyview integrates PostgreSQL as
// a replication source and lazywf copies the reader when it lands; these tests prepare the
// matrix. They drive the publisher through SQL only (the slot functions of the server itself),
// never the replication protocol: the walsender transport (START_REPLICATION, CopyData 'w'/'k'
// framing, keepalives, standby status updates) belongs to the replication client crate that
// arrives with the engine PR, and no such client lives in src/ (the reader code is copy-set-only,
// CLAUDE.md). src/pgoutput.rs decodes the payloads these peek rows carry.

/// The publisher's DSN when the suite has one (`LAZYWF_TEST_PG=1`); `LAZYWF_TEST_PG_DSN` points
/// it somewhere other than the compose `pgsrc` service.
fn pg_src_dsn() -> Option<String> {
    match std::env::var("LAZYWF_TEST_PG")
        .ok()
        .filter(|v| !v.is_empty())
    {
        Some(_) => Some(std::env::var("LAZYWF_TEST_PG_DSN").unwrap_or_else(|_| {
            "host=127.0.0.1 port=34532 user=lwfsrc password=lwfsrcpw dbname=lwfsrc".to_string()
        })),
        None => {
            eprintln!("LAZYWF_TEST_PG not set: skipping (make test-e2e-pgsrc)");
            None
        }
    }
}

macro_rules! need_pg_src {
    () => {
        match pg_src_dsn() {
            Some(d) => d,
            None => return,
        }
    };
}

/// The test table, its publication and the peeked slot: names of these tests only, created and
/// dropped by them (a leftover from an interrupted run is dropped at the start).
const PG_SRC_TABLE: &str = "pgsrc_items";
const PG_SRC_PUB: &str = "lwf_pgsrc_pub";
const PG_SRC_SLOT: &str = "lwf_pgsrc_peek";

/// The publisher as the replication role (docker/pgsrc/init.sql).
async fn pg_src_client(dsn: &str) -> tokio_postgres::Client {
    let (client, conn) = tokio_postgres::connect(dsn, tokio_postgres::NoTls)
        .await
        .expect("the pgsrc publisher: compose profile `pgsrc` (make test-e2e-pgsrc)");
    tokio::spawn(conn);
    client
}

/// The pgoutput payloads the slot holds, without consuming them: one row per message, `data`
/// the payload bytes verbatim (the OUT columns are `slot_name, lsn` — the aliases pin the
/// names, which differ between minor lines). The variadic options are what the replication
/// client will pass in START_REPLICATION: protocol version 1, the one publication.
async fn pg_peek(pg: &tokio_postgres::Client) -> Vec<tokio_postgres::Row> {
    let slot = PG_SRC_SLOT.to_string();
    let sql = format!(
        "SELECT lsn::text, xid::text, data \
           FROM pg_logical_slot_peek_binary_changes($1, NULL, NULL, \
                'proto_version', '1', 'publication_names', '{PG_SRC_PUB}') AS t(lsn, xid, data)"
    );
    pg.query(&sql, &[&slot]).await.unwrap()
}

/// The message kinds of the peeked payloads decoded by lazyview's reader: every payload
/// must parse, and a parse error here is a decoder bug found against a real PostgreSQL
/// publisher — report it (issue #57), never loosen this.
fn pg_decode(rows: &[tokio_postgres::Row]) -> Vec<lazyview::pgoutput::Message<'_>> {
    rows.iter()
        .map(|r| {
            let data = r.get::<_, &[u8]>(2);
            lazyview::pgoutput::parse(data).unwrap_or_else(|e| {
                panic!("the decoder refused a real publisher's payload ({e}): {data:?}")
            })
        })
        .collect()
}

/// The cells of a tuple as text (an INSERT of plain columns sends only `'t'` values).
fn pg_tuple(t: &lazyview::pgoutput::Tuple) -> Vec<String> {
    t.columns()
        .map(
            |c| match c.expect("the tuple cells of a parsed message decode") {
                lazyview::pgoutput::Column::Text(v) => String::from_utf8_lossy(v).into_owned(),
                other => panic!("a non-text cell in an INSERT: {other:?}"),
            },
        )
        .collect()
}

/// The publisher is what the pgoutput plugin needs: `wal_level=logical`, a role that may hold
/// slots, and the walsender/slot budgets the reader will use.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pg_publisher_is_a_logical_decoder() {
    let dsn = need_pg_src!();
    let pg = pg_src_client(&dsn).await;
    let wal_level: String = pg
        .query_one("SELECT current_setting('wal_level')", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        wal_level, "logical",
        "the pgoutput plugin needs wal_level=logical"
    );
    let row = pg
        .query_one(
            "SELECT (SELECT rolreplication FROM pg_roles WHERE rolname = current_user), \
                    current_setting('max_replication_slots')::int, \
                    current_setting('max_wal_senders')::int",
            &[],
        )
        .await
        .unwrap();
    assert!(
        row.get::<_, bool>(0),
        "the test role connects without REPLICATION: docker/pgsrc/init.sql"
    );
    assert!(
        row.get::<_, i32>(1) >= 16,
        "max_replication_slots = {}",
        row.get::<_, i32>(1)
    );
    assert!(
        row.get::<_, i32>(2) >= 16,
        "max_wal_senders = {}",
        row.get::<_, i32>(2)
    );
}

/// The SQL half of the reader's future feed: a publication, a pgoutput slot, a commit — and the
/// peek returns it as the BEGIN, RELATION, INSERT, COMMIT payloads `src/pgoutput.rs` decodes
/// (the data column of `pg_logical_slot_peek_binary_changes` is the plugin payload verbatim,
/// the bytes XLogData carries). The drop is clean: no leftover slot pins WAL.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pg_slot_peek_yields_begin_insert_commit() {
    let dsn = need_pg_src!();
    let pg = pg_src_client(&dsn).await;
    // From nothing: drop what an interrupted run may have left (the slot last; it holds WAL,
    // not locks, so the table and publication go first and freely).
    pg.batch_execute(&format!(
        "DROP PUBLICATION IF EXISTS {PG_SRC_PUB};
         DROP TABLE IF EXISTS {PG_SRC_TABLE};
         SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots
          WHERE slot_name = '{PG_SRC_SLOT}'"
    ))
    .await
    .unwrap();
    // Table, then publication, then slot: the slot's consistent point is after both, so every
    // change below it is one the publisher may decode.
    pg.batch_execute(&format!(
        "CREATE TABLE {PG_SRC_TABLE} (id INT PRIMARY KEY, note TEXT);
         CREATE PUBLICATION {PG_SRC_PUB} FOR TABLE {PG_SRC_TABLE}"
    ))
    .await
    .unwrap();
    let slot = PG_SRC_SLOT.to_string();
    let row = pg
        .query_one(
            "SELECT slot_name::text, lsn::text \
               FROM pg_create_logical_replication_slot($1, 'pgoutput', false)",
            &[&slot],
        )
        .await
        .unwrap();
    assert_eq!(row.get::<_, String>(0), PG_SRC_SLOT);
    assert!(
        row.get::<_, String>(1).contains('/'),
        "the consistent point is no LSN"
    );
    // One transaction, two rows: the INSERT two-row statement is a single commit record.
    pg.batch_execute(&format!(
        "INSERT INTO {PG_SRC_TABLE} VALUES (1, 'gift'), (2, 'express')"
    ))
    .await
    .unwrap();

    use lazyview::pgoutput::{replica_identity, Message};

    // Not the kind bytes: the payloads through lazyview's decoder, so the assertions are on
    // what the reader will actually consume. An Err from `parse` is a decoder bug found against
    // a real PostgreSQL 17 publisher (issue #57) — report it, never loosen this.
    let rows = pg_peek(&pg).await;
    let msgs = pg_decode(&rows);
    // The shape of one committed two-row INSERT: the transaction opens with BEGIN and closes
    // with COMMIT, the RELATION describes the table before the INSERTs name it, and the INSERTs
    // come one per row, in the commit's order. (A fresh publisher sends nothing else: no origin,
    // no Type.)
    let [Message::Begin {
        final_lsn,
        xid: begin_xid,
        ..
    }, Message::Relation(rel), Message::Insert {
        rel_id: r1,
        new: t1,
    }, Message::Insert {
        rel_id: r2,
        new: t2,
    }, Message::Commit { commit_lsn, .. }] = &msgs[..]
    else {
        panic!("the peek of the committed two-row INSERT decoded to: {msgs:?}");
    };

    // The RELATION describes the table we created, replica identity DEFAULT (the primary key,
    // which is what an INSERT needs no old tuple for), columns in declaration order with only
    // the key flagged.
    assert_eq!(rel.namespace, "public", "the relation's namespace");
    assert_eq!(rel.name, PG_SRC_TABLE, "the relation's name");
    assert_eq!(
        rel.replica_identity,
        replica_identity::DEFAULT,
        "the relation's replica identity"
    );
    let cols: Vec<_> = rel
        .columns()
        .map(|c| c.expect("the column descriptors of a parsed RELATION decode"))
        .collect();
    let names: Vec<&str> = cols.iter().map(|c| c.name).collect();
    assert_eq!(names, ["id", "note"], "the relation's columns, in order");
    assert!(cols[0].key, "the primary key column is not flagged");
    assert!(!cols[1].key, "the plain column is flagged as a key");

    // The two rows, decoded: the values we inserted, cell by cell, and they name this relation.
    assert_eq!(pg_tuple(t1), ["1", "gift"], "the first INSERT's new tuple");
    assert_eq!(
        pg_tuple(t2),
        ["2", "express"],
        "the second INSERT's new tuple"
    );
    assert_eq!(r1, &rel.rel_id, "the first INSERT names another relation");
    assert_eq!(r2, &rel.rel_id, "the second INSERT names another relation");

    // BEGIN and COMMIT describe the same commit record.
    assert_eq!(
        final_lsn, commit_lsn,
        "the BEGIN's final LSN is not the COMMIT's LSN"
    );

    // One transaction: one xid on every SQL row, not the zero xid of a non-transactional
    // change, and the BEGIN carries that same id.
    let xid = rows[0].get::<_, String>(1);
    assert_ne!(xid, "0");
    assert!(
        rows.iter().all(|r| r.get::<_, String>(1) == xid),
        "the rows do not belong to one transaction"
    );
    assert_eq!(
        begin_xid.to_string(),
        xid,
        "the decoded BEGIN's xid is not the one the publisher reported"
    );

    // Peeking does not consume: the same messages, decoded, again unchanged.
    assert_eq!(
        pg_decode(&pg_peek(&pg).await),
        msgs,
        "peeking advanced the slot"
    );

    // Drop the slot cleanly and confirm it is gone: a leftover slot pins WAL forever.
    pg.execute("SELECT pg_drop_replication_slot($1)", &[&slot])
        .await
        .unwrap();
    let left: i64 = pg
        .query_one(
            "SELECT count(*) FROM pg_replication_slots WHERE slot_name = $1",
            &[&slot],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(left, 0, "the slot survived pg_drop_replication_slot");
    pg.batch_execute(&format!(
        "DROP PUBLICATION {PG_SRC_PUB}; DROP TABLE {PG_SRC_TABLE}"
    ))
    .await
    .unwrap();
}

/// The piece that is missing: real XLogData bytes from a walsender, end to end — START_REPLICATION
/// over a replication connection, the CopyData `'w'`/`'k'` framing, keepalives and standby status
/// updates, feeding `src/pgoutput.rs` with the bytes of a live stream (the peeked payloads above
/// prove the content; this proves the transport carries them). It belongs to the engine PR that
/// follows: the reader and the replication client (lazyview's pgwire-replication client) arrive
/// there, issue #57 — `make test-e2e-pgsrc` runs it with `--ignored` once they do.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the replication client: it activates with the engine PR that lands the reader (issue #57)"]
async fn pg_decode_real_xlogdata_bytes_end_to_end() {
    let _dsn = need_pg_src!();
    unimplemented!("the walsender transport (START_REPLICATION, CopyData framing) is not here yet");
}

/// What `/metrics` says about DML the binlog carried as text: the sample value of
/// `lazywf_statement_events_ignored_total` in the exposition a scrape would be handed (the
/// endpoint's handler renders nothing else).
fn statement_events_ignored(m: &lazy_wire_fire::metrics::Metrics) -> u64 {
    m.render()
        .lines()
        .find_map(|l| l.strip_prefix("lazywf_statement_events_ignored_total "))
        .and_then(|v| v.trim().parse().ok())
        .expect("the counter is on the exposition")
}

/// A session that switches its own `binlog_format` to STATEMENT logs its DML as QUERY events, so
/// the rows are not in the stream: the rules reading the table miss the change and their targets
/// stay wrong until they are rebuilt. The engine must not drop such an event without a trace — one
/// `lazywf_statement_events_ignored_total` count per event, one WARN per table per interval with
/// the kind, the schema, the table and the binlog position, and never the statement text, which in
/// statement format carries the row values.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn statement_format_dml_is_counted_and_warned() {
    let root = need_db!();
    let db = Db::fresh(&root, "stmt_dml").await;
    shop(&db).await;
    let mock = Mock::start().await;
    mock.respond(|_| (200, r#"{"errors":false,"items":[]}"#.into()));
    order_rule(&db, &mock).await;
    let metrics = Arc::new(lazy_wire_fire::metrics::Metrics::default());
    let inst = Instance::ready_with_metrics(config(&db, &[]), metrics.clone()).await;

    // The baseline: a row-format change does reach the target, so a later silence about the
    // statement-format one means the rows were missing and not the rule asleep.
    db.exec("INSERT INTO customers VALUES (1, 'Ann')").await;
    db.exec("INSERT INTO orders VALUES (10, 1, 'new', 12.50)")
        .await;
    wait_for(
        Duration::from_secs(20),
        "orders 10 delivered from its row events",
        || async {
            last_docs(&mock.requests())
                .get("10")
                .cloned()
                .flatten()
                .filter(|d| d["status"] == "new")
        },
    )
    .await;
    inst.quiet().await;
    let before = statement_events_ignored(&metrics);

    // The twisted session: one connection, its own session only — a session variable, never the
    // server's. A server without the variable (MySQL 9 removed `binlog_format`) or without the
    // privilege for it says so, and the test skips with the reason rather than failing. A macro
    // and not a closure: the connection and the instance are each moved into the stop path, which
    // every one of the four reasons below takes exactly once.
    let mut t = db.conn().await;
    macro_rules! skip {
        ($why:expr) => {{
            eprintln!("statement-format DML: skipping, {}", $why);
            t.disconnect().await.ok();
            inst.stop().await;
            return;
        }};
    }
    let log_bin: i64 = t
        .query_first("SELECT @@log_bin")
        .await
        .unwrap_or(None)
        .unwrap_or(0);
    if log_bin == 0 {
        skip!("the server logs no binlog, so no QUERY event would arrive");
    }
    if let Err(e) = t
        .query_drop("SET SESSION binlog_format = 'STATEMENT'")
        .await
    {
        skip!(format!("the server refuses it for a session: {e}"));
    }
    let fmt: String = t
        .query_first("SELECT @@session.binlog_format")
        .await
        .unwrap_or(None)
        .unwrap_or_default();
    if !fmt.eq_ignore_ascii_case("STATEMENT") {
        skip!(format!("the session still reads binlog_format={fmt}"));
    }

    // Three statements from that one session: two on the table the rule reads (they owe one line
    // between them, the interval is far longer than this test) and one on another watched table
    // (its own line: the rate limit is per table). A marker in a value proves nothing of the
    // statement ever reaches a log or a target.
    mock.clear();
    for q in [
        "UPDATE orders SET status = 'twstmark' WHERE id = 10",
        "UPDATE orders SET total = 13.50 WHERE id = 10",
        "INSERT INTO customers VALUES (2, 'Bobmark')",
    ] {
        t.query_drop(q)
            .await
            .unwrap_or_else(|e| panic!("{q}: {e} (binlog_format=STATEMENT)"));
    }
    t.disconnect().await.ok();

    // The barrier, because nothing above has proved the reader ever saw those three events. The
    // counter they owe is the engine's, and `quiet` cannot wait for it: statement-format DML puts no
    // key in any buffer (the rows are not in the stream), so the rules the status table reports as
    // calm are calm *before* the reader has reached the events as much as after — the assert below
    // would be racing the dump thread, which is how this test failed once on MariaDB 13.1.2 ("one
    // count per statement-format DML event: left 2, right 3", mariadb131, 2026-12-02). What does
    // prove the reader passed them is the stream's own order: the three statements were committed
    // one after another before this one started, so their QUERY events sit ahead of this row event in
    // the binlog, and the engine reads the binlog in order — a delivered doc for this row is proof
    // that everything before its event, the three included, was read. It has to be a change the rule
    // acts on, so the barrier restates the baseline's own values (`new` at 12.50), which leaves the
    // target holding exactly what the assert below says it holds.
    db.exec("UPDATE orders SET status = 'new', total = 12.50 WHERE id = 10")
        .await;
    wait_for(
        Duration::from_secs(20),
        "the row-format barrier on orders 10 to reach the target (proof the reader passed the three \
         statement-format events)",
        || async {
            last_docs(&mock.requests())
                .get("10")
                .cloned()
                .flatten()
                .filter(|d| d["status"] == "new")
        },
    )
    .await;
    inst.quiet().await;

    // Every one of the three events is counted, whatever the rate-limited lines do, on `/metrics`
    // and on `/status` alike.
    assert_eq!(
        statement_events_ignored(&metrics) - before,
        3,
        "one count per statement-format DML event"
    );
    assert_eq!(
        inst.health.status()["statement_events_ignored"],
        3,
        "the same count on /status"
    );
    // And the rows are gone: the rule never saw them, so the target still holds `new` at 12.50.
    sleep_ms(500).await;
    assert!(
        !mock
            .requests()
            .iter()
            .any(|r| r.body.contains("twstmark") || r.body.contains("Bobmark")),
        "a statement-format row reached the target: {:?}",
        mock.requests().iter().map(|r| &r.body).collect::<Vec<_>>()
    );

    // Both tables reported, each with the kind it was, and nothing of the statement in any line.
    // The wait is on those two lines having arrived — a loaded box is slow, not absent. What the
    // capture holds beyond them belongs to the engines of the tests running beside this one, which
    // is why the assertion below is on the shape of the lines and not on their number. The size of
    // the capture goes into the wording of the wait: a suite that times out here has to say
    // whether it saw no lines at all or lines it could not match.
    let captured = warnings().len();
    let warned = wait_for(
        Duration::from_secs(10),
        &format!("one WARN line per table ({captured} lines were captured at the start)"),
        || async {
            let w: Vec<String> = warnings()
                .into_iter()
                .filter(|l| l.contains(&db.schema) && l.contains("statement format"))
                .collect();
            (w.iter().any(|l| l.contains("table=orders"))
                && w.iter().any(|l| l.contains("table=customers")))
            .then_some(w)
        },
    )
    .await;
    // What the interval owes — one line per table per 60 s — is the unit tests' job
    // (`the_statement_dml_lines_are_rate_limited_per_table` and its neighbours), because a live
    // suite cannot pin it down: the tests run several engines over one process and one server, and
    // the WARN is for every table the stream carries and not only the watched ones, so every engine
    // alive at that moment reports the same statement from its own rate limit — and one that
    // started between my two statements on `orders` owes the second of them, at its own position.
    // What is provable across engines is the shape of the lines: the two tables, each named with
    // the kind it was, and nothing of the statement in any of them.
    // The lifetime is named because it has to be: with two reference parameters no elision rule
    // can decide which one a borrowed return came from, and rustc refuses rather than guessing
    // (E0106, which CI found in twelve seconds where my box found nothing at all). `line` is the
    // one it comes from — the fields are cut out of the captured line, while `name` only picks
    // which field and is gone by the time the slice is returned.
    fn field<'a>(line: &'a str, name: &str) -> &'a str {
        line.split(&format!("{name}="))
            .nth(1)
            .and_then(|s| s.split_whitespace().next())
            .unwrap_or("")
    }
    let kinds: std::collections::BTreeSet<(&str, &str)> = warned
        .iter()
        .map(|l| (field(l, "kind"), field(l, "table")))
        .collect();
    assert_eq!(
        kinds,
        std::collections::BTreeSet::from([("UPDATE", "orders"), ("INSERT", "customers")]),
        "one line per table, each naming its kind and its table, and nothing else:\n{}",
        warned.join("\n")
    );
    for line in &warned {
        assert!(line.contains("WARN"), "not a WARN: {line}");
        assert!(
            line.contains(&format!("schema={}", db.schema)),
            "the schema missing: {line}"
        );
        let at = field(line, "at");
        assert!(at.contains(':'), "the binlog position missing: {line}");
        let count = field(line, "count");
        assert!(
            count.parse::<u64>().is_ok_and(|c| c >= 1),
            "the folded count missing or not a count: {line}"
        );
        assert!(
            !line.contains("twstmark") && !line.contains("Bobmark"),
            "a row value reached the log: {line}"
        );
        let upper = line.to_ascii_uppercase();
        assert!(
            !upper.contains("UPDATE ORDERS") && !upper.contains("INSERT INTO CUSTOMERS"),
            "the statement text reached the log: {line}"
        );
    }
    inst.stop().await;
}

// ---- control-plane resilience (coverage PR-1) -------------------------------------------------
//
// The failure paths of the control plane: `flush_job`'s fence and `keys_sql` failure arms, the
// control-connection heal (`Engine::heal_control`, `lock::reacquire`, the reconnect arm of the
// standby loop in `lock::acquire`), and the config-reload paths (`reload_config`'s error joins,
// the frozen rule, and the 1 s reload retry timer). Each test breaks something on purpose and asserts the failure happened FOR the
// stated reason (the error text, the captured WARN, what the mock did and did not receive) and
// that the recovery is real (the position moves, the keys arrive), never merely "no error".

/// The instance lock of a test engine: every test's `config()` runs the default instance.
fn instance_lock(db: &Db) -> String {
    format!("lazywf:{}:default", db.schema)
}

/// The connection id that holds `lock` (`None`: nobody does).
async fn lock_holder(db: &Db, lock: &str) -> Option<u64> {
    let mut c = db.conn().await;
    let r: Option<Option<u64>> = c
        .exec_first("SELECT IS_USED_LOCK(?)", (lock,))
        .await
        .unwrap();
    quit(c).await;
    r.flatten()
}

/// Whether the server still has a connection with this processlist id.
async fn conn_alive(db: &Db, id: u64) -> bool {
    let mut c = db.conn().await;
    let r: Option<i64> = c
        .exec_first(
            "SELECT COUNT(*) FROM information_schema.processlist WHERE ID = ?",
            (id,),
        )
        .await
        .unwrap();
    quit(c).await;
    r.unwrap_or(0) > 0
}

/// The id holding `lock`, when that connection is still in the processlist: a session the server
/// has killed but not finished tearing down must not pass for a live holder.
async fn lock_holder_live(db: &Db, lock: &str) -> Option<u64> {
    let mut c = db.conn().await;
    let r: Option<Option<u64>> = c
        .exec_first(
            "SELECT h FROM (SELECT IS_USED_LOCK(?) AS h) t \
             WHERE t.h IN (SELECT ID FROM information_schema.processlist)",
            (lock,),
        )
        .await
        .unwrap();
    quit(c).await;
    r.flatten()
}

/// Kills one connection of this test's own engine by its processlist id.
async fn kill_conn(db: &Db, id: u64) {
    let mut c = db.conn().await;
    c.query_drop(format!("KILL {id}"))
        .await
        .unwrap_or_else(|e| panic!("KILL {id}: {e}"));
    quit(c).await;
}

/// The processlist rows (id, command) of the connections of one account.
async fn user_conns(db: &Db, user: &str) -> Vec<(u64, String)> {
    let mut c = db.conn().await;
    let r: Vec<(u64, Option<String>)> = c
        .query(format!(
            "SELECT ID, COMMAND FROM information_schema.processlist WHERE USER = '{user}'"
        ))
        .await
        .unwrap();
    quit(c).await;
    r.into_iter()
        .map(|(id, cmd)| (id, cmd.unwrap_or_default()))
        .collect()
}

/// Creates an account with the documented least privileges and returns a DSN to it.
async fn engine_user(db: &Db, user: &str, pw: &str, root: &str) -> String {
    let mariadb = {
        let mut c = db.conn().await;
        let v: String = c.query_first("SELECT VERSION()").await.unwrap().unwrap();
        quit(c).await;
        v.contains("MariaDB")
    };
    db.exec(&format!("DROP USER IF EXISTS '{user}'@'%'")).await;
    db.exec(&format!("CREATE USER '{user}'@'%' IDENTIFIED BY '{pw}'"))
        .await;
    db.exec(&format!(
        "GRANT REPLICATION SLAVE, REPLICATION CLIENT{} ON *.* TO '{user}'@'%'",
        if mariadb { ", BINLOG MONITOR" } else { "" }
    ))
    .await;
    db.exec(&format!(
        "GRANT SELECT, INSERT, UPDATE, DELETE, CREATE ON `{}`.* TO '{user}'@'%'",
        db.schema
    ))
    .await;
    let (scheme, rest) = root.split_once("://").unwrap();
    let host = rest.rsplit_once('@').map_or(rest, |(_, h)| h);
    format!(
        "{scheme}://{user}:{pw}@{host}/{}?prefer_socket=false",
        db.schema
    )
}

/// The captured WARN-and-above lines that contain every needle AND the schema of the `Db` the test
/// created. Where the line names its schema this is the filter the harness contract asks for
/// (`tests/common/mod.rs:276-279`), and it cannot drift from the schema the test really made: a
/// hand-typed schema in a needle that expects NO lines is the bad failure mode — it passes forever.
///
/// It is therefore only used where the line provably carries the schema. Of the lines this section
/// reads, the server's 1146 does (both servers): `Table 'lwf_ksql.items' doesn't exist` inside the
/// `keys_sql` WARN, and the same wording inside the `reset step N failed` WARN of a step whose
/// snapshot query names a table of the test's schema. These do NOT, so their tests attribute by `rule=` (or by the
/// account they created) instead: the 1045 behind `fence connection` names a user, the 1142 of the
/// reload WARN names `for table 'lazy_wire_fire_rule'`, and a rule that cannot compile names only
/// its trigger.
fn warn_lines_in(db: &Db, needles: &[&str]) -> Vec<String> {
    warn_lines(&[needles, &[&db.schema]].concat())
}

/// How a killed connection answers a statement on these servers. A test that proves an arm noticed
/// a dead connection ANDs one of these wordings into the WARN it waits for: "a WARN of this shape
/// appeared" is then "this statement died on a dead connection", not "the engine logged something".
const DEAD_CONNECTION: &[&str] = &[
    "connection closed",
    "Connection refused",
    "Broken pipe",
    "Connection reset by peer",
    "Lost connection",
    "gone away",
];

/// Every WARN claim above reads the capture, so a capture that quietly holds the wrong levels makes
/// a test red for a reason that is not the engine's. It once held `WARN` and dropped `ERROR` — the
/// guard read `tracing`'s ordering backwards, and `Level::ERROR < Level::WARN` there — and an
/// `ERROR` a test waited for stayed invisible while the same line printed on the test's own output.
/// Two log lines are a cheap thing to spend against that.
#[tokio::test]
async fn the_capture_keeps_both_of_the_levels_a_test_reads() {
    logs();
    let mine = "lwf_capture_levels";
    tracing::error!("{mine}: an error is kept");
    tracing::warn!("{mine}: a warning is kept");
    tracing::info!("{mine}: an info line is not");
    let kept = warn_lines(&[mine]);
    assert!(
        kept.iter()
            .any(|l| l.starts_with("ERROR") && l.contains("an error is kept")),
        "an ERROR never reached the capture: {kept:?}"
    );
    assert!(
        kept.iter()
            .any(|l| l.starts_with("WARN") && l.contains("a warning is kept")),
        "a WARN never reached the capture: {kept:?}"
    );
    assert!(
        !kept.iter().any(|l| l.contains("an info line is not")),
        "the capture holds a line below WARN: {kept:?}"
    );
}

/// Records the path of every request the mock ANSWERS, in order, and answers 2xx. The record is
/// the answer, not the arrival: a request the mock held and then reset is in `requests()` but
/// was never answered, so it is not here — which is the difference between "the engine sent the
/// step" and "the step was delivered", and what lets a test tell one run of a reset from another.
fn answer_log(mock: &Mock) -> Arc<Mutex<Vec<String>>> {
    let log: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let l = log.clone();
    mock.respond(move |r| {
        l.lock().unwrap().push(r.path.clone());
        (200, "{}".into())
    });
    log
}

/// How many times `path` was answered by this mock (see [`answer_log`]).
fn answered(log: &Arc<Mutex<Vec<String>>>, path: &str) -> usize {
    log.lock()
        .unwrap()
        .iter()
        .filter(|p| p.as_str() == path)
        .count()
}

/// What the mock saw, for an assertion message: every request that arrived (a held one included,
/// which is how a test tells "sent" from "delivered") and every path that was answered.
fn traffic(mock: &Mock, log: &Arc<Mutex<Vec<String>>>) -> String {
    let reqs: Vec<String> = mock
        .requests()
        .iter()
        .map(|r| format!("{} {}", r.method, r.path))
        .collect();
    format!(
        "arrived {reqs:?} answered {:?}",
        log.lock().unwrap().clone()
    )
}

/// The rule's status row, once its `reset_state` carries `needle`. The row is the last state the
/// persist tick happened to write (the engine's live `/status` is a beat ahead — see
/// [`reset_walk_over`]), so a test that reads a step of a running walk out of it is reading a
/// witness that has not caught up yet: a fixed sleep in front of it is a race the runner decides.
/// Safe here because every test that calls this leaves the walk parked on a step the mock holds
/// frozen, so the state it waits for is the state the walk stays in.
async fn wait_rule_reset_text(
    db: &Db,
    rule: &str,
    needle: &str,
) -> (String, u64, String, Option<String>) {
    let want = needle.to_string();
    wait_for(
        Duration::from_secs(30),
        &format!("rule {rule}'s row to report the reset step `{want}`"),
        || async {
            db.status(rule)
                .await
                .filter(|(_, _, rs, _)| rs.contains(&want))
        },
    )
    .await
}

/// The engine started directly (as `Instance::with` does), with the parts a test drives by
/// hand: the shutdown sender, the health, and the engine's own answer once the task is done.
struct Direct {
    stop: watch::Sender<bool>,
    health: Arc<lazy_wire_fire::health::Health>,
    done: Arc<Mutex<Option<anyhow::Result<()>>>>,
    /// How many boots of this engine the harness has restarted because the box took them
    /// (`common::boot_again`). `ready` re-arms its start deadline from it, the way
    /// `fault::Lazy::ready` does on a respawn: the budget a seed was given covers one boot.
    restarts: Arc<std::sync::atomic::AtomicUsize>,
    task: tokio::task::JoinHandle<()>,
}

fn start_direct(cfg: lazy_wire_fire::config::Config) -> Direct {
    common::logs();
    let (tx, rx) = watch::channel(false);
    let health = Arc::new(lazy_wire_fire::health::Health::default());
    let h = health.clone();
    let done: Arc<Mutex<Option<anyhow::Result<()>>>> = Arc::new(Mutex::new(None));
    let d = done.clone();
    let restarts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = restarts.clone();
    let task = tokio::spawn(async move {
        // FLAKE-24, and the reason the loop is here rather than in `ready`: this is the third way a
        // test starts the engine, and a boot the box took would otherwise be reported by `ready` as
        // the engine dying, with the box's IO as the seed's verdict. `boot_again` is the one decision
        // all three paths make, and its "before ready" guard is what keeps this from swallowing a
        // death the seed is watching for — an engine that got ready and died afterwards writes `done`
        // as it always did.
        let mut asked = 0usize;
        loop {
            let r = lazy_wire_fire::engine::run(cfg.clone(), h.clone(), None, rx.clone()).await;
            if common::boot_again(asked, !h.is_ready(), &cfg, &format!("{r:?}")).await {
                asked += 1;
                counted.store(asked, std::sync::atomic::Ordering::Relaxed);
                continue;
            }
            *d.lock().unwrap() = Some(r);
            break;
        }
    });
    Direct {
        stop: tx,
        health,
        done,
        restarts,
        task,
    }
}

impl Direct {
    async fn ready(&self) {
        let mut until = std::time::Instant::now() + Duration::from_secs(30);
        let mut seen = 0;
        while !self.health.is_ready() {
            if self.died() {
                panic!(
                    "the engine died before it got ready: {:?}",
                    self.done.lock().unwrap()
                );
            }
            // A restart is a new boot, so it gets the start budget again — as `fault::Lazy::ready`
            // re-arms its deadline on a respawn. Without this the seed is charged for the stall the
            // harness already answered.
            let now = self.restarts.load(std::sync::atomic::Ordering::Relaxed);
            if now != seen {
                seen = now;
                until = std::time::Instant::now() + Duration::from_secs(30);
            }
            assert!(
                std::time::Instant::now() < until,
                "the engine did not get ready in 30 s ({} restart(s) of a boot the box took so far)",
                seen
            );
            sleep_ms(20).await;
        }
    }

    fn died(&self) -> bool {
        self.done.lock().unwrap().is_some()
    }

    /// The engine's own answer once it has finished (it must have finished cleanly).
    async fn stop_clean(self) {
        let _ = self.stop.send(true);
        let grace = Duration::from_secs(20);
        match tokio::time::timeout(grace, self.task).await {
            Ok(Ok(())) => {}
            other => panic!("engine did not stop cleanly: {other:?} after {grace:?}"),
        }
        let engine = self.done.lock().unwrap().take();
        match engine {
            Some(Ok(())) => {}
            other => panic!("engine did not stop cleanly: it answered {other:?}"),
        }
    }
}

/// The fence of a flush cannot connect: the flush fails at `action::fence` (the fail closure of
/// `flush_job`), every key of the flush is kept (`keep_queries`), the position does NOT advance,
/// and after the account works again the same keys flush and the position moves. The fence runs
/// on lazywf's own pool (`Env::pool`), so rotating the engine account's password and killing its
/// pool connections (only this engine's own connections) is what reaches that arm: a fence
/// whose connection cannot be made is the error the flush reports, while the control connection
/// (which the pool refusal does not touch) keeps the engine alive and writing status.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn flush_fails_when_the_fence_connection_cannot_connect() {
    let root = need_db!();
    let db = Db::fresh(&root, "fenceconn").await;
    shop(&db).await;
    let mock = Mock::start().await;
    mock.respond(|_| (200, r#"{"errors":false,"items":[]}"#.into()));
    db.target("hook", "http", &mock.url(), None, "{}").await;
    db.exec("INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES ('frul', 'hook', 'POST /fk HTTP/1.1\n\n{{join keys \",\"}}', 100)")
        .await;
    db.trigger("frul", "orders", Some("{{new.id}}"), None).await;
    let user = "lwf_fnc";
    let dsn = engine_user(&db, user, "fnc-pw-one", &root).await;
    let edb = Db {
        schema: db.schema.clone(),
        dsn: dsn.clone(),
    };
    let inst = Instance::ready(config(&edb, &[])).await;

    // Control: the account works, the first key flushes and the position moves.
    db.exec("INSERT INTO customers VALUES (1, 'Ann')").await;
    db.exec("INSERT INTO orders VALUES (1, 1, 'new', 1)").await;
    wait_for(Duration::from_secs(15), "the baseline key", || async {
        (fired(&mock.requests(), "/fk").contains(&"1".to_string())).then_some(())
    })
    .await;
    inst.quiet().await;
    let holder = lock_holder(&db, &instance_lock(&db))
        .await
        .expect("the engine holds its instance lock");

    // Break: the password rotates and the pool connections of THIS engine are swept away (never
    // the control connection the lock names, never the binlog reader): any pool connection made
    // after this is refused, so `fence` fails before the first key of the flush reaches the
    // target. The sweep repeats for a moment because the pool keeps no minimum and an idle
    // connection of the old password is the one thing that would let a flush through.
    db.exec(&format!(
        "ALTER USER '{user}'@'%' IDENTIFIED BY 'fnc-pw-two'"
    ))
    .await;
    let w0 = warn_lines(&["frul", "fence connection"]).len();
    for _ in 0..10 {
        let ids: Vec<u64> = user_conns(&db, user)
            .await
            .into_iter()
            .filter(|(id, cmd)| *id != holder && !cmd.starts_with("Binlog Dump"))
            .map(|(id, _)| id)
            .collect();
        for id in ids {
            kill_conn(&db, id).await;
        }
        sleep_ms(200).await;
    }

    db.exec("INSERT INTO orders VALUES (2, 1, 'new', 2)").await;
    let after = binlog_end(&db).await;
    db.tick().await;
    // The flush fails FOR the fence: the fail closure's error names the fence connection, and
    // it keeps failing (the keys retry, they are not dropped), and the engine survives it.
    wait_for(
        Duration::from_secs(20),
        "the fence failures repeat",
        || async { (warn_lines(&["frul", "fence connection"]).len() >= w0 + 3).then_some(()) },
    )
    .await;
    sleep_ms(500).await;
    let keys = fired(&mock.requests(), "/fk");
    assert!(
        !keys.contains(&"2".to_string()),
        "the key was delivered: {keys:?}"
    );
    let (af, ap, _, err) = db.status("frul").await.unwrap();
    assert!((af, ap) < after, "the position passed the flush's insert");
    let shown = err.unwrap_or_default();
    assert!(
        shown.contains("fence connection"),
        "the last error does not name the fence: {shown:?}"
    );
    assert!(inst.health.is_ready(), "the engine died on the fence");

    // Restore: the same keys flush (the queries were kept, the keys were never lost) and the
    // position moves past the insert the failure held it below.
    db.exec(&format!(
        "ALTER USER '{user}'@'%' IDENTIFIED BY 'fnc-pw-one'"
    ))
    .await;
    wait_for(
        Duration::from_secs(20),
        "the held key after the restore",
        || async {
            let (af, ap, _, _) = db.status("frul").await?;
            (fired(&mock.requests(), "/fk").contains(&"2".to_string()) && (af, ap) >= after)
                .then_some(())
        },
    )
    .await;
    inst.stop().await;
    db.exec(&format!("DROP USER IF EXISTS '{user}'@'%'")).await;
}

/// A `keys_sql` that starts erroring mid-run fails the whole flush (`action::resolve_keys`'
/// error arm in `flush_job`): the flush's keys reach neither the target nor the position; when
/// the SQL works again the keys resolve and flush — including the key only `keys_sql` can find,
/// which proves the query payloads were kept (`keep_queries`). A `keys_sql` that resolves to
/// NOTHING is the other arm: a no-op flush that still confirms (the position passes it, the
/// next key still fires — not a silent skip that would strand the generation).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn keys_sql_failure_holds_and_empty_resolution_confirms() {
    let root = need_db!();
    let db = Db::fresh(&root, "ksql").await;
    shop(&db).await;
    db.exec("CREATE TABLE items (oid INT, cid INT, PRIMARY KEY (oid, cid))")
        .await;
    db.exec("CREATE TABLE mapping (cid INT, k VARCHAR(20), PRIMARY KEY (cid))")
        .await;
    db.exec("INSERT INTO items VALUES (1, 100), (2, 200)").await;
    let mock = Mock::start().await;
    mock.respond(|_| (200, "{}".into()));
    db.target("hook", "http", &mock.url(), None, "{}").await;
    db.exec("INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES ('krul', 'hook', 'POST /kk HTTP/1.1\n\n{{join keys \",\"}}', 100)")
        .await;
    db.trigger("krul", "orders", Some("{{new.id}}"), None).await;
    db.trigger(
        "krul",
        "orders",
        None,
        Some("SELECT cid AS _key FROM items WHERE oid = :new.id"),
    )
    .await;
    db.exec("INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES ('erul', 'hook', 'POST /ee HTTP/1.1\n\n{{join keys \",\"}}', 100)")
        .await;
    db.trigger(
        "erul",
        "customers",
        None,
        Some("SELECT k AS _key FROM mapping WHERE cid = :new.id"),
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;

    // Control: the marked key AND the key only `keys_sql` finds reach the target.
    db.exec("INSERT INTO customers VALUES (1, 'Ann')").await;
    db.exec("INSERT INTO orders VALUES (1, 1, 'new', 1)").await;
    wait_for(Duration::from_secs(15), "the resolved key", || async {
        let k = fired(&mock.requests(), "/kk");
        (k.contains(&"1".to_string()) && k.contains(&"100".to_string())).then_some(())
    })
    .await;
    inst.quiet().await;
    mock.clear();

    // Break: `keys_sql` errors (its table is gone) while flushes of this rule are pending. The
    // server's 1146 names the table with this schema in front of it (`Table 'lwf_ksql.items'
    // doesn't exist`), so the schema is a needle the line really carries.
    db.exec("RENAME TABLE items TO items_gone").await;
    let w0 = warn_lines_in(&db, &["krul", "keys_sql"]).len();
    db.exec("INSERT INTO orders VALUES (2, 1, 'new', 2)").await;
    let after = binlog_end(&db).await;
    db.tick().await;
    wait_for(
        Duration::from_secs(20),
        "the keys_sql failures repeat",
        || async { (warn_lines_in(&db, &["krul", "keys_sql"]).len() >= w0 + 2).then_some(()) },
    )
    .await;
    let keys = fired(&mock.requests(), "/kk");
    assert!(
        !keys.contains(&"2".to_string()) && !keys.contains(&"200".to_string()),
        "a key of the failed flush was delivered: {keys:?}"
    );
    let (af, ap, _, err) = db.status("krul").await.unwrap();
    assert!((af, ap) < after, "the position passed the failing flush");
    let shown = err.unwrap_or_default();
    assert!(
        shown.contains("keys_sql"),
        "the last error does not name keys_sql: {shown:?}"
    );

    // Restore: the flush succeeds — and the key that only `keys_sql` can name (200) arrives,
    // which is only possible when the failed flush kept its query payloads.
    db.exec("RENAME TABLE items_gone TO items").await;
    wait_for(
        Duration::from_secs(20),
        "both keys after the restore",
        || async {
            let (af, ap, _, _) = db.status("krul").await?;
            let k = fired(&mock.requests(), "/kk");
            (k.contains(&"2".to_string()) && k.contains(&"200".to_string()) && (af, ap) >= after)
                .then_some(())
        },
    )
    .await;

    // Empty resolution: the `keys_sql` finds nothing. The flush is a no-op (the target sees
    // nothing) yet it CONFIRMS: the position passes it and the next key still fires — an
    // unconfirmed generation would strand both (and log "flush skipped").
    mock.clear();
    inst.quiet().await;
    db.exec("INSERT INTO customers VALUES (7, 'Gil')").await;
    let after_e = binlog_end(&db).await;
    db.tick().await;
    wait_for(
        Duration::from_secs(20),
        "the empty flush confirmed",
        || async {
            let (af, ap, _, _) = db.status("erul").await?;
            ((af, ap) >= after_e).then_some(())
        },
    )
    .await;
    sleep_ms(400).await;
    assert!(
        fired(&mock.requests(), "/ee").is_empty(),
        "the empty flush delivered something: {:?}",
        mock.requests()
    );
    assert!(
        !warn_lines(&["erul", "flush skipped"])
            .into_iter()
            .any(|l| l.contains("generation is already in flight")),
        "a later flush found the generation still in flight (a silent skip)"
    );
    // The same rule delivers once its `keys_sql` resolves: the buffer and its generation are alive.
    db.exec("INSERT INTO mapping VALUES (7, 'k7')").await;
    db.exec("UPDATE customers SET name = 'Gil B' WHERE id = 7")
        .await;
    wait_for(
        Duration::from_secs(15),
        "the resolved key of erul",
        || async { (fired(&mock.requests(), "/ee").contains(&"k7".to_string())).then_some(()) },
    )
    .await;
    inst.stop().await;
}

/// The engine's own control connection is killed — the connection holding the instance lock, and
/// only this engine's own connection. The persist fails (the WARN says which arm noticed and names
/// the killed connection), the lock goes with the killed session (asserted in the database:
/// `IS_USED_LOCK` is NULL while the engine is not looking), `heal_control` reconnects and
/// `lock::reacquire` takes the lock again (asserted in the database: the holder's id changes from
/// the killed one), the engine stays alive, and a key written after the kill reaches the target:
/// the reconnected connection is usable, not merely open.
///
/// The status write is the only thing that touches `control` here, and it is slowed to 5 s: the
/// kill then lands while the connection is idle, so the server has finished releasing the killed
/// session's lock before the engine notices, and the assertions below have a window to look at the
/// lock in between. A kill that lands mid-statement leaves the engine racing a session that is
/// still dying, which is a different and not deterministic story.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn killed_control_connection_is_healed_and_flushing_continues() {
    let root = need_db!();
    let db = Db::fresh(&root, "healctl").await;
    shop(&db).await;
    let mock = Mock::start().await;
    mock.respond(|_| (200, "{}".into()));
    db.target("hook", "http", &mock.url(), None, "{}").await;
    db.exec("INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES ('hrul', 'hook', 'POST /hk HTTP/1.1\n\n{{join keys \",\"}}', 100)")
        .await;
    db.trigger("hrul", "orders", Some("{{new.id}}"), None).await;
    let lock = instance_lock(&db);
    // The config poll never fires here, so the WARN that proves which arm noticed is the status
    // write's, and the 5 s cadence is the window the kill lands in.
    let inst = Instance::ready(config(
        &db,
        &[
            ("LAZYWF_CONFIG_POLL_MS", "120000"),
            ("LAZYWF_STATUS_MS", "5000"),
        ],
    ))
    .await;
    db.exec("INSERT INTO customers VALUES (1, 'Ann')").await;
    db.exec("INSERT INTO orders VALUES (1, 1, 'new', 1)").await;
    wait_for(Duration::from_secs(15), "the baseline key", || async {
        (fired(&mock.requests(), "/hk").contains(&"1".to_string())).then_some(())
    })
    .await;
    inst.quiet().await;
    let before = lock_holder(&db, &lock)
        .await
        .expect("the engine holds its lock");
    // The WARN ring is shared with every other test in this binary and this line carries no rule,
    // schema or account of its own, so the assertion is a delta over the baseline of each wording
    // taken here, and the rest of the attribution is done in the database below (the session that
    // is gone, the lock's new holder, the key that gets delivered).
    // Where the server is in its binlog now: the row the engine persists must still be BEHIND this
    // when the failure WARN appears (see the assertion after it).
    let boundary = binlog_end(&db).await;
    let base = warn_baselines(&["writing lazy_wire_fire_status"], DEAD_CONNECTION);

    kill_conn(&db, before).await;
    // The killed session really is gone from the server, so the lock cannot have stayed with it.
    wait_for(
        Duration::from_secs(10),
        "the killed session gone",
        || async { (!conn_alive(&db, before).await).then_some(()) },
    )
    .await;
    // The engine notices on a write it has to make anyway, and the line says which arm it noticed
    // on and what the killed connection answered.
    let noticed = wait_for(
        Duration::from_secs(40),
        "the persist noticed the kill, naming the dead connection",
        || async { warn_grew(&["writing lazy_wire_fire_status"], DEAD_CONNECTION, &base) },
    )
    .await;
    // And the write of that run really did not land: the row the engine reports is still the one
    // from before the kill, because `persist` asks for the lock before it writes anything, so the
    // dead connection loses the whole write and not one statement of it. A WARN borrowed from
    // another test could not keep this row where it is.
    let (row_file, row_pos) = db
        .status("hrul")
        .await
        .map(|(f, p, _, _)| (f, p))
        .unwrap_or_default();
    assert!(
        (row_file.as_str(), row_pos) < (boundary.0.as_str(), boundary.1),
        "the status row already shows {row_file}:{row_pos}, at or past the position the kill \
         happened at ({boundary:?}): the write of that run did not fail, so this WARN is not its \
         failure: {noticed}"
    );
    // A live connection other than the killed one holds the lock now: `GET_LOCK` could only grant
    // it because the killed session took its lock to the grave, and `lock::reacquire` is what asked
    // for it — in the database, not just in a log line.
    wait_for(
        Duration::from_secs(40),
        "the lock on a new live connection",
        || async {
            lock_holder_live(&db, &lock)
                .await
                .and_then(|id| (id != before).then_some(()))
        },
    )
    .await;
    // And the engine is still alive on that new connection: what the arm is accused of is giving
    // up, and `lost the instance lock` (src/lock.rs:77) is a `bail!` returned to `run()`, never a
    // WARN, so "no such WARN" would prove nothing. The proof is that it keeps beating here and
    // shuts down clean at the end.
    assert!(
        inst.health.is_ready(),
        "the engine gave up instead of healing its control connection (it stopped beating after: \
         {noticed})"
    );

    // The proof the reconnect was real: a key written after the kill reaches the target, and
    // the position moves past it.
    db.exec("INSERT INTO orders VALUES (2, 1, 'new', 2)").await;
    let after = binlog_end(&db).await;
    db.tick().await;
    wait_for(Duration::from_secs(30), "a key after the kill", || async {
        let (af, ap, _, _) = db.status("hrul").await?;
        (fired(&mock.requests(), "/hk").contains(&"2".to_string()) && (af, ap) >= after)
            .then_some(())
    })
    .await;
    // The engine finished cleanly: the kill healed instead of killing it.
    inst.stop().await;
}

/// The instance lock was taken while the control connection was down: `heal_control`'s
/// `lock::reacquire` refuses and the engine dies with exactly that error (the fatal is proven
/// by the message, the reload-failure WARN proves what made it notice, and the timing is
/// deterministic: both timers stand at 120 s, so only the dirty config row moves the engine).
/// The control: the very same kill and grab, but the lock is released before the engine
/// notices — the heal succeeds, the config lands, delivery goes on, and the engine lives.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn instance_lock_taken_during_control_loss_is_fatal() {
    let root = need_db!();
    let db = Db::fresh(&root, "lockfatal").await;
    shop(&db).await;
    let mock = Mock::start().await;
    let ans = answer_log(&mock);
    db.target("hook", "http", &mock.url(), None, "{}").await;
    db.exec("INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES ('lrul', 'hook', 'POST /lk HTTP/1.1\n\n{{join keys \",\"}}', 100)")
        .await;
    db.trigger("lrul", "orders", Some("{{new.id}}"), None).await;
    let lock = instance_lock(&db);
    let slow = [
        ("LAZYWF_STATUS_MS", "120000"),
        ("LAZYWF_CONFIG_POLL_MS", "120000"),
    ];
    let eng = start_direct(config(&db, &slow));
    eng.ready().await;
    db.exec("INSERT INTO customers VALUES (1, 'Ann')").await;
    db.exec("INSERT INTO orders VALUES (1, 1, 'new', 1)").await;
    wait_for(Duration::from_secs(15), "the baseline key", || async {
        (fired(&mock.requests(), "/lk").contains(&"1".to_string())).then_some(())
    })
    .await;
    let before = lock_holder(&db, &lock)
        .await
        .expect("the engine holds its lock");
    // Which arm noticed the dead control connection is a corroborating signal only: this WARN
    // carries no schema or rule of its own, so it gets the reason of the failure and a baseline per
    // wording, while the claim that carries weight — the engine died ON THIS LOCK — is the error it
    // returned, which names this schema's lock by name.
    let base = warn_baselines(
        &["reloading the configuration", "retrying"],
        DEAD_CONNECTION,
    );

    kill_conn(&db, before).await;
    wait_for(
        Duration::from_secs(10),
        "the lock released with the connection",
        || async { (lock_holder(&db, &lock).await.is_none()).then_some(()) },
    )
    .await;
    // Take the engine's own instance lock on a session of ours (kept open across the race).
    let mut admin = db.conn().await;
    let got: Option<Option<i64>> = admin
        .exec_first("SELECT GET_LOCK(?, 5)", (&lock,))
        .await
        .unwrap();
    assert_eq!(
        got.flatten(),
        Some(1),
        "the second connection could not take the instance lock: the premise is broken"
    );

    // The only control use left is the reload the dirty config row forces: it fails (the
    // control connection is dead), `heal_control` reconnects, `reacquire` refuses — fatal.
    db.exec("UPDATE lazy_wire_fire_rule SET debounce_ms = 60 WHERE name = 'lrul'")
        .await;
    wait_for(
        Duration::from_secs(20),
        "the engine to die on the lock",
        || async { eng.died().then_some(()) },
    )
    .await;
    let err = eng
        .done
        .lock()
        .unwrap()
        .take()
        .expect("the engine answered");
    let shown = format!("{:#}", err.unwrap_err());
    let noticed = warn_grew(
        &["reloading the configuration", "retrying"],
        DEAD_CONNECTION,
        &base,
    )
    .unwrap_or_else(|| {
        panic!(
            "nothing shows the reload was the arm that noticed the dead control connection, and \
             died on it: {shown}"
        )
    });
    assert!(
        shown.contains("taken by another instance") && shown.contains(&lock),
        "the fatal does not name the lock taken by another instance (the arm that noticed was: \
         {noticed}): {shown}"
    );
    admin
        .exec_drop("DO RELEASE_LOCK(?)", (&lock,))
        .await
        .unwrap();
    quit(admin).await;
    drop(eng.stop);

    // The control: the same kill and the same grab in a second schema — only the lock goes back
    // BEFORE the engine looks for it. Then `reacquire` takes it again on the new connection, the
    // reload lands, delivery goes on, and the engine lives (which is what makes the fatal above
    // the fault of the held lock and not of the kill).
    mock.clear();
    let db2 = {
        // A second schema: the dead engine's status rows and lock name must not blur this one.
        let d = Db::fresh(&root, "lockctl2").await;
        shop(&d).await;
        d.target("hook", "http", &mock.url(), None, "{}").await;
        d.exec("INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES ('lrul2', 'hook', 'POST /lk HTTP/1.1\n\n{{join keys \",\"}}', 100)")
            .await;
        d.trigger("lrul2", "orders", Some("{{new.id}}"), None).await;
        d
    };
    let lock2 = instance_lock(&db2);
    let eng2 = start_direct(config(&db2, &slow));
    eng2.ready().await;
    db2.exec("INSERT INTO customers VALUES (1, 'Ann')").await;
    db2.exec("INSERT INTO orders VALUES (1, 1, 'new', 1)").await;
    wait_for(
        Duration::from_secs(15),
        "the baseline key of the control",
        || async { (fired(&mock.requests(), "/lk").contains(&"1".to_string())).then_some(()) },
    )
    .await;
    let before2 = lock_holder(&db2, &lock2)
        .await
        .expect("the engine holds its lock");
    let cbase = warn_baselines(
        &["reloading the configuration", "retrying"],
        DEAD_CONNECTION,
    );

    kill_conn(&db2, before2).await;
    wait_for(
        Duration::from_secs(10),
        "the lock released with the connection",
        || async { (lock_holder(&db2, &lock2).await.is_none()).then_some(()) },
    )
    .await;
    // The same grab — and the same release, before the engine has any reason to look: both
    // timers stand at 120 s, so the config row below is the only control use left.
    let mut admin = db2.conn().await;
    let got: Option<Option<i64>> = admin
        .exec_first("SELECT GET_LOCK(?, 5)", (&lock2,))
        .await
        .unwrap();
    assert_eq!(
        got.flatten(),
        Some(1),
        "the second connection could not take the instance lock: the premise is broken"
    );
    admin
        .exec_drop("DO RELEASE_LOCK(?)", (&lock2,))
        .await
        .unwrap();
    quit(admin).await;

    // The reload the dirty row forces: it fails on the dead control connection (the WARN names
    // the arm), `heal_control` reconnects and takes the lock again — and the engine goes on
    // reading its configuration: a rule that did not exist when the connection died delivers.
    db2.exec("UPDATE lazy_wire_fire_rule SET debounce_ms = 60 WHERE name = 'lrul2'")
        .await;
    let reloaded = wait_for(
        Duration::from_secs(20),
        "the reload after the heal",
        || async {
            warn_grew(
                &["reloading the configuration", "retrying"],
                DEAD_CONNECTION,
                &cbase,
            )
        },
    )
    .await;
    assert!(
        !eng2.died(),
        "the engine died although the lock was free again (it had noticed the dead connection \
         here: {reloaded})"
    );
    let holder2 = lock_holder_live(&db2, &lock2)
        .await
        .expect("the healed engine holds its instance lock again on a live connection");
    assert_ne!(
        holder2, before2,
        "the lock is still on the killed connection"
    );
    // A rule that did not exist when the control connection died, read through the healed one.
    // One transaction, so no reload can ever see the rule without its trigger (with both timers
    // at 120 s there would be no second look), and with `reset_steps`, whose step the engine runs
    // the moment it registers the rule: an answer on `/lk2warm` can only have come from THIS
    // engine having read THIS rule, which no status row (its timer stands at 120 s too) could
    // prove. The key goes in only after that: a new rule starts at the current binlog position,
    // so a key that passed before the rule was read is not its to deliver.
    let warm = json!([{"once": true, "template": "DELETE /lk2warm HTTP/1.1\n\n"}]).to_string();
    let mut add = db2.conn().await;
    add.query_drop("START TRANSACTION").await.unwrap();
    add.exec_drop(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, reset_steps, debounce_ms) \
         VALUES ('lrul2b', 'hook', 'POST /lk2 HTTP/1.1\n\n{{join keys \",\"}}', ?, 50)",
        (warm,),
    )
    .await
    .unwrap();
    add.query_drop("INSERT INTO lazy_wire_fire_trigger (rule, source_table, `key`) VALUES ('lrul2b', 'orders', '{{new.id}}')")
        .await
        .unwrap();
    add.query_drop("COMMIT").await.unwrap();
    quit(add).await;
    wait_for(
        Duration::from_secs(20),
        "the engine to read the rule added after the heal",
        || async { (answered(&ans, "/lk2warm") >= 1).then_some(()) },
    )
    .await;
    db2.exec("INSERT INTO orders VALUES (2, 1, 'new', 2)").await;
    wait_for(
        Duration::from_secs(20),
        "the rule added after the heal to deliver",
        || async { (fired(&mock.requests(), "/lk2").contains(&"2".to_string())).then_some(()) },
    )
    .await;
    // One warm step, one flush of the key: the rule was read once and delivered what it marks.
    sleep_ms(500).await;
    assert_eq!(
        answered(&ans, "/lk2warm"),
        1,
        "the new rule's reset did not run exactly once ({})",
        traffic(&mock, &ans)
    );
    assert_eq!(
        fired(&mock.requests(), "/lk2")
            .iter()
            .filter(|k| k.as_str() == "2")
            .count(),
        1,
        "the healed engine did not deliver the new rule's key exactly once: {:?}",
        mock.requests()
    );
    eng2.stop_clean().await;
}

/// The standby's only connection is the one that polls `GET_LOCK` (`lock::acquire` runs before
/// any pool exists), so killing it is the reconnect arm of the standby loop in `lock::acquire`.
/// The WARN names the arm; a NEW connection of the standby's own account proves the reconnect
/// happened in the server and not only in a log line; the healed standby does NOT take the lock
/// from the live copy; and it is that healed connection that takes over and delivers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn standby_reconnects_its_control_connection() {
    let root = need_db!();
    let db = Db::fresh(&root, "stbyctl").await;
    shop(&db).await;
    let mock = Mock::start().await;
    mock.respond(|_| (200, "{}".into()));
    db.target("hook", "http", &mock.url(), None, "{}").await;
    db.exec("INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES ('srul', 'hook', 'POST /sk HTTP/1.1\n\n{{join keys \",\"}}', 100)")
        .await;
    db.trigger("srul", "orders", Some("{{new.id}}"), None).await;
    // Two accounts: whose connection is whose is then a fact from the server, not a guess.
    let dsn_a = engine_user(&db, "lwf_stba", "stby-pw-a", &root).await;
    let dsn_b = engine_user(&db, "lwf_stbb", "stby-pw-b", &root).await;
    let with = |dsn: &str| Db {
        schema: db.schema.clone(),
        dsn: dsn.to_string(),
    };
    let inst = Instance::ready(config(&with(&dsn_a), &[])).await;
    let stby = Instance::start(config(&with(&dsn_b), &[]));
    sleep_ms(1500).await;
    assert!(
        !stby.health.is_ready(),
        "the standby became active beside the active copy"
    );

    // What the killed connection answers with. This WARN carries no rule, schema or account of its
    // own, so each wording gets a baseline here and the attribution of the reconnect is done in the
    // server below, on the standby's own account (`lwf_stbb` exists only in this test).
    let base = warn_baselines(&["standby: control connection lost"], DEAD_CONNECTION);
    let killed: u64 = wait_for(
        Duration::from_secs(30),
        "an idle connection of the standby to kill",
        || async {
            let idle = user_conns(&db, "lwf_stbb")
                .await
                .into_iter()
                .find(|(_, cmd)| cmd == "Sleep");
            match idle {
                Some((id, _)) => {
                    kill_conn(&db, id).await;
                    Some(id)
                }
                None => None,
            }
        },
    )
    .await;
    // The arm that noticed, by its own words, on a connection the server says is gone.
    let noticed = wait_for(
        Duration::from_secs(30),
        "the standby to notice its dead connection",
        || async {
            warn_grew(
                &["standby: control connection lost"],
                DEAD_CONNECTION,
                &base,
            )
        },
    )
    .await;
    // The reconnect happened in the server: the account has a connection that is not the killed
    // one (the standby has no pool, so this is its control connection).
    wait_for(
        Duration::from_secs(30),
        "the standby to reconnect",
        || async {
            let cs = user_conns(&db, "lwf_stbb").await;
            (!cs.is_empty() && !cs.iter().any(|(i, _)| *i == killed)).then_some(())
        },
    )
    .await;
    // Still only standing by: the new connection did not take the lock from the live copy.
    sleep_ms(1500).await;
    assert!(
        !stby.health.is_ready(),
        "the healed standby took the lock beside the active copy (the failure it healed was: \
         {noticed})"
    );
    assert!(inst.health.is_ready(), "the active copy died");

    // The healed connection works: the active copy fires, then stops, and the standby — on the
    // connection it made after the kill — takes the lock and fires too.
    db.exec("INSERT INTO customers VALUES (1, 'Ann')").await;
    db.exec("INSERT INTO orders VALUES (1, 1, 'new', 1)").await;
    wait_for(Duration::from_secs(20), "the active copy's key", || async {
        (fired(&mock.requests(), "/sk").contains(&"1".to_string())).then_some(())
    })
    .await;
    inst.stop().await;
    wait_for(
        Duration::from_secs(30),
        "the standby to take over",
        || async { stby.health.is_ready().then_some(()) },
    )
    .await;
    db.exec("INSERT INTO orders VALUES (2, 1, 'new', 2)").await;
    let after = binlog_end(&db).await;
    db.tick().await;
    wait_for(
        Duration::from_secs(20),
        "a key delivered by the healed standby",
        || async {
            let (af, ap, _, _) = db.status("srul").await?;
            (fired(&mock.requests(), "/sk").contains(&"2".to_string()) && (af, ap) >= after)
                .then_some(())
        },
    )
    .await;
    stby.stop().await;
    // The two accounts of this test are its own: no leftovers on a shared server.
    for u in ["lwf_stba", "lwf_stbb"] {
        db.exec(&format!("DROP USER IF EXISTS '{u}'@'%'")).await;
    }
}

/// A rule that breaks while running is frozen where it stands: both error paths of
/// `reload_config` join their causes (the two trigger errors into `trigger_error`, the row parse
/// error into `error`), the WARNs name which is which, the status row shows the rule error, and
/// `rebuild_routes` marks nothing for the broken rule — its saved position stays pinned below
/// what it missed while the healthy rule of the same engine keeps flowing. Healed, it is the
/// unfreeze arm that decides how the gap is covered: `lose_continuity`, which for a rule with
/// `reset_steps` means the reset runs again (and a key that arrived while broken is not
/// silently delivered by the buffer).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_broken_rule_freezes_where_it_stands_and_heals_by_its_reset() {
    let root = need_db!();
    let db = Db::fresh(&root, "freeze1").await;
    shop(&db).await;
    let mock = Mock::start().await;
    let ans = answer_log(&mock);
    db.target("hook", "http", &mock.url(), None, "{}").await;
    let steps = json!([{"once": true, "template": "PURGE /zpurge HTTP/1.1\n\n"}]).to_string();
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, reset_steps, debounce_ms) VALUES ('zrul', 'hook', \
         'POST /zk HTTP/1.1\n\n{{join keys \",\"}}', ?, 100)",
        (steps.clone(),),
    )
    .await;
    db.trigger("zrul", "orders", Some("{{new.id}}"), None).await;
    db.exec("INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES ('z2', 'hook', 'POST /z2 HTTP/1.1\n\n{{join keys \",\"}}', 100)")
        .await;
    db.trigger("z2", "customers", Some("{{new.id}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;
    wait_for(Duration::from_secs(15), "the first-start reset", || async {
        (answered(&ans, "/zpurge") == 1).then_some(())
    })
    .await;
    db.exec("INSERT INTO customers VALUES (1, 'Ann')").await;
    db.exec("INSERT INTO orders VALUES (1, 1, 'new', 1)").await;
    wait_for(
        Duration::from_secs(15),
        "both rules before the break",
        || async {
            let k = fired(&mock.requests(), "/zk");
            let c = fired(&mock.requests(), "/z2");
            (k.contains(&"1".to_string()) && c.contains(&"1".to_string())).then_some(())
        },
    )
    .await;
    inst.quiet().await;

    // Break it three ways at once, in one transaction: the engine reads one configuration in
    // which all three causes are present together, so each reaches the log with its own words.
    let mut bad = db.conn().await;
    bad.query_drop("START TRANSACTION").await.unwrap();
    bad.query_drop("INSERT INTO lazy_wire_fire_trigger (rule, source_table, keys_sql) VALUES ('zrul','order_tags','SELECT tag FROM order_tags WHERE order_id = :bogus')")
        .await
        .unwrap();
    bad.query_drop("INSERT INTO lazy_wire_fire_trigger (rule, source_table, keys_sql) VALUES ('zrul','order_tags','SELECT tag FROM order_tags WHERE order_id = :new.order_id')")
        .await
        .unwrap();
    bad.exec_drop(
        "UPDATE lazy_wire_fire_rule SET reset_steps = ? WHERE name = 'zrul'",
        ("{not json",),
    )
    .await
    .unwrap();
    bad.query_drop("COMMIT").await.unwrap();
    quit(bad).await;
    // The trigger join: both causes in ONE message ("; " in `reload_config`).
    wait_for(
        Duration::from_secs(20),
        "both trigger causes joined",
        || async {
            (!warn_lines(&["zrul", "cannot mark keys", ":bogus", "no `_key` column"]).is_empty())
                .then_some(())
        },
    )
    .await;
    // The row parse error, joined into the rule's own error, is what the status row shows.
    wait_for(
        Duration::from_secs(20),
        "the rule error in the status row",
        || async {
            let (_, _, _, err) = db.status("zrul").await?;
            err.is_some_and(|e| e.contains("`reset_steps` is not a valid JSON array"))
                .then_some(())
        },
    )
    .await;
    assert!(
        !warn_lines(&["zrul", "cannot fire", "reset_steps"]).is_empty(),
        "the rule error was never warned as what it is: {:?}",
        warn_lines(&["zrul", "cannot fire"])
    );

    // Nothing is marked for the frozen rule: its keys reach neither the target nor its position.
    db.exec("INSERT INTO orders VALUES (5, 1, 'new', 5), (6, 1, 'new', 6)")
        .await;
    let missed = binlog_end(&db).await;
    sleep_ms(2000).await;
    let keys = fired(&mock.requests(), "/zk");
    assert!(
        !keys.contains(&"5".to_string()) && !keys.contains(&"6".to_string()),
        "a frozen rule delivered what it was not supposed to mark: {keys:?}"
    );
    let (zf, zp, _, _) = db.status("zrul").await.unwrap();
    assert!(
        (&zf, &zp) < (&missed.0, &missed.1),
        "the frozen rule's position passed what it missed: {zf}:{zp} vs {missed:?}"
    );
    // The healthy rule of the same engine is unaffected: only the broken rule is pinned.
    db.tick().await;
    wait_for(
        Duration::from_secs(20),
        "the healthy rule to keep moving",
        || async {
            let (f, p, _, _) = db.status("z2").await?;
            ((f, p) >= missed).then_some(())
        },
    )
    .await;

    // Heal: the triggers go and the row parses again — one transaction, so the unfreeze happens
    // with the rule's `reset_steps` already readable. Nothing may answer while that unfreeze is
    // supposed to be in flight: its step 1 is what holds the reason in the status row, because
    // the moment the last step is answered the row is overwritten with `done: <time>`.
    mock.hold_after(0);
    let mut heal = db.conn().await;
    heal.query_drop("START TRANSACTION").await.unwrap();
    heal.query_drop(
        "DELETE FROM lazy_wire_fire_trigger WHERE rule = 'zrul' AND keys_sql IS NOT NULL",
    )
    .await
    .unwrap();
    heal.exec_drop(
        "UPDATE lazy_wire_fire_rule SET reset_steps = ? WHERE name = 'zrul'",
        (steps.clone(),),
    )
    .await
    .unwrap();
    heal.query_drop("COMMIT").await.unwrap();
    quit(heal).await;
    wait_for(
        Duration::from_secs(20),
        "the unfrozen rule to say why it restarted",
        || async {
            let (_, _, rs, _) = db.status("zrul").await?;
            (rs.contains("running: step 1/1")
                && rs.contains("its triggers work again after an error"))
            .then_some(())
        },
    )
    .await;
    // The reason is a promise, not the proof: the reset is what covers the keys the frozen rule
    // never marked, so let the held step be answered and require that this reset ran. Two
    // answers ever: the one at first start and this one.
    mock.heal();
    wait_for(
        Duration::from_secs(20),
        "the reset that covers the gap",
        || async { (answered(&ans, "/zpurge") >= 2).then_some(()) },
    )
    .await;
    // The walk being over is the engine's claim, not the row's: `reset_walk_over` is the live
    // `/status` reporting `done:` with the rule's lane free and nothing buffered — which is also
    // the instant at which no third `/zpurge` can still be on its way. The row's `done:` beside a
    // fixed 500 ms is what this used to be: the state the persist happened to write, plus a moment
    // the runner chooses (the FLAKE-21 shape, and the reason the count below is the assert rather
    // than the wait).
    wait_reset_walk_over(&inst, "zrul").await;
    inst.quiet().await;
    assert_eq!(
        answered(&ans, "/zpurge"),
        2,
        "the reset ran other than once at first start and once on the unfreeze ({})",
        traffic(&mock, &ans)
    );
    // It marks again: a key after the heal is delivered, and the ones it missed while frozen
    // are still not in the buffer (the reset, not a replay of marks, is what covers them).
    db.exec("INSERT INTO orders VALUES (7, 1, 'new', 7)").await;
    let back = binlog_end(&db).await;
    db.tick().await;
    wait_for(Duration::from_secs(20), "a key after the heal", || async {
        let (f, p, _, _) = db.status("zrul").await?;
        (fired(&mock.requests(), "/zk").contains(&"7".to_string()) && (f, p) >= back).then_some(())
    })
    .await;
    let keys = fired(&mock.requests(), "/zk");
    assert_eq!(
        keys.iter().filter(|k| k.as_str() == "1").count(),
        1,
        "the key delivered before the break fired again: {keys:?}"
    );
    assert!(
        !keys.contains(&"5".to_string()) && !keys.contains(&"6".to_string()),
        "the frozen rule replayed marks it never made: {keys:?}"
    );
    inst.stop().await;
}

/// The common break is in the triggers alone: `reload_config` reads a configuration in which the
/// rule's own row is fine and only the trigger rows are broken, and then the `cannot mark keys`
/// WARN and the status row's `last_error` are the whole report the operator gets. Both were
/// missing in exactly that state: the WARN gate of `reload_config` and the `changed` gate of
/// `update_rule` read the trigger slot against the stored rule's `error` as well, so with both
/// sides `None` — a rule whose own row is healthy — neither fired and the rule froze in silence,
/// in the log and in the only table the tool writes. That is also why
/// `a_broken_rule_freezes_where_it_stands_and_heals_by_its_reset` flaked (FLAKE-16): its three
/// causes go in one transaction, and when the commit landed between the two reads of
/// `model::load` the engine read exactly this state — a healthy rule row with both trigger causes
/// — and said nothing. It is deterministic here, because the broken trigger rows are the only
/// change the reload sees.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rule_whose_triggers_break_while_it_runs_says_why_it_froze() {
    let root = need_db!();
    let db = Db::fresh(&root, "trwarn").await;
    shop(&db).await;
    let mock = Mock::start().await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    db.exec("INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES ('twrul', 'hook', 'POST /twk HTTP/1.1\n\n{{join keys \",\"}}', 100)")
        .await;
    db.trigger("twrul", "orders", Some("{{new.id}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;
    db.exec("INSERT INTO customers VALUES (1, 'Ann')").await;
    db.exec("INSERT INTO orders VALUES (1, 1, 'new', 1)").await;
    wait_for(
        Duration::from_secs(15),
        "the healthy rule firing",
        || async { (fired(&mock.requests(), "/twk").contains(&"1".to_string())).then_some(()) },
    )
    .await;
    inst.quiet().await;

    // Only the triggers break, and both rows go in ONE transaction, exactly as in the freeze test
    // above: the engine reads one configuration in which the rule's own row is fine and both
    // trigger causes are present together. That single new value of `trigger_error` is what the
    // swallowed WARN needs (an error whose text changes twice was said, a first appearance was
    // not), so this is the flake's own shape made deterministic.
    let base = warn_baselines(
        &["twrul", "cannot mark keys"],
        &[":bogus", "no `_key` column"],
    );
    let mut bad = db.conn().await;
    bad.query_drop("START TRANSACTION").await.unwrap();
    bad.query_drop("INSERT INTO lazy_wire_fire_trigger (rule, source_table, keys_sql) VALUES ('twrul','order_tags','SELECT tag FROM order_tags WHERE order_id = :bogus')")
        .await
        .unwrap();
    bad.query_drop("INSERT INTO lazy_wire_fire_trigger (rule, source_table, keys_sql) VALUES ('twrul','order_tags','SELECT tag FROM order_tags WHERE order_id = :new.order_id')")
        .await
        .unwrap();
    bad.query_drop("COMMIT").await.unwrap();
    quit(bad).await;
    let line = wait_for(
        Duration::from_secs(20),
        "the trigger WARN of a rule whose own row is fine",
        || async {
            warn_grew(
                &["twrul", "cannot mark keys"],
                &[":bogus", "no `_key` column"],
                &base,
            )
        },
    )
    .await;
    assert!(
        line.contains(":bogus") && line.contains("no `_key` column"),
        "the WARN did not name both trigger causes: {line}"
    );

    // What the WARN reports: the rule marks nothing, its position holds below what it missed, and
    // the status row — which the swallowed WARN was meant to announce — names the triggers.
    db.exec("INSERT INTO orders VALUES (7, 1, 'new', 7)").await;
    let missed = binlog_end(&db).await;
    db.tick().await;
    sleep_ms(2000).await;
    let keys = fired(&mock.requests(), "/twk");
    assert!(
        !keys.contains(&"7".to_string()),
        "a frozen rule delivered what it was not supposed to mark: {keys:?}"
    );
    let (f, p, _, err) = db.status("twrul").await.unwrap();
    assert!(
        (&f, &p) < (&missed.0, &missed.1),
        "the frozen rule's position passed what it missed: {f}:{p} vs {missed:?}"
    );
    assert!(
        err.as_deref().is_some_and(|e| e.contains("keys_sql")),
        "the status row did not name the broken triggers: {err:?}"
    );
    inst.stop().await;
}

/// A rule changed while its reset is in flight: `update_rule` notices the fingerprint of the
/// running reset differs and starts it over, with the reason chain of both in the status row —
/// and started over means step 1 runs a second time, not the old run's remainder.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rule_change_restarts_the_reset_in_flight() {
    let root = need_db!();
    let db = Db::fresh(&root, "midreset").await;
    shop(&db).await;
    let mock = Mock::start().await;
    let ans = answer_log(&mock);
    db.target("hook", "http", &mock.url(), None, "{}").await;
    let steps = json!([{"once": true, "template": "DELETE /rcache HTTP/1.1\n\n"}]).to_string();
    // The restarted run runs the NEW rule's steps from step 1, so a second path tells the two
    // runs apart for good: an answer on `/rcache2` can only have come from the restarted one.
    let steps2 = json!([{"once": true, "template": "DELETE /rcache2 HTTP/1.1\n\n"}]).to_string();
    // A stamp in this INSERT would ask for nothing: the request is the UPDATE row event that
    // changes the column, and a row arriving by INSERT is not one. So the requested reset below
    // is raised on a live engine, once the first-start one is over.
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, reset_steps, debounce_ms) \
         VALUES ('rrul', 'hook', 'POST /mr HTTP/1.1\n\n{{join keys \",\"}}', ?, 100)",
        (steps.clone(),),
    )
    .await;
    db.trigger("rrul", "orders", Some("{{new.id}}"), None).await;
    let inst = Instance::ready(config(&db, &[])).await;
    wait_for(
        Duration::from_secs(20),
        "the first-start reset to finish",
        || async {
            let (_, _, rs, _) = db.status("rrul").await?;
            (rs.starts_with("done:") && answered(&ans, "/rcache") == 1).then_some(())
        },
    )
    .await;

    // Now raise the request with nothing able to answer: the requested reset reaches its step 1
    // and stands there unanswered, which is the only place a restart can be seen to restart. The
    // stamp is a literal the test knows, so the end of the test can tell whether the engine ever
    // wrote the column itself.
    mock.hold_after(0);
    db.exec(
        "UPDATE lazy_wire_fire_rule SET reset_requested = '2026-02-03 04:05:06.789012' \
         WHERE name = 'rrul'",
    )
    .await;
    wait_for(
        Duration::from_secs(20),
        "the requested reset to reach step 1",
        || async {
            let (_, _, rs, _) = db.status("rrul").await?;
            (rs.contains("running: step 1/1") && rs.contains(": reset_requested")).then_some(())
        },
    )
    .await;
    // THE premise of what follows, proven rather than assumed: the row says step 1 is running and
    // the mock has answered this rule's step exactly once in its whole life — the first start's.
    // So this run is in flight with its step unanswered: the change below finds it mid-step.
    assert_eq!(
        answered(&ans, "/rcache"),
        1,
        "the requested reset's step 1 had already been answered: it was not in flight ({})",
        traffic(&mock, &ans)
    );

    // Change the rule (its fingerprint) with that step still unanswered.
    db.exec_params(
        "UPDATE lazy_wire_fire_rule SET template = 'POST /mr2 HTTP/1.1\n\n{{join keys \",\"}}', \
         reset_steps = ? WHERE name = 'rrul'",
        (steps2,),
    )
    .await;
    wait_for(
        Duration::from_secs(20),
        "the reset to say it restarted",
        || async {
            let (_, _, rs, _) = db.status("rrul").await?;
            (rs.contains("running: step 1/1")
                && rs.contains("reset_requested; restarted after the rule changed"))
            .then_some(())
        },
    )
    .await;
    // Now the two runs can be told apart by what they were ANSWERED, which nothing in the status
    // row could: the restarted run runs the NEW rule's step, so `/rcache2` is its signature, and
    // the abandoned run's own step — held, then reset by `heal()` — goes out again as the HTTP
    // layer's fresh retry (a step is at-least-once, which is why it must be idempotent).
    mock.heal();
    // What has to be waited for is the engine having nothing outstanding, not a moment. The row's
    // `done:` says the walk ended in memory (the row was just seen carrying the restarted run's
    // `running:` text, so a later `done:` cannot be the first start's), but it says nothing about
    // the OTHER run's send: the abandoned step goes out again as the HTTP layer's fresh retry, and
    // `answered()` counts what the mock ANSWERED — the record is written after the request was
    // received, so the fixed 500 ms this used to sleep was too short to make sure that answer had
    // been written (the MariaDB 10.6 leg under load read `/rcache` answered once, twice arrived).
    // Waiting for the second answer is not begging the question: the count's claim is that it
    // STOPS at two — once at first start, once as the retry — and that half stays an assert.
    wait_for(
        Duration::from_secs(20),
        "both walks' steps answered, by the engine's own report",
        || async {
            (answered(&ans, "/rcache") >= 2 && reset_walk_over(&inst, "rrul")).then_some(())
        },
    )
    .await;
    // And nothing else of the instance's in flight either: the window in which "exactly once" and
    // "exactly twice" mean what they are meant to mean.
    inst.quiet().await;
    assert_eq!(
        answered(&ans, "/rcache2"),
        1,
        "the restarted run did not run the new step exactly once from the beginning ({})",
        traffic(&mock, &ans)
    );
    assert_eq!(
        answered(&ans, "/rcache"),
        2,
        "the old step was not run once at first start and once by the run that was restarted ({})",
        traffic(&mock, &ans)
    );
    // The change itself landed: keys now go to the new template's path.
    db.exec("INSERT INTO customers VALUES (1, 'Ann')").await;
    db.exec("INSERT INTO orders VALUES (3, 1, 'new', 3)").await;
    let after = binlog_end(&db).await;
    db.tick().await;
    wait_for(Duration::from_secs(20), "the new template", || async {
        let (af, ap, _, _) = db.status("rrul").await?;
        (fired(&mock.requests(), "/mr2").contains(&"3".to_string()) && (af, ap) >= after)
            .then_some(())
    })
    .await;
    assert!(
        fired(&mock.requests(), "/mr").is_empty(),
        "the old template fired after the change: {:?}",
        mock.requests()
    );
    // The column is the operator's: the finished reset left the stamp exactly as it was written.
    // (The `UPDATE` of the template and steps above changed other columns of the same row, and
    // changed no request: it is the stamp's own change that asks.)
    let asked: Vec<Option<String>> = db
        .query(
            "SELECT CAST(reset_requested AS CHAR) FROM lazy_wire_fire_rule \
             WHERE name = 'rrul'",
        )
        .await;
    assert_eq!(
        asked,
        vec![Some("2026-02-03 04:05:06.789012".to_string())],
        "lazywf wrote the operator's request stamp"
    );
    inst.stop().await;
}

/// `reset_requested` written while one of the rule's reset steps is in flight. The run that is
/// already going belongs to the target already — every step of it that finished had all of its
/// chunks answered — so the request does not restart it under the operator's feet: that run walks
/// out its remaining steps, and the rule runs the steps ONE MORE TIME for the request once it is
/// gone (`serve_request`'s queued walk, started by `schedule`). The target tells the two walks
/// apart: the first and the last step are answered twice, once per walk. A reload of the whole
/// configuration mid-run, which the second rule inserted below forces, restarts neither and asks
/// for nothing: an edit of the rule table that changes no stamp and no fingerprint is neither a
/// request nor a def change.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reset_requested_while_a_step_is_in_flight_runs_the_steps_once_more() {
    let root = need_db!();
    let db = Db::fresh(&root, "wedge").await;
    db.exec("CREATE TABLE items (id INT PRIMARY KEY, title VARCHAR(50))")
        .await;
    db.exec("INSERT INTO items VALUES (1,'a'),(2,'b')").await;
    tables(&db).await;
    let mock = Mock::start().await;
    // The paths the mock ANSWERED (see [`answer_log`]) and, beside them, the bodies of the
    // snapshot step's answered sends: what a key was delivered to, and by which run.
    let ans: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let bulk: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let (paths, bodies) = (ans.clone(), bulk.clone());
    mock.respond(move |r| {
        paths.lock().unwrap().push(r.path.clone());
        if r.path == "/wd/bulk" {
            bodies.lock().unwrap().push(r.body.clone());
        }
        (200, "{}".into())
    });
    db.target("idx", "http", &mock.url(), None, "{}").await;
    let steps = json!([
        {"once": true, "template": "DELETE /wd/cache HTTP/1.1\n\n"},
        {"for_each": "snapshot"},
        {"once": true, "template": "DELETE /wd/tail HTTP/1.1\n\n"}
    ]);
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, selects, snapshot_keys_sql, template, reset_steps, debounce_ms) \
         VALUES ('wedge', 'idx', 'SELECT id AS _key, title FROM items WHERE id IN (:keys)', \
         'SELECT id AS _key FROM items', \
         'POST /wd/bulk HTTP/1.1\n\n{{#each docs}}{{key}}={{doc.title}};{{/each}}', ?, 100)",
        (steps.to_string(),),
    )
    .await;
    db.trigger("wedge", "items", Some("{{new.id}}"), None).await;
    // The first-start reset answers step 1 and stops there: its step 2 (the snapshot's send) is
    // in flight, unanswered, when the request is written below.
    mock.hold_after(1);
    let inst = Instance::ready(config(&db, &[])).await;
    wait_for(
        Duration::from_secs(20),
        "the reset to stand at step 2",
        || async {
            let (_, _, rs, _) = db.status("wedge").await?;
            (rs.contains("running: step 2/3") && answered(&ans, "/wd/cache") == 1).then_some(())
        },
    )
    .await;
    // THE premise, proven rather than assumed: the row says step 2 is running and the mock has
    // answered this rule's step-2 send never — it is in flight when the request goes in.
    assert_eq!(
        answered(&ans, "/wd/bulk"),
        0,
        "the snapshot step had been answered: it was not in flight ({})",
        traffic(&mock, &ans)
    );

    db.exec(
        "UPDATE lazy_wire_fire_rule SET reset_requested = '2026-03-04 05:06:07.123456' \
         WHERE name = 'wedge'",
    )
    .await;
    // The request waits instead of interrupting: the step in flight belongs to the run that
    // started before it, and that send is still outstanding. What has to be waited for is the row
    // catching up with the run it reports: `reset_state` reaches the table on the status cadence,
    // so the fixed 2 s sleep this used to sleep was asking a lagging witness for an answer
    // (FLAKE-21, the MariaDB 10.6 leg under load). The walk is parked on the frozen send, so the
    // state waited for is the state it stays in. That the request itself was read is proven at
    // the end of the test, where its queued walk runs: this rule's position is pinned by the very
    // run that stands frozen, so it cannot serve as the witness here.
    let mid = wait_rule_reset_text(&db, "wedge", "running: step 2/3").await;
    assert!(
        mid.2.contains("running: step 2/3"),
        "the request restarted the run that was already in flight: {mid:?}"
    );
    assert_eq!(
        answered(&ans, "/wd/cache"),
        1,
        "a step was sent again while the request waited, or the run in flight was restarted ({})",
        traffic(&mock, &ans)
    );

    // A second rule loaded now forces a reload of the whole configuration, and with it an
    // `update_rule` for this rule while its run is in flight and the request waits. It is an edit
    // of nothing this rule cares about — no stamp, no fingerprint — so it neither starts a reset
    // nor restarts the one going, and the request still waits.
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, reset_steps, debounce_ms) \
         VALUES ('wedgeb', 'idx', 'POST /wd/bulk2 HTTP/1.1\n\n{{join keys \",\"}}', ?, 100)",
        (json!([{"once": true, "template": "DELETE /wd/b-only HTTP/1.1\n\n"}]).to_string(),),
    )
    .await;
    db.trigger("wedgeb", "items", Some("{{new.id}}"), None)
        .await;
    mock.heal();
    wait_for(
        Duration::from_secs(30),
        "the other rule's reset to run",
        || async { (answered(&ans, "/wd/b-only") >= 1).then_some(()) },
    )
    .await;
    // The run the request found mid-step finished its own remainder, and the queued walk ran the
    // whole rule again: both are behind, and the row says so.
    wait_for(
        Duration::from_secs(30),
        "both walks of the rule to finish",
        || async {
            let (_, _, rs, _) = db.status("wedge").await?;
            (rs.starts_with("done:")
                && answered(&ans, "/wd/cache") == 2
                && answered(&ans, "/wd/tail") == 2)
                .then_some(())
        },
    )
    .await;
    // One request, one extra walk: the rule's whole life is its first start's walk and the
    // requested one, and nothing left the steps walked a third time.
    assert_eq!(
        answered(&ans, "/wd/cache"),
        2,
        "step 1 ran once for the first start and once for the requested reset ({})",
        traffic(&mock, &ans)
    );
    assert_eq!(
        answered(&ans, "/wd/tail"),
        2,
        "the last step ran once per walk ({})",
        traffic(&mock, &ans)
    );
    // The keys of the step that was in flight when the request came are not lost and are not
    // counted as delivered by the send nobody answered: the mock froze that send (it is in
    // `requests()` and answers nothing until `heal()`), so each walk delivered the pair exactly
    // once — one answered `/wd/bulk` per walk, carrying both keys.
    let delivered = bulk
        .lock()
        .unwrap()
        .iter()
        .filter(|b| b.contains("1=a") && b.contains("2=b"))
        .count();
    assert_eq!(
        delivered,
        2,
        "each walk was to deliver the snapshot keys once, and the frozen send answered nothing \
         until it went out again ({})",
        traffic(&mock, &ans)
    );
    // The column is the operator's own: lazywf wrote no row of the config tables, so the stamp
    // stands exactly as it was written.
    let asked: Vec<Option<String>> = db
        .query(
            "SELECT CAST(reset_requested AS CHAR) FROM lazy_wire_fire_rule \
             WHERE name = 'wedge'",
        )
        .await;
    assert_eq!(
        asked,
        vec![Some("2026-03-04 05:06:07.123456".to_string())],
        "lazywf wrote the operator's request stamp"
    );
    // And the rule works: a key after the reset is delivered.
    db.exec("INSERT INTO items VALUES (3,'c')").await;
    let after = binlog_end(&db).await;
    db.tick().await;
    wait_for(
        Duration::from_secs(20),
        "the rule firing after the reset",
        || async {
            let (f, p, _, _) = db.status("wedge").await?;
            let sent = mock
                .requests()
                .iter()
                .any(|r| r.path == "/wd/bulk" && r.body.contains("3=c"));
            (sent && (f, p) >= after).then_some(())
        },
    )
    .await;
    inst.stop().await;
}

/// The same request landing while a read-only prep step (a stray listing, `st.prep`) is in
/// flight: the run in flight still holds the rule's `prep` until that job answers, so the request
/// cannot start anything of its own meanwhile — no second job is spawned onto the rule while the
/// listing is out. The listing's answer belongs to the run that asked for it; that run finishes
/// its steps, and the request's own walk lists the strays again after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reset_requested_while_a_prep_step_is_in_flight_finishes() {
    let root = need_db!();
    let db = Db::fresh(&root, "wedgyp").await;
    db.exec("CREATE TABLE items (id INT PRIMARY KEY, title VARCHAR(50))")
        .await;
    db.exec("INSERT INTO items VALUES (1,'a'),(2,'b')").await;
    tables(&db).await;
    let mock = Mock::start().await;
    db.target("idx", "http", &mock.url(), None, "{}").await;
    let steps = json!([
        {"for_each": "stray", "list_template": "GET /wyp/ids HTTP/1.1\n\n",
         "keys": "JSON_EXTRACT(body, '$.ids')", "next": "JSON_EXTRACT(body, '$.next')",
         "template": "POST /wyp/strays HTTP/1.1\n\n{{json reset.keys}}"},
        {"once": true, "template": "DELETE /wyp/cache HTTP/1.1\n\n"}
    ]);
    // The record of answers (see [`answer_log`], which answers 200 to everything and so cannot
    // carry the listing's body) and the listing's own answer, in one responder.
    let ans: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let l = ans.clone();
    mock.respond(move |r| {
        l.lock().unwrap().push(r.path.clone());
        if r.path == "/wyp/ids" {
            (200, r#"{"ids":["7","8"]}"#.into())
        } else {
            (200, "{}".into())
        }
    });
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, selects, snapshot_keys_sql, template, reset_steps, debounce_ms) \
         VALUES ('wedgyp', 'idx', 'SELECT id AS _key, title FROM items WHERE id IN (:keys)', \
         'SELECT id AS _key FROM items', \
         'POST /wyp/bulk HTTP/1.1\n\n{{#each docs}}{{key}}={{doc.title}};{{/each}}', ?, 100)",
        (steps.to_string(),),
    )
    .await;
    db.trigger("wedgyp", "items", Some("{{new.id}}"), None)
        .await;
    // Nothing is answered: the first-start reset stands in its stray listing, which is the step
    // that holds `st.prep`.
    mock.hold_after(0);
    let inst = Instance::ready(config(&db, &[])).await;
    wait_for(
        Duration::from_secs(20),
        "the listing to be in flight",
        || async {
            let (_, _, rs, _) = db.status("wedgyp").await?;
            (rs.contains("running: step 1/2")).then_some(())
        },
    )
    .await;
    assert_eq!(
        answered(&ans, "/wyp/ids"),
        0,
        "the listing was answered: the prep step was not in flight ({})",
        traffic(&mock, &ans)
    );

    db.exec(
        "UPDATE lazy_wire_fire_rule SET reset_requested = '2026-04-05 06:07:08.123456' \
         WHERE name = 'wedgyp'",
    )
    .await;
    // Held: the listing in flight is the run's own, so the request starts nothing of its own — no
    // second listing goes out while the first is still out. What is waited for is the row catching
    // up with the run it reports (its `reset_state` is written on the status cadence, so the fixed
    // 2 s sleep this used to sleep raced the persist; FLAKE-21, the MariaDB 10.6 leg under load).
    // The run stands on the frozen listing, so the state waited for is the state it stays in, and
    // that the request was read at all is proven below, where its own walk runs.
    let mid = wait_rule_reset_text(&db, "wedgyp", "running: step 1/2").await;
    assert!(
        mid.2.contains("running: step 1/2"),
        "the request restarted the run whose prep step was in flight: {mid:?}"
    );
    assert_eq!(
        mock.requests()
            .iter()
            .filter(|r| r.path == "/wyp/ids")
            .count(),
        1,
        "a second listing went out while the first was still in flight: {:?}",
        mock.requests()
    );
    mock.heal();
    // The listing answers, the run it belonged to finishes its steps, and the request's own walk
    // runs after it: the strays are listed and deleted once per walk.
    wait_for(Duration::from_secs(30), "both walks to finish", || async {
        let (_, _, rs, _) = db.status("wedgyp").await?;
        (rs.starts_with("done:")
            && answered(&ans, "/wyp/ids") == 2
            && answered(&ans, "/wyp/cache") == 2)
            .then_some(())
    })
    .await;
    let asked: Vec<Option<String>> = db
        .query(
            "SELECT CAST(reset_requested AS CHAR) FROM lazy_wire_fire_rule \
             WHERE name = 'wedgyp'",
        )
        .await;
    assert_eq!(
        asked,
        vec![Some("2026-04-05 06:07:08.123456".to_string())],
        "lazywf wrote the operator's request stamp"
    );
    let reqs = mock.requests();
    assert!(
        reqs.iter()
            .filter(|r| r.path == "/wyp/strays" && r.body.contains("7"))
            .count()
            >= 1,
        "the strays of the listing that answered were never deleted: {reqs:?}"
    );
    inst.stop().await;
}

/// The stamp is the operator's ask, and it is its CHANGE that asks: writing the same literal
/// back is a write that changes nothing and makes no row event, so it is not a second request.
/// The test walks the three shapes: a first literal asks (the step is answered a second time,
/// beside the first start's walk), the identical literal again asks for nothing (no third
/// answer within the wait), and a NEW literal asks like the first (a third answer). Nothing in
/// between is the engine's doing: it never writes the column, so the row still reads what was
/// written. Reads red on main, which treated the column as a flag it cleared itself and asked
/// nothing of a row it had already served.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writing_the_same_stamp_again_asks_for_nothing() {
    let root = need_db!();
    let db = Db::fresh(&root, "sameshp").await;
    db.exec("CREATE TABLE items (id INT PRIMARY KEY, title VARCHAR(50))")
        .await;
    db.exec("INSERT INTO items VALUES (1,'a')").await;
    tables(&db).await;
    let mock = Mock::start().await;
    let ans = answer_log(&mock);
    db.target("idx", "http", &mock.url(), None, "{}").await;
    let steps = json!([{"once": true, "template": "DELETE /shp/cache HTTP/1.1\n\n"}]).to_string();
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, reset_steps, debounce_ms) \
         VALUES ('shp', 'idx', 'POST /shp/bulk HTTP/1.1\n\n{{join keys \",\"}}', ?, 100)",
        (steps,),
    )
    .await;
    db.trigger("shp", "items", Some("{{new.id}}"), None).await;
    let inst = Instance::ready(config(&db, &[])).await;
    // Both waits below are the engine's own report of the walk being over, not the mock's answer
    // log beside a status row that may still carry the PREVIOUS walk's `done:`: the negative half
    // (the identical stamp asks for nothing) only means something if it starts from a rule with no
    // step of a walk still outstanding (see [`reset_walk_over`]).
    wait_reset_walk_over(&inst, "shp").await;
    let first = answered(&ans, "/shp/cache");
    assert!(
        first >= 1,
        "the first start's walk reported itself over without the mock answering its step ({})",
        traffic(&mock, &ans)
    );

    let stamp = "2026-05-06 07:08:09.101112";
    db.exec(&format!(
        "UPDATE lazy_wire_fire_rule SET reset_requested = '{stamp}' WHERE name = 'shp'"
    ))
    .await;
    let asked_at = binlog_end(&db).await;
    db.tick().await;
    wait_for(Duration::from_secs(20), "the requested reset", || async {
        (answered(&ans, "/shp/cache") > first && reset_walk_over(&inst, "shp")).then_some(())
    })
    .await;
    // The engine read the write that asked (and so ran the reload that write armed).
    wait_rule_past(&db, "shp", &asked_at).await;
    let asked: Vec<Option<String>> = db
        .query(
            "SELECT CAST(reset_requested AS CHAR) FROM lazy_wire_fire_rule \
             WHERE name = 'shp'",
        )
        .await;
    assert_eq!(
        asked,
        vec![Some(stamp.to_string())],
        "the operator's stamp did not stand as written"
    );

    // The same literal again: ROW format makes no event for a row that did not change, and a
    // value nobody changed asks for nothing. The window is the engine having read past the write
    // (a transaction of the tick's own stands behind it, so the stream really has gone through it)
    // and the rule being quiet — not the fixed 2 s this used to sleep, which let the engine's
    // config poll decide where the check fell on a loaded box (FLAKE-21, the MariaDB 10.6 leg).
    let before = answered(&ans, "/shp/cache");
    db.exec(&format!(
        "UPDATE lazy_wire_fire_rule SET reset_requested = '{stamp}' WHERE name = 'shp'"
    ))
    .await;
    let same_at = binlog_end(&db).await;
    db.tick().await;
    wait_rule_past(&db, "shp", &same_at).await;
    inst.quiet().await;
    assert_eq!(
        answered(&ans, "/shp/cache"),
        before,
        "a write of the same stamp ran the steps again ({})",
        traffic(&mock, &ans)
    );

    // A new stamp is a new request: it is the change, not the value, that asks.
    db.exec(
        "UPDATE lazy_wire_fire_rule SET reset_requested = '2026-05-06 07:08:09.101113' \
         WHERE name = 'shp'",
    )
    .await;
    wait_for(
        Duration::from_secs(20),
        "the second requested reset",
        || async { (answered(&ans, "/shp/cache") == 3).then_some(()) },
    )
    .await;
    inst.stop().await;
}

/// An edit of the rule row that touches no stamp and no fingerprint member asks for nothing —
/// the same no-event rule as any other row, read here for the column beside the stamp: writing
/// `debounce_ms` (and nothing else) of a rule whose requested reset has just finished starts
/// neither a walk nor a restart. An edit of the stamp itself asks; this is the negative half,
/// which the old flag design could not state (any reload re-read the value and could act on
/// it). Reads red on main for the same reason as the test above: main never ran the requested
/// walk this test uses as its standing premise.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_edit_of_another_column_of_the_rule_row_asks_for_nothing() {
    let root = need_db!();
    let db = Db::fresh(&root, "edcol").await;
    db.exec("CREATE TABLE items (id INT PRIMARY KEY, title VARCHAR(50))")
        .await;
    db.exec("INSERT INTO items VALUES (1,'a')").await;
    tables(&db).await;
    let mock = Mock::start().await;
    let ans = answer_log(&mock);
    db.target("idx", "http", &mock.url(), None, "{}").await;
    let steps = json!([{"once": true, "template": "DELETE /eco/cache HTTP/1.1\n\n"}]).to_string();
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, reset_steps, debounce_ms) \
         VALUES ('eco', 'idx', 'POST /eco/bulk HTTP/1.1\n\n{{join keys \",\"}}', ?, 100)",
        (steps,),
    )
    .await;
    db.trigger("eco", "items", Some("{{new.id}}"), None).await;
    let inst = Instance::ready(config(&db, &[])).await;
    // The first start's walk, waited for on the engine's own report rather than on the mock's
    // answer log. The log records a DELIVERED request; the walk is over only when the engine has
    // taken the answer back (`drive_reset` moves a step on a target-confirmed send alone), and
    // `wait_reset_walk_over` is exactly that moment: the run object gone, the rule's lane free.
    wait_reset_walk_over(&inst, "eco").await;
    let first = answered(&ans, "/eco/cache");
    assert!(
        first >= 1,
        "the first start's walk reported itself over without the mock answering its step ({})",
        traffic(&mock, &ans)
    );
    db.exec(
        "UPDATE lazy_wire_fire_rule SET reset_requested = '2026-06-07 08:09:10.111213' \
         WHERE name = 'eco'",
    )
    .await;
    let asked_at = binlog_end(&db).await;
    db.tick().await;
    // The request served, again engine-side: the walk this stamp bought has run and is over. The
    // row's `done:` alone could not say it — it is the last state the persist wrote, so it can be
    // the FIRST walk's `done:` while the second walk's step is still outstanding. The position
    // moving past the stamp write says the engine read the request at all.
    wait_for(Duration::from_secs(20), "the requested reset", || async {
        (answered(&ans, "/eco/cache") > first && reset_walk_over(&inst, "eco")).then_some(())
    })
    .await;
    wait_rule_past(&db, "eco", &asked_at).await;

    // The edit that asks nothing: another column of the same row. The premise this test's own
    // comment states — a rule whose requested reset has JUST finished — is what the two waits
    // above proved on the engine's side, and it is load-bearing: `debounce_ms` is a member of the
    // rule's fingerprint (`RuleDef::fingerprint` carries `(debounce, max_delay)`), so the same
    // edit made while a step of the walk is still outstanding is answered by `update_rule`'s
    // "a run of a different def cannot continue" arm, which starts the walk over and sends the
    // step a third time. That is the third `/eco/cache` this assert used to catch, 2 s after the
    // edit, on the loaded MariaDB 10.6 leg (FLAKE-21): the sleep was neither the premise nor the
    // window, and the engine's 1 s config poll decided the outcome inside it.
    //
    // So the window is a condition now: snapshot the count, make the edit, and wait for the
    // engine to have READ the edit — its own row moved past it, which is also the proof the
    // reload that write armed has run — with nothing of the rule's in flight. "No third walk" is
    // then a claim about the edit rather than about where the poll happened to fall.
    let before = answered(&ans, "/eco/cache");
    db.exec("UPDATE lazy_wire_fire_rule SET debounce_ms = 1500 WHERE name = 'eco'")
        .await;
    let edited_at = binlog_end(&db).await;
    db.tick().await;
    wait_rule_past(&db, "eco", &edited_at).await;
    inst.quiet().await;
    assert_eq!(
        answered(&ans, "/eco/cache"),
        before,
        "an edit of the rule's other column started a reset ({})",
        traffic(&mock, &ans)
    );
    let (_, _, rs, _) = db.status("eco").await.expect("the status row");
    assert!(
        rs.starts_with("done:"),
        "the edit of another column restarted or re-raised the reset: {rs:?}"
    );
    let asked: Vec<Option<String>> = db
        .query(
            "SELECT CAST(reset_requested AS CHAR) FROM lazy_wire_fire_rule \
             WHERE name = 'eco'",
        )
        .await;
    assert_eq!(
        asked,
        vec![Some("2026-06-07 08:09:10.111213".to_string())],
        "the stamp moved under an edit that did not touch it"
    );
    inst.stop().await;
}

/// The request rides the binlog, so an ask written while the engine is down is not lost: the
/// next start replays the row event and serves it like one made live — one walk, from step 1
/// (the row still says `done:` from the first start; a done row carries no run and no boot
/// acts on the stamp's value, so it is the replayed event that starts this walk and nothing
/// else). A SECOND restart after it starts nothing new: the first start's position had passed
/// the request event while the run was walking, so the replay window does not reach it, and a
/// column the engine never wrote says only when the operator asked. The third child proves it
/// is alive and not asleep: a key written after its start reaches the target. Reads red on
/// main, whose boot read the flag's value and could start a reset from the row alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stamp_written_while_stopped_is_served_at_start_and_not_again() {
    let root = need_db!();
    let db = Db::fresh(&root, "stamps").await;
    db.exec("CREATE TABLE items (id INT PRIMARY KEY, title VARCHAR(50))")
        .await;
    db.exec("INSERT INTO items VALUES (1,'a')").await;
    tables(&db).await;
    let mock = Mock::start().await;
    let ans = answer_log(&mock);
    db.target("idx", "http", &mock.url(), None, "{}").await;
    let steps = json!([{"once": true, "template": "DELETE /stp/cache HTTP/1.1\n\n"}]).to_string();
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, reset_steps, debounce_ms) \
         VALUES ('stp', 'idx', 'POST /stp/bulk HTTP/1.1\n\n{{join keys \",\"}}', ?, 100)",
        (steps,),
    )
    .await;
    db.trigger("stp", "items", Some("{{new.id}}"), None).await;
    let inst = Instance::ready(config(&db, &[])).await;
    wait_for(
        Duration::from_secs(20),
        "the first start's reset",
        || async {
            (answered(&ans, "/stp/cache") == 1
                && db
                    .status("stp")
                    .await
                    .is_some_and(|s| s.2.starts_with("done:")))
            .then_some(())
        },
    )
    .await;
    inst.quiet().await;
    inst.stop().await;

    // The ask goes in with nobody reading it.
    db.exec(
        "UPDATE lazy_wire_fire_rule SET reset_requested = '2026-07-08 09:10:11.121314' \
         WHERE name = 'stp'",
    )
    .await;

    let inst = Instance::ready(config(&db, &[])).await;
    wait_for(Duration::from_secs(25), "the replayed request", || async {
        (answered(&ans, "/stp/cache") == 2
            && db
                .status("stp")
                .await
                .is_some_and(|s| s.2.starts_with("done:")))
        .then_some(())
    })
    .await;
    inst.quiet().await;
    inst.stop().await;

    let inst = Instance::ready(config(&db, &[])).await;
    // Alive: a key after this start is delivered.
    db.exec("INSERT INTO items VALUES (2,'b')").await;
    db.tick().await;
    wait_for(
        Duration::from_secs(20),
        "the live key after the third start",
        || async {
            (fired(&mock.requests(), "/stp/bulk").contains(&"2".to_string())).then_some(())
        },
    )
    .await;
    // And not a third walk: the request event sits below the position the second child
    // saved, so this boot never reads it, and the boot does not read the column.
    sleep_ms(2_000).await;
    assert_eq!(
        answered(&ans, "/stp/cache"),
        2,
        "a restart replayed (or re-acted on) a request its position had already passed ({})",
        traffic(&mock, &ans)
    );
    let (_, _, rs, _) = db.status("stp").await.expect("the status row");
    assert!(
        rs.starts_with("done:"),
        "the third boot took up a reset: {rs:?}"
    );
    let asked: Vec<Option<String>> = db
        .query(
            "SELECT CAST(reset_requested AS CHAR) FROM lazy_wire_fire_rule \
             WHERE name = 'stp'",
        )
        .await;
    assert_eq!(
        asked,
        vec![Some("2026-07-08 09:10:11.121314".to_string())],
        "lazywf wrote the operator's request stamp"
    );
    inst.stop().await;
}

/// The engine reads its config tables and never writes them: an account granted SELECT alone on
/// `lazy_wire_fire_rule`, `lazy_wire_fire_target` and `lazy_wire_fire_trigger` (and what the
/// rest of its job needs — the status and fence rows, the watched tables, replication) runs a
/// requested reset end to end. Under the old design this account could not finish one: the
/// housekeeping clear was an `UPDATE` of the rule table, and its refusal was the WARN this test
/// asserts never comes. The requested walk answers its step, the rule keeps firing, the row
/// reads `done:`, and the stamp stands as the root account wrote it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_select_only_grant_on_the_config_tables_runs_a_reset() {
    let root = need_db!();
    let db = Db::fresh(&root, "solo").await;
    shop(&db).await;
    let mock = Mock::start().await;
    let ans = answer_log(&mock);
    db.target("hook", "http", &mock.url(), None, "{}").await;
    let steps = json!([{"once": true, "template": "DELETE /solo/cache HTTP/1.1\n\n"}]).to_string();
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, reset_steps, debounce_ms) \
         VALUES ('solo', 'hook', 'POST /solo/bulk HTTP/1.1\n\n{{join keys \",\"}}', ?, 100)",
        (steps,),
    )
    .await;
    db.trigger("solo", "orders", Some("{{new.id}}"), None).await;

    // The engine account, granted table by table (a database-level grant cannot be carved out
    // by a table REVOKE): SELECT alone on the three config tables, everything else it owes its
    // job on the rest.
    let user = "lwf_solo";
    let mariadb = {
        let mut c = db.conn().await;
        let v: String = c.query_first("SELECT VERSION()").await.unwrap().unwrap();
        quit(c).await;
        v.contains("MariaDB")
    };
    db.exec(&format!("DROP USER IF EXISTS '{user}'@'%'")).await;
    db.exec(&format!(
        "CREATE USER '{user}'@'%' IDENTIFIED BY 'solo-pw-1'"
    ))
    .await;
    db.exec(&format!(
        "GRANT REPLICATION SLAVE, REPLICATION CLIENT{} ON *.* TO '{user}'@'%'",
        if mariadb { ", BINLOG MONITOR" } else { "" }
    ))
    .await;
    db.exec(&format!(
        "GRANT CREATE ON `{}`.* TO '{user}'@'%'",
        db.schema
    ))
    .await;
    db.exec("CREATE TABLE IF NOT EXISTS `lazy_wire_fire_fence` (`id` VARCHAR(64) NOT NULL PRIMARY KEY, `n` BIGINT UNSIGNED NOT NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4")
        .await;
    for t in [
        "lazy_wire_fire_status",
        "lazy_wire_fire_fence",
        "customers",
        "orders",
        "order_tags",
    ] {
        db.exec(&format!(
            "GRANT SELECT, INSERT, UPDATE, DELETE ON `{}`.`{t}` TO '{user}'@'%'",
            db.schema
        ))
        .await;
    }
    for t in [
        "lazy_wire_fire_target",
        "lazy_wire_fire_rule",
        "lazy_wire_fire_trigger",
    ] {
        db.exec(&format!(
            "GRANT SELECT ON `{}`.`{t}` TO '{user}'@'%'",
            db.schema
        ))
        .await;
    }
    let (scheme, rest) = root.split_once("://").unwrap();
    let host = rest.rsplit_once('@').map_or(rest, |(_, h)| h);
    let edb = Db {
        schema: db.schema.clone(),
        dsn: format!(
            "{scheme}://{user}:solo-pw-1@{host}/{}?prefer_socket=false",
            db.schema
        ),
    };

    let inst = Instance::ready(config(&edb, &[])).await;
    wait_for(
        Duration::from_secs(25),
        "the first start's reset",
        || async {
            (answered(&ans, "/solo/cache") == 1
                && db
                    .status("solo")
                    .await
                    .is_some_and(|s| s.2.starts_with("done:")))
            .then_some(())
        },
    )
    .await;

    // The operator (the root account) asks, and the SELECT-only engine serves it.
    db.exec(
        "UPDATE lazy_wire_fire_rule SET reset_requested = '2026-08-09 10:11:12.131415' \
         WHERE name = 'solo'",
    )
    .await;
    wait_for(Duration::from_secs(25), "the requested reset", || async {
        (answered(&ans, "/solo/cache") == 2
            && db
                .status("solo")
                .await
                .is_some_and(|s| s.2.starts_with("done:")))
        .then_some(())
    })
    .await;
    // The rule keeps firing under the same grants.
    db.exec("INSERT INTO customers VALUES (1, 'ann')").await;
    db.exec("INSERT INTO orders VALUES (7, 1, 'new', 7)").await;
    db.tick().await;
    wait_for(Duration::from_secs(20), "a key after the reset", || async {
        (fired(&mock.requests(), "/solo/bulk").contains(&"7".to_string())).then_some(())
    })
    .await;
    // No statement of the engine's ever touched the config tables: nothing was refused, for
    // nothing needed asking. Attributed by the account — the only one this test created.
    let denied = warn_lines(&[user, "denied"]);
    assert!(
        denied.is_empty(),
        "the engine asked a config-table write its grants refuse: {denied:?}"
    );
    let asked: Vec<Option<String>> = db
        .query(
            "SELECT CAST(reset_requested AS CHAR) FROM lazy_wire_fire_rule \
             WHERE name = 'solo'",
        )
        .await;
    assert_eq!(
        asked,
        vec![Some("2026-08-09 10:11:12.131415".to_string())],
        "lazywf wrote the operator's request stamp"
    );
    inst.stop().await;
    db.exec(&format!("DROP USER IF EXISTS '{user}'@'%'")).await;
}

/// An install older than 0.4.0: the rule table was created when `reset_requested` was the
/// engine's own `TINYINT` flag, and `CREATE TABLE IF NOT EXISTS` never changes an existing
/// column. The boot names the `ALTER` that migrates it — one ERROR, once per process, whatever
/// the number of starts — and refuses nothing: the engine runs, and a `0`→`1` flip is a change
/// of the column like any other, so the un-migrated install still requests its reset. The
/// engine still never writes the column: the `1` stands after the finished walk (which is
/// itself the half that reads red on main — main cleared the flag to 0 and logged no ERROR).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_legacy_tinyint_column_is_named_once_and_still_requests() {
    let root = need_db!();
    let db = Db::fresh(&root, "legacy").await;
    db.exec("CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(50))")
        .await;
    db.exec("CREATE TABLE orders (id INT PRIMARY KEY, customer_id INT, status VARCHAR(20), total DECIMAL(10,2))").await;
    db.exec("CREATE TABLE order_tags (order_id INT, tag VARCHAR(20), PRIMARY KEY (order_id, tag))")
        .await;
    // The pre-0.4.0 rule table, verbatim, before the engine (or `tables`) ever sees the schema:
    // `ensure` finds the table standing and creates nothing over it.
    db.exec(
        "CREATE TABLE `lazy_wire_fire_rule` (
  `name` VARCHAR(191) NOT NULL,
  `enabled` TINYINT(1) NOT NULL DEFAULT 1,
  `target` VARCHAR(191) NOT NULL,
  `selects` MEDIUMTEXT NULL,
  `snapshot_keys_sql` MEDIUMTEXT NULL,
  `template` MEDIUMTEXT NOT NULL,
  `fire_per` VARCHAR(8) NOT NULL DEFAULT 'batch',
  `batch_max_keys` INT UNSIGNED NULL,
  `batch_max_bytes` INT UNSIGNED NULL,
  `debounce_ms` INT UNSIGNED NOT NULL DEFAULT 1000,
  `max_delay_ms` INT UNSIGNED NOT NULL DEFAULT 5000,
  `reset_steps` MEDIUMTEXT NULL,
  `reset_requested` TINYINT(1) NOT NULL DEFAULT 0,
  `vars` TEXT NULL,
  PRIMARY KEY (`name`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin",
    )
    .await;
    tables(&db).await;
    let mock = Mock::start().await;
    let ans = answer_log(&mock);
    db.target("hook", "http", &mock.url(), None, "{}").await;
    let steps = json!([{"once": true, "template": "DELETE /leg/cache HTTP/1.1\n\n"}]).to_string();
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, reset_steps, debounce_ms) \
         VALUES ('leg', 'hook', 'POST /leg/bulk HTTP/1.1\n\n{{join keys \",\"}}', ?, 100)",
        (steps,),
    )
    .await;
    db.trigger("leg", "orders", Some("{{new.id}}"), None).await;
    let base = warn_lines(&["still the old TINYINT flag"]).len();
    assert_eq!(
        base, 0,
        "a line of the legacy check was in the log before this test started"
    );

    let inst = Instance::ready(config(&db, &[])).await;
    wait_for(
        Duration::from_secs(20),
        "the first start's reset",
        || async {
            (answered(&ans, "/leg/cache") == 1
                && db
                    .status("leg")
                    .await
                    .is_some_and(|s| s.2.starts_with("done:")))
            .then_some(())
        },
    )
    .await;
    // One ERROR naming the statement the migration is, and the promise that the old shape
    // still works until it is run.
    let line = wait_for(
        Duration::from_secs(20),
        "the ERROR naming the ALTER",
        || async {
            let l = warn_lines(&["still the old TINYINT flag"]);
            (l.len() == base + 1).then(|| l[0].clone())
        },
    )
    .await;
    assert!(
        line.contains("ALTER TABLE") && line.contains("DATETIME(6) NULL"),
        "the ERROR did not name the migration statement: {line}"
    );

    // Un-migrated, it still works: the `0`→`1` flip changes the column's value and is read as
    // the request it now is.
    db.exec("UPDATE lazy_wire_fire_rule SET reset_requested = 1 WHERE name = 'leg'")
        .await;
    wait_for(
        Duration::from_secs(20),
        "the legacy flip to request its reset",
        || async { (answered(&ans, "/leg/cache") == 2).then_some(()) },
    )
    .await;
    let flags: Vec<u8> = db
        .query("SELECT reset_requested FROM lazy_wire_fire_rule WHERE name = 'leg'")
        .await;
    assert_eq!(
        flags,
        vec![1],
        "the engine wrote the operator's flag as it did under the old design"
    );

    // The naming is once per process, not once per start: a second boot of the same legacy
    // install adds no line.
    inst.quiet().await;
    inst.stop().await;
    let inst = Instance::ready(config(&db, &[])).await;
    wait_for(
        Duration::from_secs(20),
        "the second boot to be ready",
        || async { inst.health.is_ready().then_some(()) },
    )
    .await;
    db.exec("INSERT INTO customers VALUES (1, 'ann')").await;
    db.exec("INSERT INTO orders VALUES (7, 1, 'new', 7)").await;
    db.tick().await;
    wait_for(
        Duration::from_secs(20),
        "the second boot to be live",
        || async {
            (fired(&mock.requests(), "/leg/bulk").contains(&"7".to_string())).then_some(())
        },
    )
    .await;
    assert_eq!(
        warn_lines(&["still the old TINYINT flag"]).len(),
        base + 1,
        "the legacy check named its ALTER again on the second start"
    );
    inst.stop().await;
}

/// A rule disabled while one of its reset steps is in flight and enabled again: the removal
/// drops the `RuleState` — the run with it — so the reset the engine was half-way through dies
/// unless the re-add takes it back up. `add_rule`'s carry-over arm reads the saved
/// `reset_state` (`unfinished_reset`), exactly like `choose_start` does after a process
/// restart, and must resume the run here too: step 1 arrives and is ANSWERED a second time (the
/// first-start run had left it behind and died on step 2, whose send the mock never answered),
/// the row names the resumed run as such, and the reset ends done. That the reload really
/// processed the disable — the premise that the re-add is a fresh `add_rule` and not a rule
/// that was never taken away — the answered step of a sentinel rule on a second mock proves.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_re_enabled_rule_resumes_the_reset_it_died_on() {
    let root = need_db!();
    let db = Db::fresh(&root, "disres").await;
    shop(&db).await;
    let mock = Mock::start().await;
    let ans = answer_log(&mock);
    db.target("hook", "http", &mock.url(), None, "{}").await;
    let steps = json!([
        {"once": true, "template": "DELETE /d1cache HTTP/1.1\n\n"},
        {"once": true, "template": "DELETE /d2cache HTTP/1.1\n\n"}
    ])
    .to_string();
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, reset_steps, debounce_ms) \
         VALUES ('disb', 'hook', 'POST /db HTTP/1.1\n\n{{join keys \",\"}}', ?, 100)",
        (steps,),
    )
    .await;
    db.trigger("disb", "orders", Some("{{new.id}}"), None).await;
    // The first-start reset answers step 1 and stands on step 2, unanswered.
    mock.hold_after(1);
    let inst = Instance::ready(config(&db, &[])).await;
    wait_for(
        Duration::from_secs(20),
        "the reset to stand at step 2",
        || async {
            let (_, _, rs, _) = db.status("disb").await?;
            (rs.contains("running: step 2/2") && answered(&ans, "/d1cache") == 1).then_some(())
        },
    )
    .await;
    // THE premise, proven rather than assumed: the row says step 2 is running and this rule's
    // step 2 was answered never in the rule's life — the disable below finds the run mid-step.
    assert_eq!(
        answered(&ans, "/d2cache"),
        0,
        "step 2 had been answered: the reset was not in flight ({})",
        traffic(&mock, &ans)
    );
    db.exec("UPDATE lazy_wire_fire_rule SET enabled = 0 WHERE name = 'disb'")
        .await;
    // That the engine processed the disable before the re-enable, proven: a sentinel rule
    // answers its own first-start step on a mock of its own (this one still holds everything
    // past the answer it owes, so the sentinel cannot come to it).
    let mock2 = Mock::start().await;
    let ans2 = answer_log(&mock2);
    db.target("hook2", "http", &mock2.url(), None, "{}").await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, reset_steps, debounce_ms) \
         VALUES ('disbs', 'hook2', 'POST /s HTTP/1.1\n\n{{join keys \",\"}}', ?, 100)",
        (json!([{"once": true, "template": "DELETE /s-only HTTP/1.1\n\n"}]).to_string(),),
    )
    .await;
    db.trigger("disbs", "orders", Some("{{new.id}}"), None)
        .await;
    wait_for(
        Duration::from_secs(30),
        "the sentinel rule's reset (the reload that took the disable)",
        || async { (answered(&ans2, "/s-only") >= 1).then_some(()) },
    )
    .await;
    // The reset that was in flight dies with the removal — and its frozen send stays frozen:
    // no answer is owed to a dead run, so nothing is healed yet, and the resumed run's own
    // step 1 (which must arrive after the re-enable) is what the mock below holds.
    mock.hold_after(0);
    db.exec("UPDATE lazy_wire_fire_rule SET enabled = 1 WHERE name = 'disb'")
        .await;
    // The re-add must resume what a restart resumes: the row must name the resumed run while
    // its step 1 stands frozen. Polled with the evidence in hand because THIS is the assertion
    // the bug fails — nothing arrives until a process restart.
    let mut mid = None;
    for _ in 0..60 {
        if let Some(r) = db.status("disb").await {
            if (r.2.starts_with("pending:") || r.2.starts_with("running:"))
                && r.2.contains("resumed after the rule was added again")
            {
                mid = Some(r);
                break;
            }
        }
        sleep_ms(500).await;
    }
    let mid = mid.unwrap_or_else(|| {
        panic!(
            "the reset that was in flight when the rule was disabled died with it: re-enabling \
             the rule started no reset (only a process restart resumes the saved one). answers \
             so far {}",
            traffic(&mock, &ans)
        )
    });
    assert_eq!(
        answered(&ans, "/d1cache"),
        1,
        "the resumed run's step 1 had been answered before it was frozen: {mid:?} ({})",
        traffic(&mock, &ans)
    );
    // It runs the whole reset: step 1 answered exactly twice in the rule's life, step 2 at
    // least once.
    mock.heal();
    wait_for(
        Duration::from_secs(30),
        "the resumed reset to finish",
        || async {
            let (_, _, rs, _) = db.status("disb").await?;
            (rs.starts_with("done:")
                && answered(&ans, "/d1cache") == 2
                && answered(&ans, "/d2cache") >= 1)
                .then_some(())
        },
    )
    .await;
    assert_eq!(
        answered(&ans, "/d1cache"),
        2,
        "step 1 ran once at first start and once in the resumed reset ({})",
        traffic(&mock, &ans)
    );
    // And the rule works after its reset came back.
    db.exec("INSERT INTO customers VALUES (1, 'Ann')").await;
    db.exec("INSERT INTO orders VALUES (7, 1, 'new', 7)").await;
    let after = binlog_end(&db).await;
    db.tick().await;
    wait_for(
        Duration::from_secs(20),
        "the rule firing after the resumed reset",
        || async {
            let (f, p, _, _) = db.status("disb").await?;
            (fired(&mock.requests(), "/db").contains(&"7".to_string()) && (f, p) >= after)
                .then_some(())
        },
    )
    .await;
    inst.stop().await;
}

/// A configuration the engine cannot read: `reload_config` fails, the WARN says so, and the
/// retry is the 1 s one and not the 120 s poll — proven by what the engine does with a rule the
/// server only lets it read again later. Revoking SELECT on the rule table alone (table-granular
/// grants, which is the only kind a table `REVOKE` can take away) is what makes the load fail;
/// while it fails, the rules already loaded keep firing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_config_reload_retries_in_one_second() {
    let root = need_db!();
    let db = Db::fresh(&root, "rlretry").await;
    shop(&db).await;
    let mock = Mock::start().await;
    mock.respond(|_| (200, "{}".into()));
    db.target("hook", "http", &mock.url(), None, "{}").await;
    db.exec("INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES ('arl', 'hook', 'POST /ar HTTP/1.1\n\n{{join keys \",\"}}', 100)")
        .await;
    db.trigger("arl", "orders", Some("{{new.id}}"), None).await;

    // The engine account, granted table by table: a database-level grant cannot be carved out
    // by a table REVOKE, so this is what makes revoking one config table bite.
    let user = "lwf_rld";
    let mariadb = {
        let mut c = db.conn().await;
        let v: String = c.query_first("SELECT VERSION()").await.unwrap().unwrap();
        quit(c).await;
        v.contains("MariaDB")
    };
    db.exec(&format!("DROP USER IF EXISTS '{user}'@'%'")).await;
    db.exec(&format!(
        "CREATE USER '{user}'@'%' IDENTIFIED BY 'rld-pw-1'"
    ))
    .await;
    db.exec(&format!(
        "GRANT REPLICATION SLAVE, REPLICATION CLIENT{} ON *.* TO '{user}'@'%'",
        if mariadb { ", BINLOG MONITOR" } else { "" }
    ))
    .await;
    db.exec(&format!(
        "GRANT CREATE ON `{}`.* TO '{user}'@'%'",
        db.schema
    ))
    .await;
    // The fence table is created lazily by the engine, and a table-level GRANT needs the table
    // to exist, so it is made here first with the very DDL `fence::probe` would use.
    db.exec("CREATE TABLE IF NOT EXISTS `lazy_wire_fire_fence` (`id` VARCHAR(64) NOT NULL PRIMARY KEY, `n` BIGINT UNSIGNED NOT NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4")
        .await;
    for t in [
        "lazy_wire_fire_target",
        "lazy_wire_fire_rule",
        "lazy_wire_fire_trigger",
        "lazy_wire_fire_status",
        "lazy_wire_fire_fence",
        "customers",
        "orders",
        "order_tags",
    ] {
        db.exec(&format!(
            "GRANT SELECT, INSERT, UPDATE, DELETE ON `{}`.`{t}` TO '{user}'@'%'",
            db.schema
        ))
        .await;
    }
    let (scheme, rest) = root.split_once("://").unwrap();
    let host = rest.rsplit_once('@').map_or(rest, |(_, h)| h);
    let edb = Db {
        schema: db.schema.clone(),
        dsn: format!(
            "{scheme}://{user}:rld-pw-1@{host}/{}?prefer_socket=false",
            db.schema
        ),
    };
    // The config poll stands at 120 s: only the failure retry can read a config in this test.
    let inst = Instance::ready(config(
        &edb,
        &[
            ("LAZYWF_CONFIG_POLL_MS", "120000"),
            ("LAZYWF_STATUS_MS", "200"),
        ],
    ))
    .await;
    db.exec("INSERT INTO customers VALUES (1, 'Ann')").await;
    db.exec("INSERT INTO orders VALUES (1, 1, 'new', 1)").await;
    wait_for(Duration::from_secs(20), "the baseline key", || async {
        (fired(&mock.requests(), "/ar").contains(&"1".to_string())).then_some(())
    })
    .await;
    inst.quiet().await;

    // Break: the rule table can no longer be read.
    db.exec(&format!(
        "REVOKE SELECT ON `{}`.`lazy_wire_fire_rule` FROM '{user}'@'%'",
        db.schema
    ))
    .await;
    // The engine's own account names itself in the refusal, which is what makes these lines this
    // test's: no other test creates `lwf_rld`, and no other reason but the refusal is accepted.
    let w0 = warn_lines(&["reloading the configuration", "retrying", user, "denied"]).len();
    let t0 = std::time::Instant::now();
    // A rule added now stays invisible: the load fails before any rule is read.
    db.exec("INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES ('blr', 'hook', 'POST /br HTTP/1.1\n\n{{join keys \",\"}}', 50)")
        .await;
    db.trigger("blr", "orders", Some("{{new.id}}"), None).await;
    db.exec("INSERT INTO orders VALUES (2, 1, 'new', 2)").await;
    // The rules it already has keep firing (the failed load changes nothing), and it retries at
    // its own 1 s pace, not at the 120 s poll: several attempts within seconds.
    wait_for(Duration::from_secs(30), "the reload retries", || async {
        (warn_lines(&["reloading the configuration", "retrying", user, "denied"]).len() >= w0 + 3)
            .then_some(())
    })
    .await;
    let retrying = t0.elapsed();
    assert!(
        retrying < Duration::from_secs(30),
        "three reload attempts took {retrying:?} with the poll at 120 s: this is not the 1 s retry"
    );
    assert!(
        fired(&mock.requests(), "/ar").contains(&"2".to_string()),
        "the rules already loaded stopped firing while the configuration could not be read"
    );
    assert!(
        !fired(&mock.requests(), "/br").contains(&"2".to_string()),
        "the rule the engine could not read fired anyway: {:?}",
        mock.requests()
    );
    assert!(
        inst.health.is_ready(),
        "the engine died on the failed reload"
    );

    // Restore: the next 1 s retry reads it, and the rule that appeared while the table was
    // closed to the engine now fires — which the 120 s poll could not have done in this time.
    db.exec(&format!(
        "GRANT SELECT ON `{}`.`lazy_wire_fire_rule` TO '{user}'@'%'",
        db.schema
    ))
    .await;
    let granted = std::time::Instant::now();
    wait_for(
        Duration::from_secs(30),
        "the closed rule to be read",
        || async { db.status("blr").await.map(|_| ()) },
    )
    .await;
    let seen = granted.elapsed();
    assert!(
        seen < Duration::from_secs(30),
        "the rule appeared only after {seen:?} with the poll at 120 s: this is not the 1 s retry"
    );
    db.exec("INSERT INTO orders VALUES (3, 1, 'new', 3)").await;
    let after = binlog_end(&db).await;
    db.tick().await;
    wait_for(
        Duration::from_secs(20),
        "the rule read after the restore",
        || async {
            let (af, ap, _, _) = db.status("blr").await?;
            (fired(&mock.requests(), "/br").contains(&"3".to_string()) && (af, ap) >= after)
                .then_some(())
        },
    )
    .await;
    assert!(
        !fired(&mock.requests(), "/br").contains(&"2".to_string()),
        "the key that passed while the rule was unreadable was replayed by a rewind: {:?}",
        mock.requests()
    );
    inst.stop().await;
    db.exec(&format!("DROP USER IF EXISTS '{user}'@'%'")).await;
}

// --------------------------------------------------------------------------- binlog continuity at restart
//
// The regions here are the ones the engine runs when the binlog it stored a position in is not
// the binlog it is being asked to read: `choose_start` (src/engine.rs:1139), `lose_continuity`
// and `start_reset` (1227, 1240), and the resume of unfinished resets (1206-1220). What they all
// read is `lazy_wire_fire_status` — the positions, the server identity and the per-rule reset
// state the engine wrote on its last shutdown — so a test that stops the engine and edits its own
// rows reaches the same arms a purged binlog or a promoted server would, without deleting a file
// from the server every worker of this repo shares. That is a deliberate limit and it is stated
// where it belongs: these tests prove what the engine *does* with a position it cannot honour.
// They do not prove the server ever reports one gone — that is the source layer's
// `is_missing_binlog` (`src/source/mod.rs:714`), reachable only by deleting a binlog file, which
// on a shared server is barred; the chaos design proposed separately (PR-6) gives it a container of
// its own instead.

/// The `host:port` a root DSN points at, as the chaos harness reads it (`tests/chaos.rs:43`).
fn server_host(root: &str) -> String {
    let (_, rest) = root.split_once("://").expect("dsn scheme");
    rest.rsplit_once('@').map_or(rest, |(_, h)| h).to_string()
}

/// The same schema reached through a proxy: credentials kept, host:port replaced
/// (`tests/chaos.rs:49`).
fn via(root: &str, proxy: std::net::SocketAddr, schema: &str) -> String {
    let (scheme, rest) = root.split_once("://").expect("dsn scheme");
    let creds = rest.rsplit_once('@').map_or("", |(c, _)| c);
    format!("{scheme}://{creds}@{proxy}/{schema}?prefer_socket=false")
}

/// Whether the status table has the column, as the server itself answers (`information_schema`, the
/// same question `model::ensure` asks before it considers the `ALTER`). A test that claims the tool
/// never named a column it does not have proves it by that column still being absent afterwards:
/// a statement that had named it would have failed the flush it was in, and a startup `ALTER` that
/// had run would have made it exist.
async fn cursor_column_exists(db: &Db) -> bool {
    let mut c = db.conn().await;
    let found: Option<String> = c
        .query_first(
            "SELECT COLUMN_NAME FROM information_schema.COLUMNS \
             WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'lazy_wire_fire_status' \
               AND COLUMN_NAME = 'binlog_cursor'",
        )
        .await
        .unwrap();
    quit(c).await;
    found.is_some()
}

/// The server's own identity, the way the engine reads it (`SELECT CAST(@@server_uuid AS CHAR)`,
/// or the id pair on MariaDB): a test that forges a saved identity has to know what a real one is
/// before it can tell the two apart in a WARN.
async fn real_identity(db: &Db) -> String {
    let mut c = db.conn().await;
    let mariadb: String = c
        .query_first("SELECT VERSION()")
        .await
        .unwrap()
        .unwrap_or_default();
    let q = if mariadb.contains("MariaDB") {
        "SELECT CAST(CONCAT(@@server_id, ':', @@gtid_domain_id) AS CHAR)"
    } else {
        "SELECT CAST(@@server_uuid AS CHAR)"
    };
    let v: Option<String> = c.query_first(q).await.unwrap();
    quit(c).await;
    v.unwrap_or_default()
}

/// A rule with `reset_steps` and one without, both watching `shop`'s tables and both sending to
/// the mock: the two ways a loss of continuity is handled. The step's path is its own, so an
/// answered `/reset-<rule>` is the step and nothing else (see [`answer_log`]).
async fn pair_of_rules(db: &Db, mock: &Mock, with_steps: &str, without_steps: &str) {
    db.target("hook", "http", &mock.url(), None, "{}").await;
    let steps =
        json!([{"once": true, "template": format!("PURGE /reset-{with_steps} HTTP/1.1\n\n")}])
            .to_string();
    db.exec_params(
        &format!(
            "INSERT INTO lazy_wire_fire_rule (name, target, template, reset_steps, debounce_ms) \
             VALUES ('{with_steps}', 'hook', 'POST /{with_steps} HTTP/1.1\n\n{{{{join keys \",\"}}}}', ?, 50)"
        ),
        (steps,),
    )
    .await;
    db.trigger(with_steps, "orders", Some("{{new.id}}"), None)
        .await;
    db.exec(&format!(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) \
         VALUES ('{without_steps}', 'hook', 'POST /{without_steps} HTTP/1.1\n\n{{{{join keys \",\"}}}}', 50)"
    ))
    .await;
    db.trigger(without_steps, "customers", Some("{{new.id}}"), None)
        .await;
}

/// The engine wrote a position into a file the server no longer lists. At start the rule cannot
/// resume from it, so the rule with `reset_steps` re-reads its table from scratch and the rule
/// without them says out loud that what happened in between is not covered
/// (`choose_start`'s `lost` list, `lose_continuity`'s two arms).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_saved_position_the_binlog_no_longer_has_resets_the_rule() {
    let root = need_db!();
    let db = Db::fresh(&root, "gonepos").await;
    shop(&db).await;
    let mock = Mock::start().await;
    pair_of_rules(&db, &mock, "goneo", "gonec").await;
    let log = answer_log(&mock);

    let inst = Instance::ready(config(&db, &[])).await;
    db.exec("INSERT INTO customers VALUES (1, 'ann')").await;
    db.exec("INSERT INTO orders VALUES (1, 1, 'new', 1)").await;
    wait_for(
        Duration::from_secs(20),
        "both rules before the restart",
        || async {
            (answered(&log, "/reset-goneo") >= 1
                && fired(&mock.requests(), "/goneo") == ["1"]
                && fired(&mock.requests(), "/gonec") == ["1"])
            .then_some(())
        },
    )
    .await;
    inst.quiet().await;
    let reset_base = answered(&log, "/reset-goneo");
    inst.stop().await;

    // A file name this server cannot have. The instance's own row keeps a position the server
    // does have, so it is these two rules that lost theirs and not the run as a whole.
    let gone = "lwf-gone-binlog.000001";
    db.exec(&format!(
        "UPDATE lazy_wire_fire_status SET binlog_file = '{gone}', binlog_pos = 4 \
         WHERE rule IN ('goneo','gonec')"
    ))
    .await;
    let base = warn_baselines(&["rule=gonec"], &["no longer available"]);
    // The row read below has to be one the *new* engine wrote: the row the old run left behind
    // said `none` (the rule had never lost anything), and reading that would prove nothing.
    // `persist` writes every row on the run's first tick (nothing is held to compare against)
    // and thereafter whenever what a row carries moves, so polling for a newer row settles.
    let after = server_now(&db).await;

    let inst = Instance::ready(config(&db, &[])).await;
    // The rule that can cover the gap does: its step is answered again, after the restart.
    wait_for(
        Duration::from_secs(25),
        "the reset of goneo after the restart",
        || async { (answered(&log, "/reset-goneo") > reset_base).then_some(()) },
    )
    .await;
    // The rule that cannot says why, and names the position it lost.
    let lost = wait_for(
        Duration::from_secs(25),
        "the continuity WARN of gonec",
        || async { warn_grew(&["rule=gonec"], &["no longer available"], &base) },
    )
    .await;
    assert!(
        lost.contains(gone) && lost.contains("no reset_steps"),
        "the WARN names neither the lost position nor what is uncovered: {lost}"
    );
    let recorded = wait_for(
        Duration::from_secs(60),
        "gonec's status row to record the loss",
        || async {
            status_row(&db, "gonec", &after)
                .await
                .map(|(_, _, s, _)| s)
                .filter(|s| s.starts_with("missing:"))
        },
    )
    .await;
    assert!(
        recorded.contains("no longer available"),
        "the rule without reset_steps did not record which position is gone: {recorded}"
    );

    // The stream itself went on from the instance's position, not from the forged one: a key
    // written now reaches both rules.
    db.exec("INSERT INTO orders VALUES (2, 1, 'new', 2)").await;
    db.exec("INSERT INTO customers VALUES (2, 'bob')").await;
    wait_for(
        Duration::from_secs(20),
        "both rules after the restart",
        || async {
            let r = mock.requests();
            (fired(&r, "/goneo").contains(&"2".to_string())
                && fired(&r, "/gonec").contains(&"2".to_string()))
            .then_some(())
        },
    )
    .await;
    inst.stop().await;
}

/// The saved server identity is not this server's: continuity is gone for every rule, the engine
/// starts from the current position rather than the saved one, and what the two disagreed about
/// is covered by the reset steps — or explicitly not covered, for the rule that has none.
///
/// The identity column is the engine's own writing, and the test reads it back before forging it,
/// so the comparison is not between two values nothing ever set.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_saved_server_identity_that_is_not_this_server_starts_from_now() {
    let root = need_db!();
    let db = Db::fresh(&root, "idchange").await;
    shop(&db).await;
    let mock = Mock::start().await;
    pair_of_rules(&db, &mock, "ideto", "idetc").await;
    let log = answer_log(&mock);

    let inst = Instance::ready(config(&db, &[])).await;
    db.exec("INSERT INTO customers VALUES (1, 'ann')").await;
    db.exec("INSERT INTO orders VALUES (1, 1, 'new', 1)").await;
    wait_for(
        Duration::from_secs(20),
        "both rules before the restart",
        || async {
            (answered(&log, "/reset-ideto") >= 1
                && fired(&mock.requests(), "/ideto") == ["1"]
                && fired(&mock.requests(), "/idetc") == ["1"])
            .then_some(())
        },
    )
    .await;
    inst.quiet().await;
    let reset_base = answered(&log, "/reset-ideto");
    let real = real_identity(&db).await;
    let saved = wait_for(
        Duration::from_secs(20),
        "the instance row to carry this server's identity",
        || async {
            let s = star_column(&db, "server_identity").await;
            (!s.is_empty()).then_some(s)
        },
    )
    .await;
    assert_eq!(
        saved, real,
        "the engine saved an identity that is not the server's"
    );
    inst.stop().await;

    // Rows written while the engine is down, one per table so that both rules have something the
    // binlog holds from before the engine started: they sit behind the saved position, and the
    // point of this test is that the engine does not read them.
    db.exec("INSERT INTO orders VALUES (9, 1, 'new', 9)").await;
    db.exec("INSERT INTO customers VALUES (9, 'dan')").await;
    let other = "00000000-0000-0000-0000-00000000dead";
    // The consumed set is cleared beside the identity: this test is the case where the new server
    // has NOTHING to be verified against, which is the case that must go on starting from now
    // exactly as it did before the set existed. The covered case — the same server under a new
    // identity, set and all — is `a_covered_new_identity_resumes_by_gtid_and_no_rule_rebuilds`.
    db.exec(&format!(
        "UPDATE lazy_wire_fire_status SET server_identity = '{other}', binlog_cursor = NULL \
         WHERE rule = '*'"
    ))
    .await;
    let base = warn_baselines(&["rule=idetc"], &["the server changed"]);
    // Same reason as in the test above: the row that must say `missing:` is one the new engine
    // wrote, not the row the first run left behind.
    let after = server_now(&db).await;

    let inst = Instance::ready(config(&db, &[])).await;
    let lost = wait_for(
        Duration::from_secs(25),
        "the continuity WARN of idetc",
        || async { warn_grew(&["rule=idetc"], &["the server changed"], &base) },
    )
    .await;
    assert!(
        lost.contains(other) && lost.contains(&real),
        "the WARN does not name both identities (saved {other}, this server {real}): {lost}"
    );
    wait_for(
        Duration::from_secs(25),
        "the reset of ideto after the restart",
        || async { (answered(&log, "/reset-ideto") > reset_base).then_some(()) },
    )
    .await;
    let recorded = wait_for(
        Duration::from_secs(60),
        "idetc's status row to record the loss",
        || async {
            status_row(&db, "idetc", &after)
                .await
                .map(|(_, _, s, _)| s)
                .filter(|s| s.starts_with("missing: the server changed"))
        },
    )
    .await;
    assert!(
        recorded.contains(other) && recorded.contains(&real),
        "the row does not name both identities (saved {other}, this server {real}): {recorded}"
    );

    // From the current position means from now: what the engine missed while it was down is not
    // replayed, and what is written now is delivered. Asked of each rule separately, because the
    // two are handled by different arms — `ideto` re-read its table, `idetc` recorded `missing:` —
    // and one wait over both says only that something went quiet. Written out rather than through
    // `wait_for` so the timeout can ask the server and the engine where they each are: which of the
    // two rules stopped delivering, and whether the stream moved, is the difference between a test
    // bug and a product bug, and it cannot be recovered afterwards.
    // One row in each of the two tables, because that is where the two rules live: `pair_of_rules`
    // triggers `ideto` on `orders` and `idetc` on `customers`, so asking both for key 10 after a
    // write to one of them would be asking `idetc` for a row the binlog never held.
    db.exec("INSERT INTO orders VALUES (10, 1, 'new', 10)")
        .await;
    db.exec("INSERT INTO customers VALUES (10, 'kim')").await;
    for path in ["/ideto", "/idetc"] {
        let until = std::time::Instant::now() + deadline(Duration::from_secs(20));
        loop {
            if fired(&mock.requests(), path).contains(&"10".to_string()) {
                break;
            }
            if std::time::Instant::now() > until {
                panic!(
                    "no key 10 on {path} after 20s: the mock saw {seen}; the engine is \
                     ready={ready} and reports {report}; {rows}",
                    seen = traffic(&mock, &log),
                    ready = inst.health.is_ready(),
                    report = inst.health.status(),
                    rows = status_dump(&db).await,
                );
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    let r = mock.requests();
    for path in ["/ideto", "/idetc"] {
        assert!(
            !fired(&r, path).contains(&"9".to_string()),
            "{path} replayed what the binlog held from before the engine started: {r:?}"
        );
    }
    inst.stop().await;
}

/// The GTID set of a flavor this server has never heard of, in that flavor's own grammar, with the
/// source id a refusal has to name: the not-covered half of the resume tests. A cursor the server
/// cannot parse at all would also be refused, and for a different reason — what is being asked here
/// is that the server's OWN answer says it never executed these transactions.
async fn foreign_set(db: &Db) -> (String, String) {
    let mut c = db.conn().await;
    let version: String = c
        .query_first("SELECT VERSION()")
        .await
        .unwrap()
        .unwrap_or_default();
    quit(c).await;
    if version.contains("MariaDB") {
        ("9-999999-1-5".to_string(), "9-999999".to_string())
    } else {
        (
            "00000000-0000-0000-0000-00000000ffff:1-5".to_string(),
            "00000000-0000-0000-0000-00000000ffff".to_string(),
        )
    }
}

/// The source ids a set text names: what a transaction number belongs to, `uuid` on MySQL/Percona
/// (`uuid:1-5`) and `domain-server` on MariaDB (`7-3-15`). Deliberately ignorant of the numbers,
/// which is what makes it safe to ask of two texts read moments apart.
fn set_sources(text: &str) -> std::collections::BTreeSet<String> {
    text.split(',')
        .map(|item| item.trim())
        .filter(|item| !item.is_empty())
        .map(|item| match item.split_once(':') {
            // MariaDB's list has no colon: the domain and the server id are its first two fields.
            Some((src, _)) => src.to_string(),
            None => item.split('-').take(2).collect::<Vec<_>>().join("-"),
        })
        .collect()
}

/// After the stop of the run that was to persist the consumed set, the row must still carry it:
/// that is the precondition the next start's resume by GTID reads, the instance is down (no one
/// writes this schema's rows now), and the forced save at shutdown had the last chance to leave
/// it there. Failing here names the product defect rather than working around it: the shutdown
/// save carries a set only at a settled boundary (`resume == settled && !in_txn`), the shutdown
/// check breaks the stream loop WITHOUT clearing a half-read transaction, and a save off that
/// boundary rewrites the cursor with what the run STARTED with — the kept cursor in `self.saved`
/// only ever saw the run's startup read, because a successful save records the position but never
/// the cursor it wrote. A run that learned the set during its own run (a first run, or the run
/// right after the column's arrival) therefore leaves nothing, and the next start cannot resume
/// by GTID at all: it rebuilds every rule, the avoidable reset the owner forbids.
async fn ensure_persisted_set(db: &Db) {
    let t = star_column(db, "binlog_cursor").await;
    assert!(
        t.contains("[g=") && !cursor_set(&t).is_empty(),
        "the stopped instance left no consumed set on its row (cursor reads {t:?}) although the \
         run saved one while it was up: the forced shutdown save ran off the settled boundary \
         (the shutdown check breaks the stream loop without clearing `in_txn`), and an inexact \
         save rewrites the cursor from the run's START value, which a successful save never \
         updates — the kept cursor is not kept alongside the kept position"
    );
}

/// The resume this plan exists for: the instance's saved position was written by another server —
/// a promoted replica, a restored backup, a container that came back with a new uuid — and this
/// server's own words say it holds every transaction the instance consumed. Then the rules keep
/// their continuity: no reset steps, no `missing:` row, and the transactions the instance missed
/// while it was down are read, not skipped.
///
/// The forged identity is the engine's own column, read back first (`real_identity`), so the
/// comparison is between two values something actually set; everything else about the run is what
/// the tool does by itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_covered_new_identity_resumes_by_gtid_and_no_rule_rebuilds() {
    let root = need_db!();
    let db = Db::fresh(&root, "gtidkeep").await;
    if !gtid_resume_available(&root).await {
        return; // printed by the helper: nothing to cover without GTIDs
    }
    shop(&db).await;
    let mock = Mock::start().await;
    pair_of_rules(&db, &mock, "gto", "gtc").await;
    let log = answer_log(&mock);
    // Everything the two rules' rows say before the forged restart, for the assertions afterwards
    // to compare against: a resume must leave these as they were.
    let t_first = server_now(&db).await;

    let inst = Instance::ready(config(&db, &[])).await;
    db.exec("INSERT INTO customers VALUES (1, 'ann')").await;
    db.exec("INSERT INTO orders VALUES (1, 1, 'new', 1)").await;
    wait_for(
        Duration::from_secs(20),
        "both rules before the restart",
        || async {
            (answered(&log, "/reset-gto") >= 1
                && fired(&mock.requests(), "/gto") == ["1"]
                && fired(&mock.requests(), "/gtc") == ["1"])
            .then_some(())
        },
    )
    .await;
    inst.quiet().await;
    // What the rule with no `reset_steps` says it lost BEFORE anything here forges an identity: the
    // first start's own record, which the resume below has no reason to rewrite.
    let lost_before = wait_for(
        Duration::from_secs(25),
        "gtc's row from the first start",
        || async { status_row(&db, "gtc", &t_first).await.map(|r| r.2) },
    )
    .await;
    // The instance row's cursor is the whole resume: the position AND the set of what was consumed
    // at it, and `/status` shows an operator the same set. Both are read here, and what is asserted
    // is what holds while the instance is LIVE: each names a set of this server's transactions, for
    // the same source ids. Exact text equality is NOT asserted, and cannot be: the row carries the
    // pair the last save believed together and the status shows the set as it stands NOW, and the
    // set can stand above the row's position while the engine works — its writes to
    // `lazy_wire_fire_status` are transactions on this server, and every committed number, the
    // engine's own included, joins the consumed set when the stream reads it back. (An idle
    // instance writes no such row at all — the rest test freezes its rows.) That the two come
    // from ONE rendering (`Consumed::text`, the row through the cursor
    // text and `/status` through the same string) is `saved_status_carries_the_same_text`'s claim,
    // made where a server cannot move underneath it.
    let (saved, shown) = wait_for(
        Duration::from_secs(25),
        "the instance row to carry a consumed set and /status to show one of the same sources",
        || async {
            let t = star_column(&db, "binlog_cursor").await;
            let set = cursor_set(&t);
            if set.is_empty() {
                return None;
            }
            let s = inst.health.status();
            let live = s["gtid"].as_str().unwrap_or_default().to_string();
            (!live.is_empty() && set_sources(&live) == set_sources(&set)).then_some((t, s))
        },
    )
    .await;
    assert!(
        saved.contains("[g=") && !cursor_set(&saved).is_empty(),
        "the cursor carries no consumed set: {saved}"
    );
    assert_ne!(
        shown["position"],
        serde_json::Value::Null,
        "an ordinary start on its own server names the position its set stands at: {shown}"
    );
    let real = real_identity(&db).await;
    let reset_base = answered(&log, "/reset-gto");
    inst.stop().await;
    // The resume below reads the set off the row, and this run started without one: its forced
    // shutdown save is the last thing that can leave the set there — check it did, and name the
    // wipe if it did not (see [`ensure_persisted_set`]).
    ensure_persisted_set(&db).await;

    // Rows written while the engine is down. A resume by GTID READS them — the dump starts after
    // the set, and a key the instance never read is a key the rules must still be told about. This
    // is the opposite of the `starts_from_now` tests, and the difference is the set.
    db.exec("INSERT INTO orders VALUES (9, 1, 'new', 9)").await;
    db.exec("INSERT INTO customers VALUES (9, 'dan')").await;
    let other = "00000000-0000-0000-0000-00000000dead";
    db.exec(&format!(
        "UPDATE lazy_wire_fire_status SET server_identity = '{other}' WHERE rule = '*'"
    ))
    .await;
    let after = server_now(&db).await;
    let base = warn_baselines(
        &[&db.schema],
        &["the server changed", "cannot resume by GTID"],
    );

    let inst = Instance::ready(config(&db, &[])).await;
    for path in ["/gto", "/gtc"] {
        let until = std::time::Instant::now() + deadline(Duration::from_secs(30));
        loop {
            if fired(&mock.requests(), path).contains(&"9".to_string()) {
                break;
            }
            if std::time::Instant::now() > until {
                panic!(
                    "no key 9 on {path} after 30s: a resume on the consumed set reads what the \
                     binlog held while the engine was down. The mock saw {seen}; the engine is \
                     ready={ready} and reports {report}; {rows}",
                    seen = traffic(&mock, &log),
                    ready = inst.health.is_ready(),
                    report = inst.health.status(),
                    rows = status_dump(&db).await,
                );
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    // Nothing was lost, so nothing is rebuilt: the rule with `reset_steps` never ran them, and the
    // rule without them never recorded a loss.
    assert_eq!(
        answered(&log, "/reset-gto"),
        reset_base,
        "a rule ran its reset steps after a resume the set covered: {}",
        traffic(&mock, &log)
    );
    assert!(
        warn_grew(
            &[&db.schema],
            &["the server changed", "cannot resume by GTID"],
            &base
        )
        .is_none(),
        "the engine said it lost something it did not lose: {}",
        status_dump(&db).await
    );
    let row = wait_for(
        Duration::from_secs(30),
        "gtc's row to be written after the restart",
        || async { status_row(&db, "gtc", &after).await },
    )
    .await;
    // The rule's `missing:` text is the FIRST start's own record, and the resume leaves history
    // alone. What it must not do is record a loss of its own: a rule whose continuity the set
    // preserved would otherwise say "the server changed" and be rebuilt at the next restart for a
    // gap that never happened.
    assert!(
        !row.2.contains("the server changed"),
        "the rule recorded a loss the resume did not cause: {row:?} (it carried {lost_before:?} \
         before the forged restart)"
    );
    assert_eq!(
        row.2, lost_before,
        "the resume changed what the rule says it lost"
    );
    // The new identity is adopted, with the set that proved it: the next restart compares against
    // this server, not the one that is gone.
    let adopted = wait_for(
        Duration::from_secs(25),
        "the instance row to carry this server's identity",
        || async {
            let s = star_column(&db, "server_identity").await;
            (s == real).then_some(s)
        },
    )
    .await;
    assert_eq!(adopted, real);
    assert!(
        !star_column(&db, "binlog_cursor").await.is_empty(),
        "the resume lost the set the next resume needs"
    );
    // And it is still a live stream: a key written now reaches both rules.
    db.exec("INSERT INTO orders VALUES (10, 1, 'new', 10)")
        .await;
    db.exec("INSERT INTO customers VALUES (10, 'kim')").await;
    wait_for(
        Duration::from_secs(25),
        "both rules after the resume",
        || async {
            let r = mock.requests();
            (fired(&r, "/gto").contains(&"10".to_string())
                && fired(&r, "/gtc").contains(&"10".to_string()))
            .then_some(())
        },
    )
    .await;
    inst.stop().await;
}

/// The same forged identity, with a set this server has never executed: the answer is exactly what
/// these builds did before the set existed — every rule loses continuity, the rule with reset steps
/// re-reads its table, the rule without them says so, and what the binlog held while the engine was
/// down is not replayed. The refusal is the product, and it is the reason the covered case above
/// can be trusted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_identity_that_does_not_cover_the_set_rebuilds_every_rule() {
    let root = need_db!();
    let db = Db::fresh(&root, "gtidmiss").await;
    if !gtid_resume_available(&root).await {
        return; // printed by the helper: nothing to cover without GTIDs
    }
    shop(&db).await;
    let mock = Mock::start().await;
    pair_of_rules(&db, &mock, "mto", "mtc").await;
    let log = answer_log(&mock);

    let inst = Instance::ready(config(&db, &[])).await;
    db.exec("INSERT INTO customers VALUES (1, 'ann')").await;
    db.exec("INSERT INTO orders VALUES (1, 1, 'new', 1)").await;
    wait_for(
        Duration::from_secs(20),
        "both rules before the restart",
        || async {
            (answered(&log, "/reset-mto") >= 1
                && fired(&mock.requests(), "/mto") == ["1"]
                && fired(&mock.requests(), "/mtc") == ["1"])
            .then_some(())
        },
    )
    .await;
    inst.quiet().await;
    // Non-emptiness of this column already means a proven set (only that is ever written), but
    // the wait asks for the bracket outright: this is the precondition the forged start below is
    // refused against, and it must be waited for, not assumed, before the stop that persists it.
    let saved = wait_for_saved_set(&db, "the instance row to carry a consumed GTID set").await;
    let real = real_identity(&db).await;
    let reset_base = answered(&log, "/reset-mto");
    inst.stop().await;

    db.exec("INSERT INTO orders VALUES (9, 1, 'new', 9)").await;
    db.exec("INSERT INTO customers VALUES (9, 'dan')").await;
    let other = "00000000-0000-0000-0000-00000000dead";
    let (set, id) = foreign_set(&db).await;
    assert!(
        saved.contains("[g=") && !cursor_set(&saved).is_empty() && !saved.contains(&id),
        "the row carried no set of its own to be replaced by the foreign one: {saved}"
    );
    db.exec(&format!(
        "UPDATE lazy_wire_fire_status SET server_identity = '{other}', \
         binlog_cursor = 'binlog.000001:4[g={set}]' WHERE rule = '*'"
    ))
    .await;
    let after = server_now(&db).await;
    let base = warn_baselines(&[&db.schema], &["cannot resume by GTID"]);

    let inst = Instance::ready(config(&db, &[])).await;
    let refused = wait_for(
        Duration::from_secs(30),
        "the refusal to resume by GTID",
        || async { warn_grew(&[&db.schema], &["cannot resume by GTID"], &base) },
    )
    .await;
    assert!(
        refused.contains(&id),
        "the refusal does not name the set this server never executed ({set}): {refused}"
    );
    // Today's behavior, in both its arms.
    wait_for(
        Duration::from_secs(30),
        "the reset of mto after the restart",
        || async { (answered(&log, "/reset-mto") > reset_base).then_some(()) },
    )
    .await;
    let recorded = wait_for(
        Duration::from_secs(60),
        "mtc's status row to record the loss",
        || async {
            status_row(&db, "mtc", &after)
                .await
                .map(|(_, _, s, _)| s)
                .filter(|s| s.starts_with("missing: the server changed"))
        },
    )
    .await;
    assert!(
        recorded.contains(other) && recorded.contains(&real),
        "the row does not name both identities (saved {other}, this server {real}): {recorded}"
    );
    // From the current position: what the engine missed while it was down is not replayed.
    db.exec("INSERT INTO orders VALUES (10, 1, 'new', 10)")
        .await;
    db.exec("INSERT INTO customers VALUES (10, 'kim')").await;
    for path in ["/mto", "/mtc"] {
        wait_for(
            Duration::from_secs(25),
            "the row written after the restart",
            || async {
                fired(&mock.requests(), path)
                    .contains(&"10".to_string())
                    .then_some(())
            },
        )
        .await;
    }
    let r = mock.requests();
    for path in ["/mto", "/mtc"] {
        assert!(
            !fired(&r, path).contains(&"9".to_string()),
            "{path} replayed what the binlog held from before the engine started: {r:?}"
        );
    }
    inst.stop().await;
}

/// Covered is not enough: the set is the set of the instance position only if every rule was AT
/// that position when it was saved. One rule dragged below it (a reset still running, a rule that
/// never caught up) makes the set a claim about work the rules have not done, so the resume is
/// refused and every rule rebuilds as it did before.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rule_behind_the_instance_position_is_not_resumed_by_gtid() {
    let root = need_db!();
    let db = Db::fresh(&root, "gtidbehind").await;
    if !gtid_resume_available(&root).await {
        return; // printed by the helper: nothing to cover without GTIDs
    }
    shop(&db).await;
    let mock = Mock::start().await;
    pair_of_rules(&db, &mock, "bto", "btc").await;
    let log = answer_log(&mock);

    let inst = Instance::ready(config(&db, &[])).await;
    db.exec("INSERT INTO customers VALUES (1, 'ann')").await;
    db.exec("INSERT INTO orders VALUES (1, 1, 'new', 1)").await;
    wait_for(
        Duration::from_secs(20),
        "both rules before the restart",
        || async {
            (answered(&log, "/reset-bto") >= 1
                && fired(&mock.requests(), "/bto") == ["1"]
                && fired(&mock.requests(), "/btc") == ["1"])
            .then_some(())
        },
    )
    .await;
    inst.quiet().await;
    // The set is what the refused resume is refused AGAINST: with an empty cursor the refusal
    // comes from the no-set branch and never asks whether a rule is behind, so this exact text
    // needs the bracket waited for, not the column merely non-empty.
    let saved = wait_for_saved_set(&db, "the instance row to carry a consumed GTID set").await;
    let reset_base = answered(&log, "/reset-bto");
    inst.stop().await;
    // And the stop must LEAVE it on the row: this run started without a set to keep, so a
    // shutdown save that missed its settled boundary would erase it and the refusal below would
    // name nothing (see [`ensure_persisted_set`]).
    ensure_persisted_set(&db).await;

    let other = "00000000-0000-0000-0000-00000000dead";
    db.exec(&format!(
        "UPDATE lazy_wire_fire_status SET server_identity = '{other}' WHERE rule = '*'"
    ))
    .await;
    // The set is the covered one this server saved; only the rule's own position disagrees with it.
    assert!(
        !cursor_set(&saved).is_empty(),
        "no set to be covered: {saved}"
    );
    db.exec("UPDATE lazy_wire_fire_status SET binlog_pos = 1 WHERE rule = 'btc'")
        .await;
    let base = warn_baselines(&[&db.schema], &["cannot resume by GTID"]);

    let inst = Instance::ready(config(&db, &[])).await;
    let refused = wait_for(
        Duration::from_secs(30),
        "the refusal to resume with a rule behind",
        || async { warn_grew(&[&db.schema], &["cannot resume by GTID"], &base) },
    )
    .await;
    assert!(
        refused.contains("behind") && refused.contains("btc"),
        "the refusal does not name the rule that was behind: {refused}"
    );
    wait_for(
        Duration::from_secs(30),
        "the reset of bto after the refused resume",
        || async { (answered(&log, "/reset-bto") > reset_base).then_some(()) },
    )
    .await;
    inst.stop().await;
}

/// The shape the CI flake of #254 was a symptom of: a run saves its consumed set, and the STOP
/// that follows takes it back off the row. The stop is made to land mid-transaction — a rule
/// that lags (its action is stuck against a target that answers nothing) holds the engine's
/// boundary at its key while a gigabyte-scale transaction is mid-read — and the
/// save at shutdown, `persist(true)`, then cannot vouch for a set at the position it writes
/// (`in_txn` says the stream stands inside a transaction the boundary never reached; the reconnect
/// path that would clear it is on the other side of the `break`), so the save keeps `self.saved`
/// instead: the position of the last saved pair and — this is the defect — the CURSOR of the run's
/// STARTUP read, not of its last saved pair, because a successful save records the position and
/// never the cursor it wrote. For the run that first learned the set (this one starts with none),
/// the kept cursor is nothing, and the row that carried a set now carries none.
///
/// The wait past the last save is what keeps the lagging rules' pins and the boundary frozen
/// through to the stop: while the stream stands in a transaction `next_wakeup` offers no
/// persist tick at all, so the forced shutdown save is the next write there is — and a forced
/// save rewrites the instance row whatever moved, which is where the set disappears on main.
/// Red without the kept-cursor fix in `persist`, green with it.
///
/// The last stage is what the wiped row costs: with the set gone the next start cannot resume by
/// GTID, and a key written while the instance was down is never told to the rules.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_mid_transaction_keeps_the_saved_set_on_the_row() {
    let root = need_db!();
    let db = Db::fresh(&root, "gtidstop").await;
    if !gtid_resume_available(&root).await {
        return; // printed by the helper: nothing to save without GTIDs
    }
    shop(&db).await;
    // Filler lives in a table NO rule reads, so the big transaction moves the stream without
    // moving any rule: its rows decode to nothing and hold no lane.
    db.exec("CREATE TABLE bulk_load (id INT PRIMARY KEY, blob_col BLOB)")
        .await;
    let mock = Mock::start().await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    // A target that answers nothing: connect succeeds (the backlog holds it), no response ever
    // comes, and the action stays in flight until the target's own timeout — longer than the
    // whole test, so the lagging rule's flushes are in flight (or re-pinned for a retry, which
    // pins the rule's position just the same) at the forced shutdown save.
    let blackhole = std::net::TcpListener::bind("127.0.0.1:0").expect("a free port to stall into");
    db.target(
        "stall",
        "http",
        &format!("http://{}", blackhole.local_addr().unwrap()),
        None,
        "{}",
    )
    .await;
    db.exec_params(
        "UPDATE lazy_wire_fire_target SET timeout_ms = 40000 WHERE name = 'stall'",
        (),
    )
    .await;
    for (name, target) in [("gts", "hook"), ("gtl", "stall")] {
        db.exec_params(
            "INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) \
             VALUES (?, ?, 'POST /gts HTTP/1.1\n\n{{join keys \",\"}}', 50)",
            (name, target),
        )
        .await;
        db.trigger(name, "orders", Some("{{new.id}}"), None).await;
    }

    let inst = Instance::ready(config(&db, &[])).await;
    // The rules were created before the start, but the engine adopts its tables on a config
    // poll (observed at ~10 s from a cold start): give the poll its time, or the first key would
    // arrive in a stream that does not know the rules yet.
    tokio::time::sleep(Duration::from_secs(12)).await;
    db.exec("INSERT INTO orders VALUES (1, 1, 'new', 1)").await;
    wait_for(
        Duration::from_secs(20),
        "the lagging rule's key to reach its stuck target",
        || async {
            (fired(&mock.requests(), "/gts") == ["1"]
                && !star_column(&db, "binlog_cursor").await.is_empty())
            .then_some(())
        },
    )
    .await;
    // The set is ON the row — saved by a save that stood at a settled boundary. The lagging rule's
    // transaction cannot stop this: its key is held in the rule's lane, and the boundary advances
    // once the engine's jobs for a commit are done, which for the fast rule they are.
    let saved = wait_for_saved_set(&db, "the run to save the consumed set").await;
    // The lagging transactions: their keys go to the target that never answers, so the rule's
    // flushes are in flight — and a failed flush re-pins the key at its position, retry or not —
    // which freezes the engine's boundary (the minimum of the rule positions) at the last
    // delivered commit, the pair every save from here on writes exactly.
    db.exec("INSERT INTO orders VALUES (5, 1, 'lagging', 5)")
        .await;
    // A beat for the lagging rules' retries to settle, then the fresh key and the stop. The
    // shutdown save is forced, so it REWRITEs the instance row rather than skip it as
    // unchanged, which is where the set disappears on main.
    eprintln!("waiting out the last status saves so the forced shutdown save is the next write...");
    tokio::time::sleep(Duration::from_secs(28)).await;
    // A fresh lagging key just before the stop: its flush starts within ~100 ms (debounce 50)
    // and runs 40 s, so the rule's lane is certainly taken — and its key certainly pinned —
    // when the drain gives up at the stop grace and the forced save runs.
    db.exec("INSERT INTO orders VALUES (6, 1, 'lagging', 6)")
        .await;
    tokio::time::sleep(Duration::from_secs(4)).await;
    // The open transaction the stop lands inside of: a transaction reaches the stream only when
    // the server flushes its binlog cache at COMMIT, and gigabytes cannot fit in the sockets
    // between server and engine — so the engine reads the transaction's first events (`in_txn`
    // set), then waits inside the read for the rest. The stop lands in that window: `break
    // 'reconnect` leaves `in_txn` set — the tail that clears it is on the reconnect path, not the
    // shutdown one — and the drain cannot close the transaction either: the commit event sits
    // behind gigabytes of unread rows, and the lagging rule's lane is still taken when the stop
    // grace ends. The rows are filler in a table no rule reads; the size is the point.
    // Sized against the server's own packet limit (16 MB on MariaDB's default, 64 MB on MySQL's)
    // and to ~3 GB total: loopback delivers that in 2-4 s, comfortably past the 3 s the stop's
    // drain runs, and the dump's socket buffers (tens of MB at most) can never swallow it — so
    // the commit event stays behind unread bytes, and `in_txn` behind the commit, until the final
    // save is long done.
    let max_packet: u64 = db
        .query::<u64>("SELECT @@global.max_allowed_packet")
        .await
        .into_iter()
        .next()
        .unwrap();
    let kilo = (max_packet / 2 / 1024).clamp(1024, 32768);
    // 900 caps the recursive CTE under MySQL's default cte_max_recursion_depth (1000) and the
    // MariaDB sequence table (1000 rows); at >= 1 MB per row the floor of 900 is still ~1 GB.
    let rows = (3_221_225_472 / (kilo * 1024)).clamp(64, 900);
    // `exec` on its own task and connection: the INSERT blocks in the server while the flush to
    // the dump drains, and the connection must STAY open through the stop — cancelling it would
    // abort the very transaction the stop is meant to land inside of.
    // Rows from the server's own generator: MariaDB ships the sequence engine, MySQL needs a
    // recursive CTE (at the statement head, under its default recursion depth).
    let flavor = db
        .query::<String>("SELECT VERSION()")
        .await
        .into_iter()
        .next()
        .unwrap_or_default();
    let sql = if flavor.contains("MariaDB") {
        format!(
            "INSERT INTO bulk_load SELECT number, REPEAT('x', {kilo}) FROM \
             (SELECT a.seq + b.seq * 10 + c.seq * 100 AS number \
              FROM seq_0_to_9 a, seq_0_to_9 b, seq_0_to_9 c) bulk LIMIT {rows}"
        )
    } else {
        format!(
            "INSERT INTO bulk_load WITH RECURSIVE n(number) AS (SELECT 0 UNION ALL SELECT \
             number + 1 FROM n WHERE number < 900) SELECT number, REPEAT('x', {kilo}) FROM n \
             LIMIT {rows}"
        )
    };
    let big_db = std::sync::Arc::new(db.clone());
    let big = tokio::spawn(async move { big_db.exec(&sql).await });
    tokio::time::sleep(Duration::from_millis(600)).await;
    inst.stop().await;
    // The row is read FIRST: once the stop's socket drains, the stream finishes this transaction
    // and a fresh exact save overwrites the row with a set of its own — which is no witness of
    // what the stopped instance left there.
    let left = star_column(&db, "binlog_cursor").await;
    // The rest of the big transaction flows to the now-polling engine and the INSERT lands.
    tokio::time::timeout(Duration::from_secs(60), big)
        .await
        .expect("the big insert to land once the engine reads on")
        .expect("the big insert task");
    // RED on main: the forced shutdown save — the next write, since `next_wakeup` offers no
    // persist tick while `in_txn` stands, and a forced save rewrites the row whatever moved —
    // rewrote the cursor to the run's STARTUP value, nothing, because the kept cursor never
    // followed the kept position.
    assert!(
        left.contains("[g=") && !cursor_set(&left).is_empty(),
        "the stopped instance left no consumed set on its row (cursor reads {left:?}) although \
         the run saved one while it was up ({saved:?}): the forced shutdown save ran off the \
         settled boundary (the shutdown check breaks the stream loop without clearing `in_txn`), \
         and an inexact save rewrites the cursor from the run's START value, which a successful \
         save never updates — the kept cursor is not kept alongside the kept position"
    );
    assert_eq!(
        cursor_set(&left),
        cursor_set(&saved),
        "the set on the row after the stop is not the set the run saved"
    );
    // And the set is not a fossil: the next start must be able to RESUME by it. A key written
    // while the instance was down reaches the rule only through a resume on this set — with the
    // row wiped, the start falls back to file and position and key 77 is skipped forever. The
    // stalled target is dropped first: a re-run against it would only earn the rule a backoff.
    drop(blackhole);
    db.exec("INSERT INTO orders VALUES (77, 1, 'missed', 77)")
        .await;
    let other = "00000000-0000-0000-0000-00000000dead";
    db.exec(&format!(
        "UPDATE lazy_wire_fire_status SET server_identity = '{other}' WHERE rule = '*'"
    ))
    .await;
    let base = warn_baselines(
        &[&db.schema],
        &["the server changed", "cannot resume by GTID"],
    );
    let inst = Instance::ready(config(&db, &[])).await;
    wait_for(
        Duration::from_secs(30),
        "the key written while the instance was down to be read by the resume",
        || async {
            fired(&mock.requests(), "/gts")
                .contains(&"77".to_string())
                .then_some(())
        },
    )
    .await;
    assert!(
        warn_grew(
            &[&db.schema],
            &["the server changed", "cannot resume by GTID"],
            &base
        )
        .is_none(),
        "the start did not resume on the saved set: {}",
        status_dump(&db).await
    );
    inst.stop().await;
}

/// One row of `lazy_wire_fire_status` as a witness of a write: when it was stamped
/// (`updated_at`, the server's own clock so two machines never compare) and what it says it
/// carries — the position and the instance row's cursor text (empty on a rule row and on a
/// server without GTIDs). `persist` stamps `updated_at = NOW(3)` on EVERY write, so the pair
/// (stamp, content) is the whole claim: a write that moved the stamp without the content is a
/// rewrite of an unchanged row.
async fn row_witness(db: &Db, rule: &str) -> (String, String, u64, String) {
    let mut c = db.conn().await;
    let r: Option<mysql_async::Row> = c
        .exec_first(
            "SELECT DATE_FORMAT(updated_at, '%Y-%m-%d %H:%i:%s.%f'), binlog_file, binlog_pos, \
             IFNULL(binlog_cursor, '') FROM lazy_wire_fire_status WHERE rule = ?",
            (rule,),
        )
        .await
        .unwrap();
    quit(c).await;
    let r = r.unwrap_or_else(|| panic!("the status row of {rule:?} is not there"));
    (
        r.get::<String, _>(0).unwrap(),
        r.get::<String, _>(1).unwrap(),
        r.get::<u64, _>(2).unwrap(),
        r.get::<String, _>(3).unwrap_or_default(),
    )
}

/// The rest claim of `Engine::persist` (lazyview's #625: an idle engine writes nothing),
/// watched over `window` of real time — many status ticks, and past the 30 s heartbeat that
/// used to rewrite every row whatever had changed. `updated_at` may move only when the row's
/// content moved with it: on this shared suite server another test's INSERT can arm a real
/// write, and the engine is right to rewrite then, but a stamp that moved over unchanged
/// content is the rewrite of a row with nothing to say — the heartbeat this engine no longer
/// has, and the one this test exists to keep away.
async fn watch_rest(db: &Db, rule: &str, window: Duration) {
    let (mut r, mut s) = (row_witness(db, rule).await, row_witness(db, "*").await);
    let until = std::time::Instant::now() + window;
    while std::time::Instant::now() < until {
        tokio::time::sleep(Duration::from_millis(250)).await;
        let (r2, s2) = (row_witness(db, rule).await, row_witness(db, "*").await);
        assert!(
            r2.0 == r.0 || (&r2.1, r2.2, &r2.3) != (&r.1, r.2, &r.3),
            "the rule row was rewritten with nothing to say: updated_at moved {} -> {} while \
             its position and cursor stayed {}:{} cursor {:?} — a status row is written only \
             when what it carries moved",
            r.0,
            r2.0,
            r.1,
            r.2,
            r.3,
        );
        assert!(
            s2.0 == s.0 || (&s2.1, s2.2, &s2.3) != (&s.1, s.2, &s.3),
            "the instance row was rewritten with nothing to say: updated_at moved {} -> {} \
             while its position and cursor stayed {}:{} cursor {:?} — an idle instance writes \
             no status rows",
            s.0,
            s2.0,
            s.1,
            s.2,
            s.3,
        );
        r = r2;
        s = s2;
    }
}

/// lazyview's `chaos_rest_off_arm_holds_past_the_engines_own_save`, told with lazywf's rows:
/// an instance at full rest writes nothing, so `updated_at` is the time of the last CHANGE and
/// not a heartbeat. (1) Drive one watched key end to end, quiet the instance, and watch both
/// of its rows over 45 s — hundreds of status ticks and half again the 30 s the old
/// `STATUS_HEARTBEAT` rewrote every row on: no stamp may move over unchanged content.
/// Liveness meanwhile is served from memory, not from the table: `/status` keeps its position
/// and `/livez` stays green while the rows sit. (2) One foreign watched write, and the rows
/// must move — the witness is not watching a dead engine. (3) Rest again. (4) Restart from
/// rest: the key committed while the instance was down is still delivered (the resume started
/// EXACTLY at the saved pair — nothing owed was skipped), no earlier key replays (nothing was
/// re-read behind it), and the rows never report a pair behind the one the stopped run left.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_idle_instance_writes_no_status_rows() {
    let root = need_db!();
    let db = Db::fresh(&root, "idlerest").await;
    let gtid = gtid_resume_available(&root).await;
    shop(&db).await;
    let mock = Mock::start().await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    db.exec(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) \
         VALUES ('idle', 'hook', 'POST /idle HTTP/1.1\n\n{{join keys \",\"}}', 50)",
    )
    .await;
    db.trigger("idle", "orders", Some("{{new.id}}"), None).await;
    // The suite's own 200 ms status cadence: the rest windows hold hundreds of persist calls,
    // every one of which the heartbeat gate would have had a fair chance to fire on.
    let inst = Instance::ready(config(&db, &[])).await;

    // (1) One watched key, delivered; then the rows of a quiet instance, written after this
    // moment (an earlier run's leftover — and the run's own first-persist rows — prove
    // nothing) and carrying a pair.
    let t_rest = server_now(&db).await;
    db.exec("INSERT INTO orders VALUES (1, 1, 'new', 1)").await;
    wait_for(
        Duration::from_secs(30),
        "the first key to reach the target",
        || async { (fired(&mock.requests(), "/idle") == ["1"]).then_some(()) },
    )
    .await;
    inst.quiet().await;
    wait_for(
        Duration::from_secs(30),
        "both status rows to be the quiet instance's own",
        || async {
            let r = row_witness(&db, "idle").await;
            let s = row_witness(&db, "*").await;
            let fresh = r.0.as_str() > t_rest.as_str() && s.0.as_str() > t_rest.as_str();
            let pair = !s.1.is_empty() && s.2 >= 4 && !r.1.is_empty() && r.2 >= 4;
            let set = !gtid || (s.3.contains("[g=") && !cursor_set(&s.3).is_empty());
            (fresh && pair && set).then_some(())
        },
    )
    .await;
    // The rest itself: 45 s of ticks, with the stamp frozen unless the content moves.
    watch_rest(&db, "idle", Duration::from_secs(45)).await;
    // Liveness during the silence: `/status` and `/livez` are the memory answers the gauges
    // keep fresh on every tick whatever the table does — a rest that freezes the rows must not
    // freeze them (this is what the operator alerts on once `updated_at` stops refreshing).
    let s = inst.health.status();
    assert!(
        s["position"].is_string() && s["rules"]["idle"]["pending_keys"] == 0,
        "/status lost the position it serves from memory during the rest: {s}"
    );
    assert!(
        inst.health.is_ready(),
        "an instance at rest must still answer /livez: {s}"
    );

    // (2) The witness is not watching a dead engine: one foreign watched write, and the rows
    // move — stamp and position together.
    let (r0, s0) = (row_witness(&db, "idle").await, row_witness(&db, "*").await);
    let t2 = server_now(&db).await;
    db.exec("INSERT INTO orders VALUES (2, 1, 'new', 2)").await;
    wait_for(
        Duration::from_secs(30),
        "the second key to reach the target",
        || async { (fired(&mock.requests(), "/idle") == ["1", "2"]).then_some(()) },
    )
    .await;
    inst.quiet().await;
    let r1 = wait_for(
        Duration::from_secs(30),
        "the rule row to move after the second key",
        || async {
            let r = row_witness(&db, "idle").await;
            (r.0.as_str() > t2.as_str() && (r.1.clone(), r.2) > (r0.1.clone(), r0.2)).then_some(r)
        },
    )
    .await;
    let s1 = wait_for(
        Duration::from_secs(30),
        "the instance row to move after the second key",
        || async {
            let s = row_witness(&db, "*").await;
            (s.0.as_str() > t2.as_str() && (s.1.clone(), s.2) > (s0.1.clone(), s0.2)).then_some(s)
        },
    )
    .await;

    // (3) Rest again, from a row that moved: the freeze is the rule, not an artifact of the
    // engine having written nothing since the start.
    watch_rest(&db, "idle", Duration::from_secs(35)).await;
    // The pair the run leaves behind is the consistent one the `exact` save at the settled
    // boundary writes: the cursor names the very position the row carries, and the rule row —
    // the instance row's floor — cannot stand above it. (The rule row may read BELOW on a busy
    // shared server: each poll catches the rows after a different write, and the rows move
    // together, the pair included.)
    let (pf, pp) = (s1.1.clone(), s1.2);
    assert!(
        (r1.1.as_str(), r1.2) <= (pf.as_str(), pp),
        "the rule row stands above the instance row: rule {}:{}, instance {}:{} — the resume is \
         the floor of the rules, so this cannot be",
        r1.1,
        r1.2,
        pf,
        pp
    );
    let left_cursor = if gtid {
        let c = s1.3.clone();
        assert_eq!(
            c.split_once("[g=").map(|(at, _)| at).unwrap_or(&c),
            format!("{pf}:{pp}"),
            "the cursor does not name the position the row carries: {c}"
        );
        assert!(
            c.contains("[g=") && !cursor_set(&c).is_empty(),
            "the resting row carries no consumed set: {c}"
        );
        Some(c)
    } else {
        None
    };

    // (4) Restart from rest. A key commits while the instance is DOWN: a resume that skipped
    // it would lose the key forever, and the stopped run's rows say where the resume must
    // start. No earlier key may replay: the instance resumes AT its saved pair, not behind it.
    inst.stop().await;
    db.exec("INSERT INTO orders VALUES (7, 1, 'missed', 7)")
        .await;
    let inst = Instance::ready(config(&db, &[])).await;
    wait_for(
        Duration::from_secs(30),
        "the key committed while the instance was down to reach the target",
        || async {
            fired(&mock.requests(), "/idle")
                .contains(&"7".to_string())
                .then_some(())
        },
    )
    .await;
    inst.quiet().await;
    let keys = fired(&mock.requests(), "/idle");
    assert_eq!(
        keys,
        ["1", "2", "7"],
        "the restart replayed or lost keys (a resume behind the saved pair replays, one past \
         it skips)"
    );
    let (rf, rp) = {
        let r = row_witness(&db, "idle").await;
        (r.1, r.2)
    };
    let (sf, sp) = {
        let s = row_witness(&db, "*").await;
        (s.1, s.2)
    };
    assert!(
        (sf.as_str(), sp) >= (pf.as_str(), pp) && (rf.as_str(), rp) >= (pf.as_str(), pp),
        "the rows moved BEHIND the pair the stopped run left ({pf}:{pp} -> instance \
         {sf}:{sp}, rule {rf}:{rp}): a start must never report having consumed less than the \
         row already claimed"
    );
    if let Some(left) = left_cursor {
        // The set is not left behind either: every number the resting pair covered is still
        // covered (the restarted run may have consumed more, never less — a set that shrank
        // would let a later identity change skip transactions).
        let before = parse_gtid_set(&cursor_set(&left));
        let after = parse_gtid_set(&cursor_set(&star_column(&db, "binlog_cursor").await));
        for (src, ivs) in &before {
            let have = after
                .get(src)
                .unwrap_or_else(|| panic!("the restarted run's set lost source {src}"));
            for (lo, hi) in ivs {
                assert!(
                    have.iter().any(|(l, h)| l <= lo && h >= hi),
                    "the restarted run's set does not cover {src}:{lo}-{hi} of the saved pair"
                );
            }
        }
    }
    inst.stop().await;
}

// The set helpers now live in `common` (the chaos suite's GTID-2 pair reads them as well), so their
// own reading of the two texts is pinned here, on both flavors: MySQL's `uuid:interval` lists and
// MariaDB's `domain-server-seq` lists, single numbers and ranges, and the answers a wrong reading
// would have produced.
#[test]
fn the_set_helpers_read_both_flavors_texts() {
    // MySQL: one uuid, ranges that touch and ranges that overlap.
    assert!(gtid_set_has(
        "01020304-0506-0708-090a-0b0c0d0e0f10:1-5",
        "01020304-0506-0708-090a-0b0c0d0e0f10:3"
    ));
    assert!(gtid_set_has(
        "01020304-0506-0708-090a-0b0c0d0e0f10:7",
        "01020304-0506-0708-090a-0b0c0d0e0f10:7"
    ));
    assert!(!gtid_set_has(
        "01020304-0506-0708-090a-0b0c0d0e0f10:1-5",
        "01020304-0506-0708-090a-0b0c0d0e0f10:6"
    ));
    assert!(!gtid_set_has(
        "01020304-0506-0708-090a-0b0c0d0e0f10:1-5",
        "91020304-0506-0708-090a-0b0c0d0e0f10:3"
    ));
    // MariaDB: a single number is one transaction, `d-s-from-to` is a range, and the source id is
    // the domain AND the server id — the same seq on another server is not the same transaction.
    assert!(gtid_set_has("0-1-45", "0-1-45"));
    assert!(gtid_set_has("0-1-47-60", "0-1-52"));
    assert!(!gtid_set_has("0-1-47-60", "0-1-61"));
    assert!(!gtid_set_has("0-1-45", "0-2-45"));
    assert!(!gtid_set_has("", "0-1-1"));
    // Adjacent intervals are one run, and an empty text covers nothing but is still a subset.
    assert_eq!(
        parse_gtid_set("0-1-3,0-1-1-2,0-1-5")
            .get("0-1")
            .map(Vec::as_slice),
        Some(&[(1, 3), (5, 5)][..]),
        "adjacent intervals merge into the run they cover; a separate one stays apart"
    );
    assert!(gtid_subset("", "0-1-9"));
    assert!(gtid_subset("0-1-1-3,0-1-5", "0-1-1-9"));
    assert!(!gtid_subset("0-1-1-3,0-1-11", "0-1-1-9"));
    assert!(!gtid_subset("0-2-1", "0-1-1-9"));
    assert!(gtid_subset(
        "01020304-0506-0708-090a-0b0c0d0e0f10:1-5,01020304-0506-0708-090a-0b0c0d0e0f10:8",
        "01020304-0506-0708-090a-0b0c0d0e0f10:1-9"
    ));
    assert!(!gtid_subset(
        "01020304-0506-0708-090a-0b0c0d0e0f10:1-10",
        "01020304-0506-0708-090a-0b0c0d0e0f10:1-9"
    ));
    // Two sources in one text, each read on its own.
    assert!(gtid_subset("0-1-5,0-2-3", "0-1-1-9,0-2-1-4"));
    assert!(!gtid_subset("0-1-5,0-2-9", "0-1-1-9,0-2-1-4"));
}

/// An install whose status table predates `binlog_cursor`, run by the account the documentation
/// grants (`SELECT, INSERT, UPDATE, DELETE, CREATE` on its own schema, the replication grants, and
/// NO `ALTER`): the tool starts, streams, fires and resumes by file and position, and says ONCE per
/// start which statement it could not run and what grant it needs. Then the operator runs that
/// statement, and the next start stores the set and resumes a moved source by it — without the
/// account gaining anything.
///
/// This is the migration's whole contract. `docs/server-setup.md` grants no `ALTER`, so a fatal one
/// would stop every correctly granted install at the upgrade; the degraded run below is what such
/// an install does instead, and the two halves of what it must NOT do are checked where the server
/// can see them: the column is still absent afterwards (no `ALTER` ran, and a flush that had named
/// the column would have failed), and `/status` carries no set (nothing was saved to be resumed on).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_missing_cursor_column_degrades_the_resume_and_says_so_once() {
    let root = need_db!();
    let db = Db::fresh(&root, "gtidnoalt").await;
    if !gtid_resume_available(&root).await {
        return; // printed by the helper: nothing to cover without GTIDs
    }
    shop(&db).await;
    let mock = Mock::start().await;
    pair_of_rules(&db, &mock, "nto", "ntc").await;
    let log = answer_log(&mock);
    assert!(
        cursor_column_exists(&db).await,
        "`shop` creates the tool's tables from the DDL, which has the column: the state below \
         would not be an install missing one"
    );

    // The account exactly as `docs/server-setup.md` documents it (the same set
    // `least_privilege_account` builds, which is where the absence of `ALTER` comes from).
    let user = "'lwf_noalter'@'%'";
    db.exec(&format!("DROP USER IF EXISTS {user}")).await;
    db.exec(&format!("CREATE USER {user} IDENTIFIED BY 'noalt-pw'"))
        .await;
    let mariadb = {
        let mut c = db.conn().await;
        let v: Option<String> = c.query_first("SELECT VERSION()").await.unwrap();
        quit(c).await;
        v.unwrap_or_default().contains("MariaDB")
    };
    db.exec(&format!(
        "GRANT REPLICATION SLAVE, REPLICATION CLIENT{} ON *.* TO {user}",
        if mariadb { ", BINLOG MONITOR" } else { "" }
    ))
    .await;
    db.exec(&format!(
        "GRANT SELECT, INSERT, UPDATE, DELETE, CREATE ON `{}`.* TO {user}",
        db.schema
    ))
    .await;
    let (scheme, rest) = root.split_once("://").unwrap();
    let host = rest.rsplit_once('@').map_or(rest, |(_, h)| h);
    let weak = Db {
        schema: db.schema.clone(),
        dsn: format!(
            "{scheme}://lwf_noalter:noalt-pw@{host}/{}?prefer_socket=false",
            db.schema
        ),
    };

    // The install as the upgrade finds it: a status table without the column. Root drops it, which
    // is both how the state is made and how it is confirmed — and from here no statement this run
    // issues may name it.
    db.exec("ALTER TABLE lazy_wire_fire_status DROP COLUMN binlog_cursor")
        .await;
    assert!(
        !cursor_column_exists(&db).await,
        "the column is still there: the run below would prove nothing"
    );

    // What the engine says about it: ONE line, naming the statement and the grant. Counted from a
    // baseline taken now — the ring is process-wide, so this test counts its own lines only, and no
    // other test creates this schema.
    let said_before = warn_lines(&[&db.schema, "binlog_cursor", "GRANT ALTER"]).len();
    let base = warn_baselines(&[&db.schema, "binlog_cursor"], &["GRANT ALTER"]);
    let inst = Instance::ready(config(&weak, &[])).await;
    let said = warn_grew(&[&db.schema, "binlog_cursor"], &["GRANT ALTER"], &base)
        .expect("the degraded start logged nothing about the column it could not add");
    assert!(
        said.contains("ALTER TABLE `lazy_wire_fire_status` ADD COLUMN `binlog_cursor`"),
        "the ERROR does not name the statement to run: {said}"
    );
    assert!(
        said.contains(&format!("GRANT ALTER ON `{}`.*", db.schema)),
        "the ERROR does not name the grant the statement needs: {said}"
    );
    assert_eq!(
        warn_lines(&[&db.schema, "binlog_cursor", "GRANT ALTER"]).len(),
        said_before + 1,
        "the degraded start did not say it exactly once: {said}"
    );

    // It works: rules fire, on the account that cannot ALTER.
    db.exec("INSERT INTO customers VALUES (1, 'ann')").await;
    db.exec("INSERT INTO orders VALUES (1, 1, 'new', 1)").await;
    wait_for(
        Duration::from_secs(20),
        "both rules under the account with no ALTER",
        || async {
            (answered(&log, "/reset-nto") >= 1
                && fired(&mock.requests(), "/nto") == ["1"]
                && fired(&mock.requests(), "/ntc") == ["1"])
            .then_some(())
        },
    )
    .await;
    // Nothing was saved to resume on: `/status` shows no set, and the column is STILL absent — the
    // proof that no statement named it (a flush that had would have failed, a startup `ALTER` that
    // had run would have added it).
    assert_eq!(
        inst.health.status()["gtid"],
        serde_json::Value::Null,
        "an install with nowhere to store the set showed one: {}",
        inst.health.status()
    );
    assert!(
        !cursor_column_exists(&db).await,
        "something added the column back while the instance ran on the account that cannot ALTER"
    );
    // The position it does keep is a real one, which is what the next start resumes from.
    let (file, pos) = wait_for(
        Duration::from_secs(20),
        "the instance row to hold a file and position",
        || async {
            let (f, p, _, _) = db.status("*").await?;
            (!f.is_empty() && p > 4).then_some((f, p))
        },
    )
    .await;
    inst.stop().await;

    // The resume that remains — and it is the ordinary one, not a start from now: what was written
    // while the instance was down is READ, from that file and position. `binlog_end` before the
    // restart is the point the row has to reach: an instance that started at the head would fire
    // neither key and never move that far.
    db.exec("INSERT INTO orders VALUES (9, 1, 'new', 9)").await;
    db.exec("INSERT INTO customers VALUES (9, 'dan')").await;
    let end = binlog_end(&db).await;
    let said2 = warn_lines(&[&db.schema, "binlog_cursor", "GRANT ALTER"]).len();
    let lost2 = warn_baselines(
        &[&db.schema],
        &["the server changed", "cannot resume by GTID"],
    );
    let inst = Instance::ready(config(&weak, &[])).await;
    for path in ["/nto", "/ntc"] {
        wait_for(
            deadline(Duration::from_secs(30)),
            &format!(
                "key 9 on {path} after the position resume (the row stood at {file}:{pos} when \
                 the instance stopped)"
            ),
            || async {
                fired(&mock.requests(), path)
                    .contains(&"9".to_string())
                    .then_some(())
            },
        )
        .await;
    }
    let reached = wait_for(
        Duration::from_secs(20),
        &format!("the instance row to reach {end:?}, read from {file}:{pos}"),
        || async {
            let (f, p, _, _) = db.status("*").await?;
            ((f.as_str(), p) >= (end.0.as_str(), end.1)).then_some((f, p))
        },
    )
    .await;
    assert!(
        reached.0 >= file,
        "the row went backwards over a position resume: {file}:{pos} then {reached:?}"
    );
    // One line per start: the second degraded start says it again, exactly once, and it claims no
    // loss — nothing was lost, and a run that said otherwise would be the silent wrong story the
    // resume bar forbids.
    assert_eq!(
        warn_lines(&[&db.schema, "binlog_cursor", "GRANT ALTER"]).len(),
        said2 + 1,
        "the second degraded start did not say it exactly once"
    );
    assert!(
        warn_grew(
            &[&db.schema],
            &["the server changed", "cannot resume by GTID"],
            &lost2
        )
        .is_none(),
        "the degraded start claimed a loss it did not have: {}",
        status_dump(&db).await
    );
    inst.stop().await;

    // The operator runs the statement the ERROR named. Nothing else changes — same account, same
    // rows — and the next start needs no complaint and keeps a set from the first flush.
    db.exec(lazy_wire_fire::model::ADD_CURSOR_COLUMN).await;
    assert!(
        cursor_column_exists(&db).await,
        "root could not add the column the ERROR named"
    );
    let base3 = warn_baselines(&[&db.schema, "binlog_cursor"], &["GRANT ALTER"]);
    let inst = Instance::ready(config(&weak, &[])).await;
    // The bracket, asked for outright: the column exists now, and the resume below works only
    // if this run saved a proven set — the precondition, waited for before any stop.
    let saved = wait_for_saved_set(
        &weak,
        "the instance row to carry a cursor once the column exists",
    )
    .await;
    assert!(
        saved.contains("[g=") && !cursor_set(&saved).is_empty(),
        "the cursor the run now stores carries no consumed set: {saved}"
    );
    assert!(
        warn_grew(&[&db.schema, "binlog_cursor"], &["GRANT ALTER"], &base3).is_none(),
        "the start that FOUND the column still complained about it: {}",
        warn_grew(&[&db.schema, "binlog_cursor"], &["GRANT ALTER"], &base3).unwrap()
    );
    // And the resume the column exists for, on this same install: another server's identity, this
    // server's set covers what was consumed, so no rule is rebuilt and what was missed is read.
    let reset_base = answered(&log, "/reset-nto");
    inst.stop().await;
    // The start below resumes by GTID off the row, and this is the run that first kept a set —
    // it started with none to keep, so a shutdown save that missed its settled boundary leaves
    // the row with no set and the forged start would resume by file and position (CI job
    // 142725018456: key 12 never re-sent). The row must carry the set after the stop.
    ensure_persisted_set(&weak).await;
    db.exec("INSERT INTO orders VALUES (12, 1, 'new', 12)")
        .await;
    db.exec("INSERT INTO customers VALUES (12, 'eve')").await;
    db.exec(
        "UPDATE lazy_wire_fire_status SET server_identity = \
         '00000000-0000-0000-0000-00000000dead' WHERE rule = '*'",
    )
    .await;
    let base4 = warn_baselines(
        &[&db.schema],
        &["the server changed", "cannot resume by GTID"],
    );
    let inst = Instance::ready(config(&weak, &[])).await;
    for path in ["/nto", "/ntc"] {
        wait_for(
            deadline(Duration::from_secs(30)),
            &format!("key 12 on {path} after the resume by GTID"),
            || async {
                fired(&mock.requests(), path)
                    .contains(&"12".to_string())
                    .then_some(())
            },
        )
        .await;
    }
    assert_eq!(
        answered(&log, "/reset-nto"),
        reset_base,
        "a rule ran its reset steps after a resume the set covered: {}",
        traffic(&mock, &log)
    );
    assert!(
        warn_grew(
            &[&db.schema],
            &["the server changed", "cannot resume by GTID"],
            &base4
        )
        .is_none(),
        "the engine said it lost something it did not lose: {}",
        status_dump(&db).await
    );
    inst.stop().await;
    db.exec(&format!("DROP USER {user}")).await;
}

/// A reset a previous run never finished is finished at start, and only for the rule whose status
/// row says so: a restart is no reason to re-read every table.
///
/// `choose_start` decides this from `reset_state` alone, so the row is the whole trigger. The mock
/// holds every request, which catches the resumed run in flight — its step sent, never answered —
/// and the rule whose reset had been recorded as done is the control: it must stay done.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reset_a_restart_interrupted_finishes_itself() {
    let root = need_db!();
    let db = Db::fresh(&root, "intreset").await;
    shop(&db).await;
    let mock = Mock::start().await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    for name in ["resumo", "resumkeep"] {
        let steps =
            json!([{"once": true, "template": format!("PURGE /reset-{name} HTTP/1.1\n\n")}])
                .to_string();
        db.exec_params(
            &format!(
                "INSERT INTO lazy_wire_fire_rule (name, target, template, reset_steps, debounce_ms) \
                 VALUES ('{name}', 'hook', 'POST /{name} HTTP/1.1\n\n{{{{join keys \",\"}}}}', ?, 50)"
            ),
            (steps,),
        )
        .await;
        db.trigger(name, "orders", Some("{{new.id}}"), None).await;
    }
    let log = answer_log(&mock);

    let inst = Instance::ready(config(&db, &[])).await;
    wait_for(
        Duration::from_secs(25),
        "both resets of the first start",
        || async {
            (answered(&log, "/reset-resumo") >= 1 && answered(&log, "/reset-resumkeep") >= 1)
                .then_some(())
        },
    )
    .await;
    inst.quiet().await;
    let base = answered(&log, "/reset-resumo");
    inst.stop().await;

    // One run interrupted, one finished: nothing else about the two rules differs.
    db.exec("UPDATE lazy_wire_fire_status SET reset_state = 'pending: the step that never came back' WHERE rule = 'resumo'")
        .await;
    let mut c = db.conn().await;
    let finished: Vec<String> = c
        .query("SELECT reset_state FROM lazy_wire_fire_status WHERE rule = 'resumkeep'")
        .await
        .unwrap();
    quit(c).await;
    assert!(
        finished[0].starts_with("done:"),
        "the control rule's reset is not recorded as finished: {}",
        finished[0]
    );

    mock.clear();
    mock.hold_after(0);
    // Every row read below is one this run wrote: `after` is taken before the engine comes up, so
    // `status_row` will not hand back the rows the first run left behind (the resumed rule's row
    // already said `pending:` before the restart, which is exactly the row that must not be
    // mistaken for the engine noticing).
    let after = server_now(&db).await;
    let inst = Instance::start(config(&db, &[]));
    // The unfinished one is picked up; the finished one is left alone.
    let running = wait_for(
        Duration::from_secs(60),
        "the resumed reset in flight",
        || async {
            status_row(&db, "resumo", &after)
                .await
                .map(|(_, _, s, _)| s)
                .filter(|s| s.starts_with("pending:") || s.starts_with("running:"))
        },
    )
    .await;
    // The control, read while the mock still holds every request: a rule that had been reset
    // wrongly would say `pending:` or `running:` here, because its step could not be answered.
    let kept = wait_for(
        Duration::from_secs(60),
        "resumkeep's own row, rewritten by this run",
        || async {
            status_row(&db, "resumkeep", &after)
                .await
                .map(|(_, _, s, _)| s)
        },
    )
    .await;
    assert!(
        kept.starts_with("done:"),
        "the rule whose reset had finished was reset too: {kept}"
    );
    assert!(
        mock.requests().iter().any(|r| r.path == "/reset-resumo"),
        "the resumed reset never sent its step: {}",
        traffic(&mock, &log)
    );

    // Let the step through: the run completes and the row stops claiming a reset is going on.
    mock.heal();
    wait_for(
        Duration::from_secs(60),
        "the resumed reset of resumo to finish (its step answered, its row saying done)",
        || async {
            status_row(&db, "resumo", &after)
                .await
                .map(|(_, _, s, _)| s)
                .filter(|s| s.starts_with("done:") && answered(&log, "/reset-resumo") > base)
                .map(|_| ())
        },
    )
    .await;
    assert!(
        running.starts_with("pending:") || running.starts_with("running:"),
        "{running}"
    );

    db.exec("INSERT INTO orders VALUES (1, 1, 'new', 1)").await;
    wait_for(
        Duration::from_secs(20),
        "keys after the resumed reset",
        || async { (fired(&mock.requests(), "/resumo") == ["1"]).then_some(()) },
    )
    .await;
    inst.quiet().await;
    inst.stop().await;
}

// ------------------------------------------------------------------ purged binlog, on a server to destroy
//
// Every test above this line reaches a lost position by writing the status row: a file name the
// server never had, a server identity that is not this server's. That is what a test may do on the
// `mysql84` and `mariadb1011` of `make servers`, and it is the limit stated where it belongs (see
// the header of "binlog continuity at restart"). What it does not prove is that a server ever
// *says* a position is gone, and saying that takes a real `PURGE BINARY LOGS` — a statement which,
// on a shared server, would take away the binlog another worker's engine is reading from.
//
// So these tests have a server of their own: the compose service `mysql84purge` (profile `purge`,
// its own port 127.0.0.1:34140, its own named volume, the same image and server options as
// `mysql84`; backlog C-9, the owner's approval of a throwaway container for them). `make
// test-e2e-purge` brings it up, runs them, and removes it. None of them reads the suite's
// `LAZYWF_TEST_DSN`: their DSN is this server's alone, so the region cannot reach a shared server
// even by accident, and each of them skips with a message naming the target when the container is
// not up.
//
// What is asserted is the documented behaviour and nothing else:
// [docs/deployment.md](../docs/deployment.md) "a restart that finds its position purged runs every
// rule's reset steps"; [docs/reference.md#reset-steps](../docs/reference.md) for the 1236 arms (a
// purged or missing binlog file resets, any other 1236 keeps the position); and the status table's
// `reset_state` answers `pending:` / `running:` / `done:` / `missing: <reason>`.

/// The purge server's root DSN (`LAZYWF_TEST_PURGE=1`, `make test-e2e-purge`);
/// `LAZYWF_TEST_PURGE_DSN` points it somewhere other than the compose service.
fn purge_root_dsn() -> Option<String> {
    match std::env::var("LAZYWF_TEST_PURGE")
        .ok()
        .filter(|v| !v.is_empty())
    {
        Some(_) => Some(
            std::env::var("LAZYWF_TEST_PURGE_DSN")
                .unwrap_or_else(|_| "mysql://root:root@127.0.0.1:34140".to_string()),
        ),
        None => {
            eprintln!("LAZYWF_TEST_PURGE not set: skipping (make test-e2e-purge)");
            None
        }
    }
}

macro_rules! need_purge_server {
    () => {
        match purge_root_dsn() {
            Some(d) => d,
            None => return,
        }
    };
}

/// Whether the container the gate asks for is really answering. `LAZYWF_TEST_PURGE` says the run
/// wants the server; the suite also runs on hosts where nobody brought it up, so a missing one is
/// the same skip as an unset gate, said the same way — not a panic inside [`Db::conn`].
async fn purge_server_up(root: &str) -> bool {
    let opts = match mysql_async::Opts::from_url(&format!("{root}/?prefer_socket=false")) {
        Ok(o) => o,
        Err(e) => {
            eprintln!("{root}: not a DSN ({e}): skipping (make test-e2e-purge)");
            return false;
        }
    };
    let up = tokio::time::timeout(Duration::from_secs(10), mysql_async::Conn::new(opts)).await;
    match up {
        Ok(Ok(_)) => true,
        // The server's own reason beats a bare "no": a container that is up but not yet accepting
        // connections, and one whose port nobody holds, are different things to whoever reads the
        // test output, and both are the operator's to tell apart.
        Ok(Err(e)) => {
            eprintln!("{root}: the purge server refused the connection ({e}): skipping (make test-e2e-purge)");
            false
        }
        Err(_) => {
            eprintln!(
                "{root}: the purge server did not answer within 10 s: skipping (make test-e2e-purge)"
            );
            false
        }
    }
}

/// One test at a time on this server. `PURGE BINARY LOGS` is an act on the whole binlog, not on one
/// schema: two of these tests in parallel would remove the file the other one's engine position
/// sits in, and each would watch the other's reset run. The shared servers do not need this lock
/// because no test purges there; this one does.
async fn purge_turn() -> tokio::sync::MutexGuard<'static, ()> {
    static SERVER: std::sync::OnceLock<tokio::sync::Mutex<()>> = std::sync::OnceLock::new();
    SERVER.get_or_init(Default::default).lock().await
}

/// A root connection to the purge server with no schema: what follows is the server's own
/// administration (`FLUSH` / `PURGE BINARY LOGS`), which the engine's account is not granted and
/// which no test of this repo runs against a shared server.
async fn purge_admin(root: &str) -> mysql_async::Conn {
    let opts = mysql_async::Opts::from_url(&format!("{root}/?prefer_socket=false"))
        .expect("the purge server's DSN");
    match tokio::time::timeout(Duration::from_secs(20), mysql_async::Conn::new(opts)).await {
        Ok(Ok(c)) => c,
        _ => panic!("{root}: the purge server did not answer a new connection in 20 s"),
    }
}

/// The binlog files the server lists (`SHOW BINARY LOGS`), sorted: the order the test reasons in
/// is the test's, not the order one server happens to answer in.
async fn purge_binlog_files(c: &mut mysql_async::Conn) -> Vec<String> {
    let rows: Vec<mysql_async::Row> = c.query("SHOW BINARY LOGS").await.expect("SHOW BINARY LOGS");
    let mut v: Vec<String> = rows.iter().filter_map(|r| r.get::<String, _>(0)).collect();
    v.sort();
    v
}

/// The `Binlog Dump` threads the server is running: one per connected replication client, which on
/// this server is the engine's reader and nobody else's. Killing them is how this region gets the
/// server's own `PURGE` to go through (see [`purge_below_current`]); the ids are returned for the
/// failure message of whoever could not get rid of one.
async fn kill_dump_threads(c: &mut mysql_async::Conn) -> Vec<u64> {
    let rows: Vec<mysql_async::Row> = c
        .query("SHOW FULL PROCESSLIST")
        .await
        .expect("SHOW FULL PROCESSLIST");
    let ids: Vec<u64> = rows
        .iter()
        .filter(|r| r.get::<String, _>(4).as_deref() == Some("Binlog Dump"))
        .filter_map(|r| r.get::<u64, _>(0))
        .collect();
    for id in &ids {
        // A thread may have died on its own between the listing and the KILL; one that is not there
        // any more is the answer we wanted, not an error.
        let _ = c.query_drop(format!("KILL {id}")).await;
    }
    ids
}

/// `FLUSH BINARY LOGS`, then `PURGE BINARY LOGS TO <newest>`: everything below the file the server
/// writes now is gone. It is the same statement `binlog_expire_logs_seconds` runs on a timer, run by
/// hand so that the test decides the moment.
///
/// `want_gone` is the file the calling test's engine sits on, and the helper does not report success
/// until the server really stopped listing it: `PURGE BINARY LOGS` stops at the first file a session
/// is still reading and keeps that file and every later one, warning instead of failing
/// ([MySQL 8.4, 15.4.1.1](https://dev.mysql.com/doc/refman/8.4/en/purge-binary-logs.html)), so a
/// purge run beside a live reader silently removes less than it was asked to. The reader of this
/// server is one of these tests' own dump connections, so a thread holding one of the doomed files
/// is killed and the statement is run again — which is also the order the events arrive in when
/// retention catches a reader that has fallen behind: the file goes, and the reader finds it gone.
///
/// Returns the files that are really gone, which is what the server lists afterwards — not what the
/// `PURGE` claims to have done.
async fn purge_below_current(root: &str, want_gone: &str) -> Vec<String> {
    let mut c = purge_admin(root).await;
    let mut listed = Vec::new();
    let mut left = Vec::new();
    let mut dump = Vec::new();
    for _round in 0..30 {
        listed = purge_binlog_files(&mut c).await;
        if listed.iter().any(|f| f == want_gone) {
            // The doomed file can be the one the server is writing now, and a purge never takes the
            // active file: rotate first, so the whole of it is behind the target.
            c.query_drop("FLUSH BINARY LOGS")
                .await
                .expect("FLUSH BINARY LOGS");
            listed = purge_binlog_files(&mut c).await;
        }
        let newest = listed
            .last()
            .expect("the purge server has no binlog files")
            .clone();
        // Before the statement, not after it: this is the reader that would stop it, and a dump
        // thread that is gone cannot hold a file.
        dump = kill_dump_threads(&mut c).await;
        c.query_drop(format!("PURGE BINARY LOGS TO '{newest}'"))
            .await
            .unwrap_or_else(|e| panic!("PURGE BINARY LOGS TO '{newest}': {e}"));
        left = purge_binlog_files(&mut c).await;
        if !left.iter().any(|f| f == want_gone) {
            common::quit(c).await;
            return listed.into_iter().filter(|f| !left.contains(f)).collect();
        }
        // The server kept it: a session was reading it and `PURGE` stops there instead of failing.
        // A thread killed in this round may still be in the server's bookkeeping until it wakes up,
        // so the next round is a retry with a pause, not a second KILL of the same instant.
        sleep_ms(300).await;
    }
    panic!(
        "{want_gone} survived 30 rounds of PURGE BINARY LOGS (Binlog Dump threads killed in the \
         last one: {dump:?}): listed {listed:#?}, left {left:#?}"
    );
}

/// The keys a `/…/bulk` body carried, split out of the `key=value;` template (never a substring
/// match: `1` must not be satisfied by `11`). The `_bulk` reader of [`bulk_keys`] is for the
/// Elasticsearch-shaped body, not for this template.
fn rendered_keys(reqs: &[Req], path: &str) -> Vec<String> {
    reqs.iter()
        .filter(|r| r.path == path)
        .flat_map(|r| r.body.split(';'))
        .map(|s| s.split('=').next().unwrap_or("").trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

/// A purged binlog file found at boot, end to end (backlog C-9, path (a)): the stored position's
/// file is purged while the process is down, and the restart does what the documentation says
/// ([docs/deployment.md](../docs/deployment.md): "a restart that finds its position purged runs
/// every rule's reset steps"). The rule's steps re-read its table (`for_each: snapshot`), which is
/// what makes the at-least-once claim the product's answer rather than the test's hope: every key
/// of `orders` arrives again, including the row committed while the process was down and whose row
/// events the purge removed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn purged_binlog_at_boot_reruns_the_reset_steps_and_delivers_every_key() {
    let root = need_purge_server!();
    if !purge_server_up(&root).await {
        return;
    }
    let _turn = purge_turn().await;
    let db = Db::fresh(&root, "purgeboot").await;
    shop(&db).await;
    let mock = Mock::start().await;
    let log = answer_log(&mock);
    db.target("hook", "http", &mock.url(), None, "{}").await;
    let steps = json!([
        {"once": true, "template": "POST /purgeboot/step HTTP/1.1\n\n"},
        {"for_each": "snapshot"}
    ]);
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, selects, snapshot_keys_sql, template, reset_steps, debounce_ms) \
         VALUES ('purgeboot', 'hook', 'SELECT id AS _key, status FROM orders WHERE id IN (:keys)', \
         'SELECT id AS _key FROM orders', \
         'POST /purgeboot/bulk HTTP/1.1\n\n{{#each docs}}{{key}}={{doc.status}};{{/each}}', ?, 50)",
        (steps.to_string(),),
    )
    .await;
    db.trigger("purgeboot", "orders", Some("{{new.id}}"), None)
        .await;
    db.exec("INSERT INTO orders VALUES (1, 1, 'new', 1), (2, 1, 'new', 2), (3, 1, 'new', 3)")
        .await;

    let inst = Instance::ready(config(&db, &[])).await;
    // A first start has no position to honour, so the same walk runs here: the announcement step is
    // answered and the snapshot step delivers the three rows. The engine's own report closes it.
    wait_reset_walk_over(&inst, "purgeboot").await;
    wait_for(
        Duration::from_secs(25),
        "the three keys of the first walk",
        || async {
            let k = rendered_keys(&mock.requests(), "/purgeboot/bulk");
            ["1", "2", "3"]
                .iter()
                .all(|x| k.iter().any(|y| y == x))
                .then_some(())
        },
    )
    .await;
    // Where the engine says it stands: the file the restart is about to lose.
    let (file, pos, _state, _) = wait_for(
        Duration::from_secs(25),
        "the rule's saved position and a finished walk",
        || async {
            let s = db.status("purgeboot").await?;
            (!s.0.is_empty() && s.2.starts_with("done:")).then_some(s)
        },
    )
    .await;
    assert!(
        pos >= 4,
        "the rule saved a position before the log's first event: {file}:{pos}"
    );
    inst.quiet().await;
    let step_base = answered(&log, "/purgeboot/step");
    inst.stop().await;

    // A change the process never saw, committed while it was down. Its row events land in the same
    // binlog the purge is about to remove, so no replay can bring them back: the re-read is the only
    // way the engine can still answer it, and that is exactly the contract at-least-once promises.
    db.exec("INSERT INTO orders VALUES (4, 1, 'new', 4)").await;
    // Does not return until the server stopped listing `file`: the purge here is the server's own
    // `PURGE BINARY LOGS`, not a row the test wrote.
    purge_below_current(&root, &file).await;

    let after = server_now(&db).await;
    mock.clear();
    let inst = Instance::ready(config(&db, &[])).await;
    // The steps of the rule run again, on this boot, for this reason: the step's own path is the
    // evidence (see [`answer_log`]), and it is counted from before the purge.
    wait_for(
        Duration::from_secs(40),
        "the reset step answered again after the restart",
        || async { (answered(&log, "/purgeboot/step") > step_base).then_some(()) },
    )
    .await;
    let keys = wait_for(
        Duration::from_secs(60),
        "every key after the purge",
        || async {
            let k = rendered_keys(&mock.requests(), "/purgeboot/bulk");
            ["1", "2", "3", "4"]
                .iter()
                .all(|x| k.iter().any(|y| y == x))
                .then_some(k)
        },
    )
    .await;
    // And the row the engine wrote for itself says the walk is over and the position is a live one:
    // a rule that lost its file does not stay parked on the name the server removed.
    let recorded = wait_for(
        Duration::from_secs(60),
        "the rule's status row after the restart",
        || async {
            status_row(&db, "purgeboot", &after)
                .await
                .filter(|(_, _, s, _)| s.starts_with("done:"))
        },
    )
    .await;
    let mut c = purge_admin(&root).await;
    let live = purge_binlog_files(&mut c).await;
    common::quit(c).await;
    assert!(
        live.contains(&recorded.0),
        "the rule's position after the purge names a file the server does not have ({}): {live:?}",
        recorded.0
    );
    assert!(
        keys.contains(&"4".to_string()),
        "the key committed while the process was down was not re-read: {keys:?}"
    );

    // The stream itself went on from the position it rebased to: a key written now is delivered by
    // the same rule, from row events, without another walk.
    db.exec("INSERT INTO orders VALUES (5, 1, 'new', 5)").await;
    wait_for(
        Duration::from_secs(25),
        "the key after the recovery",
        || async {
            rendered_keys(&mock.requests(), "/purgeboot/bulk")
                .contains(&"5".to_string())
                .then_some(())
        },
    )
    .await;
    inst.quiet().await;
    inst.stop().await;
}

/// The same boot, read as the operator reads it (backlog C-9, path (b)): the pair the continuity
/// region uses — one rule with `reset_steps`, one without — against a binlog file the server really
/// purged. The documented pair of answers is what has to be visible: the rule with steps runs them
/// (`[docs/deployment.md](../docs/deployment.md)`; its `reset_state` walks to `done:` and `/status`
/// says the same), and the rule without them says out loud, in a WARN and in its status row, that
/// the changes in between are not covered — naming the position it lost, which is a file this
/// server no longer lists. Nothing here is forged: the file name the WARN quotes is one the engine
/// wrote for itself and the test removed with the server's own statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn purged_binlog_at_boot_says_which_rule_ran_its_steps_and_which_is_not_covered() {
    let root = need_purge_server!();
    if !purge_server_up(&root).await {
        return;
    }
    let _turn = purge_turn().await;
    let db = Db::fresh(&root, "purgepair").await;
    shop(&db).await;
    let mock = Mock::start().await;
    pair_of_rules(&db, &mock, "purgeb1", "purgeb2").await;
    let log = answer_log(&mock);

    let inst = Instance::ready(config(&db, &[])).await;
    db.exec("INSERT INTO customers VALUES (1, 'ann')").await;
    db.exec("INSERT INTO orders VALUES (1, 1, 'new', 1)").await;
    wait_for(
        Duration::from_secs(25),
        "both rules before the purge",
        || async {
            (answered(&log, "/reset-purgeb1") >= 1
                && fired(&mock.requests(), "/purgeb1") == ["1"]
                && fired(&mock.requests(), "/purgeb2") == ["1"])
            .then_some(())
        },
    )
    .await;
    inst.quiet().await;
    let step_base = answered(&log, "/reset-purgeb1");
    // The positions both rules saved for themselves, read back from the engine's rows.
    let with_steps = wait_for(
        Duration::from_secs(25),
        "purgeb1's saved position",
        || async {
            let s = db.status("purgeb1").await?;
            (!s.0.is_empty()).then_some(s)
        },
    )
    .await;
    let without_steps = wait_for(
        Duration::from_secs(25),
        "purgeb2's saved position",
        || async {
            let s = db.status("purgeb2").await?;
            (!s.0.is_empty()).then_some(s)
        },
    )
    .await;
    inst.stop().await;

    let base = warn_baselines(&["rule=purgeb2"], &["no longer available"]);
    let after = server_now(&db).await;
    // Both saved positions, removed by the server itself. One call per file: `PURGE BINARY LOGS`
    // stops at the first file still being read, so each of the two is chased until the server stops
    // listing it (see [`purge_below_current`]).
    purge_below_current(&root, &with_steps.0).await;
    purge_below_current(&root, &without_steps.0).await;

    let inst = Instance::ready(config(&db, &[])).await;
    // (1) The rule that can cover the gap does: its step is answered again on this boot.
    wait_for(
        Duration::from_secs(40),
        "purgeb1's reset step answered again after the restart",
        || async { (answered(&log, "/reset-purgeb1") > step_base).then_some(()) },
    )
    .await;
    // (2) The rule that cannot says why, in its own words and with the position it lost.
    let lost = wait_for(
        Duration::from_secs(40),
        "the continuity WARN of purgeb2",
        || async { warn_grew(&["rule=purgeb2"], &["no longer available"], &base) },
    )
    .await;
    assert!(
        lost.contains(&without_steps.0) && lost.contains("no reset_steps"),
        "the WARN names neither the purged position ({}) nor what is uncovered: {lost}",
        without_steps.0
    );
    // (3) Both answers are in the table the operator reads, and they are the documented ones:
    // `done: <time>` for the rule that walked, `missing: <reason>` for the rule that could not.
    let done = wait_for(
        Duration::from_secs(60),
        "purgeb1's status row to say the walk is done",
        || async {
            status_row(&db, "purgeb1", &after)
                .await
                .filter(|(_, _, s, _)| s.starts_with("done:"))
        },
    )
    .await;
    let missing = wait_for(
        Duration::from_secs(60),
        "purgeb2's status row to record the loss",
        || async {
            status_row(&db, "purgeb2", &after)
                .await
                .filter(|(_, _, s, _)| s.starts_with("missing:"))
                .map(|(_, _, s, _)| s)
        },
    )
    .await;
    assert!(
        missing.contains("no longer available") && missing.contains(&without_steps.0),
        "the status row of the rule without reset_steps does not name the position it lost: {missing}"
    );
    assert!(
        reset_walk_over(&inst, "purgeb1"),
        "the engine's own /status does not agree with its row: {} vs {:?}",
        inst.health.status()["rules"]["purgeb1"]["reset"],
        done
    );

    // (4) And the stream went on from a position the server still has: a key written now reaches
    // both rules, the one that reset and the one that only said it was uncovered.
    db.exec("INSERT INTO orders VALUES (2, 1, 'new', 2)").await;
    db.exec("INSERT INTO customers VALUES (2, 'bob')").await;
    wait_for(
        Duration::from_secs(25),
        "both rules after the purge",
        || async {
            let r = mock.requests();
            (fired(&r, "/purgeb1").contains(&"2".to_string())
                && fired(&r, "/purgeb2").contains(&"2".to_string()))
            .then_some(())
        },
    )
    .await;
    inst.quiet().await;
    inst.stop().await;
}

/// The reader-open arm, with the process running (backlog C-9, path (c)): the stream is kept away
/// from the server while the binlog it will ask for again is purged, so the *next connect* names a
/// file the server has removed. That is the answer lazyview's `source::is_missing_binlog` exists for
/// (`MissingBinlog`, the 1236 wordings for a purged or missing file), and what it drives here is
/// lazywf's host-side handling of it — `binlog_unusable` → [`Engine::on_missing_binlog`], which
/// keeps nothing of the lost position: it rebases the stream to the current position, says so in one
/// WARN naming both positions, and gives every rule its reset steps.
///
/// The outage is the `binlog` [`common::fault::FaultProxy`] refusing the port (a reader cannot advance
/// its boundary while nothing reaches it, so the position the reconnect asks for is the one the
/// purge removes); the retention window is the `PURGE` run by hand during it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn purged_binlog_under_a_reconnecting_reader_rebases_the_stream_and_resets() {
    let root = need_purge_server!();
    if !purge_server_up(&root).await {
        return;
    }
    let _turn = purge_turn().await;
    let db = Db::fresh(&root, "purgereader").await;
    shop(&db).await;
    let mock = Mock::start().await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    let steps = json!([{"for_each": "snapshot"}]);
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, selects, snapshot_keys_sql, template, reset_steps, debounce_ms) \
         VALUES ('purgereader', 'hook', 'SELECT id AS _key, status FROM orders WHERE id IN (:keys)', \
         'SELECT id AS _key FROM orders', \
         'POST /purgereader/bulk HTTP/1.1\n\n{{#each docs}}{{key}}={{doc.status}};{{/each}}', ?, 50)",
        (steps.to_string(),),
    )
    .await;
    db.trigger("purgereader", "orders", Some("{{new.id}}"), None)
        .await;
    db.exec("INSERT INTO orders VALUES (1, 1, 'new', 1), (2, 1, 'new', 2)")
        .await;

    let binp = common::fault::FaultProxy::start(&server_host(&root), "binlog", None).await;
    let mut cfg = config(&db, &[]);
    cfg.binlog_dsn = via(&root, binp.addr(), &db.schema);
    let inst = Instance::ready(cfg).await;
    wait_reset_walk_over(&inst, "purgereader").await;
    let (file, pos, _, _) = wait_for(Duration::from_secs(25), "the reader's position", || async {
        let s = db.status("purgereader").await?;
        (!s.0.is_empty()).then_some(s)
    })
    .await;
    assert!(
        pos >= 4,
        "the rule saved {file}:{pos}, below the log's first event"
    );
    wait_for(
        Duration::from_secs(25),
        "both keys before the outage",
        || async {
            let k = rendered_keys(&mock.requests(), "/purgereader/bulk");
            ["1", "2"]
                .iter()
                .all(|x| k.iter().any(|y| y == x))
                .then_some(())
        },
    )
    .await;
    inst.quiet().await;

    // The outage: the dump is cut and new connections are refused, and the engine sits on the
    // reconnect ladder with its position held. Arming once can miss it (the engine may be between
    // two rounds), so arm until the retry is seen, as the wire-fault test does.
    let conns = binp.conns();
    let base = warn_baselines(&["binlog connect failed"], &["retrying"]);
    for _ in 0..15 {
        binp.cut_all();
        binp.refuse(true);
        if binp.conns() > conns
            && warn_grew(&["binlog connect failed"], &["retrying"], &base).is_some()
        {
            break;
        }
        sleep_ms(200).await;
    }
    wait_for(
        Duration::from_secs(40),
        "the engine to retry the refused port",
        || async { (binp.conns() > conns).then_some(()) },
    )
    .await;

    // The retention window, run by hand while the reader is away. It does not return until the
    // server stopped listing the file the reader sits on.
    purge_below_current(&root, &file).await;
    let after = server_now(&db).await;
    mock.clear();
    // The baseline is taken here, with the port healed and the reconnect due: the line this test is
    // waiting for has not been printed yet, and the same words can have been printed by an earlier
    // test of this region (whose engines were down, not refused).
    let miss_base = warn_baselines(&[], &["is no longer available", "continuing from"]);
    binp.heal();

    // The connect that asks for the removed file, and the host-side handling of the answer. The
    // line carries nothing of the schema, so it is read as a growth over a baseline; what makes it
    // this test's is the position it quotes — the file this test purged — and the position it
    // rebases to, which is the file the server writes now.
    let line = wait_for(
        Duration::from_secs(60),
        "the purged-binlog WARN of the reader-open arm",
        || async {
            warn_grew(
                &[],
                &["is no longer available", "continuing from"],
                &miss_base,
            )
        },
    )
    .await;
    assert!(
        line.contains(&file)
            && line.contains("continuing from")
            && line.contains("running the reset steps"),
        "the WARN does not name the lost position and the new one: {line}"
    );
    // The rule re-reads its table: the keys whose row events were in the purged file arrive again —
    // at-least-once, which is the only promise the product makes here, and the walk's own `done:`
    // line in the status table is what says it finished.
    wait_for(
        Duration::from_secs(60),
        "both keys from the re-read",
        || async {
            let k = rendered_keys(&mock.requests(), "/purgereader/bulk");
            ["1", "2"]
                .iter()
                .all(|x| k.iter().any(|y| y == x))
                .then_some(())
        },
    )
    .await;
    let recorded = wait_for(
        Duration::from_secs(60),
        "the rule's status row after the rebase",
        || async {
            status_row(&db, "purgereader", &after)
                .await
                .filter(|(_, _, s, _)| s.starts_with("done:"))
        },
    )
    .await;
    let mut c = purge_admin(&root).await;
    let live = purge_binlog_files(&mut c).await;
    common::quit(c).await;
    assert!(
        live.contains(&recorded.0),
        "the rule sits on a file the server removed after the rebase ({}): {live:?}",
        recorded.0
    );
    // And the stream is a stream again: a key written now reaches the rule from its row events.
    db.exec("INSERT INTO orders VALUES (3, 1, 'new', 3)").await;
    wait_for(
        Duration::from_secs(30),
        "the key after the rebase",
        || async {
            rendered_keys(&mock.requests(), "/purgereader/bulk")
                .contains(&"3".to_string())
                .then_some(())
        },
    )
    .await;
    inst.quiet().await;
    inst.stop().await;
}

/// The stream itself dies on the wire three different ways and the engine comes back from each
/// without losing its position: a dump connection reset under it, a port that refuses the
/// reconnect outright, and a connection that stays open but says nothing at all.
///
/// Only the binlog connection goes through the proxy (`binlog_dsn`), so the engine's queries,
/// status writes and instance lock keep running while the stream is broken: what is under test is
/// the reconnect loop, not the server. The three WARNs here carry nothing of the test's own, so
/// each is read as a growth over a baseline (`warn_baselines` / `warn_grew`) and the claim itself
/// rests on what the test owns — the proxy's own counters, and the key the mock answered after
/// every fault was healed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_binlog_stream_recovers_from_wire_faults() {
    let root = need_db!();
    let db = Db::fresh(&root, "streamfault").await;
    shop(&db).await;
    let mock = Mock::start().await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    db.exec("INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES ('faulto', 'hook', 'POST /faulto HTTP/1.1\n\n{{join keys \",\"}}', 50)")
        .await;
    db.trigger("faulto", "orders", Some("{{new.id}}"), None)
        .await;

    let binp = common::fault::FaultProxy::start(&server_host(&root), "binlog", None).await;
    let mut cfg = config(&db, &[]);
    cfg.binlog_dsn = via(&root, binp.addr(), &db.schema);
    let inst = Instance::ready(cfg).await;
    db.exec("INSERT INTO orders VALUES (1, 1, 'new', 1)").await;
    wait_for(
        Duration::from_secs(20),
        "the stream through the proxy",
        || async { (fired(&mock.requests(), "/faulto") == ["1"]).then_some(()) },
    )
    .await;
    assert!(
        binp.conns() >= 1,
        "the engine never connected through the proxy"
    );

    // 1. The dump connection is reset while the stream is up. The reader's error says nothing
    //    about the position, so the engine reconnects from where it stood. `conns` counts every
    //    connection this proxy accepted, refused ones included, and only this test's engine dials
    //    this port, so a number that grows is the engine retrying — not another test's WARN.
    let conns = binp.conns();
    let base = warn_baselines(&["binlog stream error"], DEAD_CONNECTION);
    binp.cut_all();
    let line = wait_for(Duration::from_secs(30), "the stream-error WARN", || async {
        warn_grew(&["binlog stream error"], DEAD_CONNECTION, &base)
    })
    .await;
    assert!(line.contains("reconnecting"), "{line}");
    wait_for(
        Duration::from_secs(30),
        "the engine to retry the cut port",
        || async { (binp.conns() > conns).then_some(binp.conns()) },
    )
    .await;
    binp.heal();
    db.exec("INSERT INTO orders VALUES (2, 1, 'new', 1)").await;
    wait_for(
        Duration::from_secs(30),
        "the key after the reset",
        || async { (fired(&mock.requests(), "/faulto").contains(&"2".to_string())).then_some(()) },
    )
    .await;

    // 2. The port refuses: the reconnect itself fails and the position is kept, so the engine
    //    retries with the capped backoff until the port answers again.
    let conns = binp.conns();
    let base = warn_baselines(&["binlog connect failed"], DEAD_CONNECTION);
    // Reset whatever connection the engine raised in the recovery above and keep refusing new
    // ones. The engine sits in a pause after the previous fault, so arming once can miss it.
    for _ in 0..15 {
        binp.cut_all();
        binp.refuse(true);
        if warn_grew(&["binlog connect failed"], DEAD_CONNECTION, &base).is_some() {
            break;
        }
        sleep_ms(200).await;
    }
    let line = wait_for(
        Duration::from_secs(40),
        "the connect-failed WARN",
        || async { warn_grew(&["binlog connect failed"], DEAD_CONNECTION, &base) },
    )
    .await;
    assert!(line.contains("retrying"), "{line}");
    assert!(
        binp.conns() > conns,
        "the engine never retried the refused port ({} connections at the proxy since \
         arming: {conns})",
        binp.conns() - conns
    );
    binp.heal();
    db.exec("INSERT INTO orders VALUES (3, 1, 'new', 1)").await;
    wait_for(
        Duration::from_secs(30),
        "the key after the refused port",
        || async { (fired(&mock.requests(), "/faulto").contains(&"3".to_string())).then_some(()) },
    )
    .await;

    // 3. The connection stays open and goes silent: past the silence window the engine stops
    //    trusting it and reconnects (the window is max(3 x heartbeat, 15 s), so this phase is
    //    the slow one and sits last; a stalled proxy still counts the connect it freezes).
    let conns = binp.conns();
    let base = warn_baselines(&["no binlog event or heartbeat"], &["reconnecting"]);
    binp.stall(true);
    let line = wait_for(
        Duration::from_secs(90),
        "the silence WARN (the window is max(3 x heartbeat, 15 s))",
        || async { warn_grew(&["no binlog event or heartbeat"], &["reconnecting"], &base) },
    )
    .await;
    assert!(line.contains("no binlog event or heartbeat"), "{line}");
    wait_for(
        Duration::from_secs(60),
        "the engine to drop the silent connection and dial again",
        || async { (binp.conns() > conns).then_some(binp.conns()) },
    )
    .await;
    binp.heal();
    db.exec("INSERT INTO orders VALUES (4, 1, 'new', 1)").await;
    wait_for(
        Duration::from_secs(40),
        "the key after the silence",
        || async { (fired(&mock.requests(), "/faulto").contains(&"4".to_string())).then_some(()) },
    )
    .await;

    inst.quiet().await;
    inst.stop().await;
}

/// The catalog-lookup fault end to end: the round ends at the boundary, and the WARN of it
/// names the table once per (table, error kind). Mirrors lazyview #517's operator-facing half
/// (its unit half is `a_failing_catalog_lookup_names_the_table_once_per_error_kind` in
/// `src/tests/engine.rs`, and the loop's re-read is
/// `a_failed_item_ends_the_round_and_rereads_from_the_boundary` in
/// `src/tests/engine_undecodable_tests.rs`).
///
/// A watched table whose `TABLE_MAP` catalog read cannot answer — here a stalled control
/// connection, the suite's standard fault — earns exactly one WARN per (table, error kind)
/// naming both, and costs the table nothing but the wait: the round ends where the failed item
/// stands, the reader is dialed again at the boundary, and the rows behind that `TABLE_MAP` are
/// marked on the round that finally gets its answer. Rows 2 and 3 below are the point of the
/// test: written while the fault stood, they arrive at the target only after the heal, which is
/// what a re-read means. (What they used to cost: the round carried on reading, the commit moved
/// the position past rows that had no route to mark, and no re-read ever came — see
/// `OnFail::Reread` (src/engine.rs).)
///
/// The witness that the same transaction really was read again is the loop's own retry WARN,
/// which stays exactly as it is: it carries no schema and no rule, so attribution rides on its
/// `what`, "reading the columns of the watched table" — the catalog read's own timeout text,
/// which no other test in this binary stalls. Between the re-reads the latch's line must stay at
/// one; a read that answers the table drops the latch, so the next outage of the very same kind
/// is a fresh line — round two here.
///
/// Only the control DSN goes through the proxy: the binlog stream stays direct so the events
/// still arrive (and the DDL that invalidates the cached layouts still lands through the stall),
/// and the query pool stays direct so the fired action is not itself the stalled thing. The
/// stall therefore catches exactly one question: the columns read at the `TABLE_MAP` boundary.
/// Every attempt stacks the timeouts it owns — the statement's, and the bounded heal behind an
/// unanswering connection — which is why the waits below are generous; none of them comes near
/// the ten attempts that would end the run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_catalog_lookup_names_the_table_once_per_error_kind() {
    let root = need_db!();
    let db = Db::fresh(&root, "catwarn").await;
    shop(&db).await;
    db.exec("CREATE TABLE items (id INT PRIMARY KEY, name VARCHAR(50))")
        .await;
    let mock = Mock::start().await;
    db.target("hook", "http", &mock.url(), None, "{}").await;
    db.exec("INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES ('catw', 'hook', 'POST /catw HTTP/1.1\n\n{{join keys \",\"}}', 50)")
        .await;
    db.trigger("catw", "items", Some("{{new.id}}"), None).await;

    let mainp = common::fault::FaultProxy::start(&server_host(&root), "main", None).await;
    let mut cfg = config(&db, &[]);
    cfg.dsn = via(&root, mainp.addr(), &db.schema);
    let inst = Instance::ready(cfg).await;

    // Warm the route: the columns read answers (directly, before any fault) and the table's
    // latch — nothing latched yet — sits on its free path.
    db.exec("INSERT INTO items VALUES (1, 'a')").await;
    wait_for(
        Duration::from_secs(30),
        "the first key through a healthy catalog",
        || async { (fired(&mock.requests(), "/catw") == ["1"]).then_some(()) },
    )
    .await;
    assert!(
        warn_lines_in(&db, &["catalog lookup for"]).is_empty(),
        "a healthy read writes no catalog-failure line"
    );

    let retry_warns = || {
        warn_lines(&[
            "processing a binlog event",
            "reading the columns of the watched table",
        ])
    };
    let catalog_line = || warn_lines_in(&db, &["catalog lookup for", "`items`"]);

    // Round 1. The stall parks every control statement; the ALTER arrives through the direct
    // binlog and drops the cached layout and route, so the TABLE_MAP of the transaction behind it
    // asks the catalog again — and that is the question the stall catches.
    mainp.stall(true);
    db.exec("ALTER TABLE items ADD COLUMN note VARCHAR(16) NULL")
        .await;
    db.exec("INSERT INTO items VALUES (2, 'b', NULL)").await;
    let line = wait_for(
        Duration::from_secs(90),
        "the catalog-failure WARN (one control timeout is 10 s)",
        || async { catalog_line().first().cloned() },
    )
    .await;
    assert!(
        line.contains(&format!("`{}`.`items`", db.schema)),
        "the line names the table: {line}"
    );
    assert!(
        line.contains("did not answer within"),
        "the line names the kind: {line}"
    );
    // The transaction is read again at the boundary: the loop's second WARN of the same fault is
    // the witness. The unit test pins the 200-repeat case; this is the same latch across the
    // rounds a real outage forces.
    wait_for(
        Duration::from_secs(150),
        "the second round read from the same boundary",
        || async { (retry_warns().len() >= 2).then_some(()) },
    )
    .await;
    assert_eq!(
        catalog_line().len(),
        1,
        "one line per (table, kind), not one per re-read: {:?}",
        catalog_line()
    );
    // And the rows behind the failed TABLE_MAP are held, not passed: nothing of theirs has
    // reached the target while the fault stands, which is the half that was broken.
    assert!(
        !fired(&mock.requests(), "/catw").contains(&"2".to_string()),
        "an unread transaction marks nothing: {:?}",
        fired(&mock.requests(), "/catw")
    );
    mainp.heal();
    // Every key behind the failed TABLE_MAP arrives, because the round is read again: these are
    // the keys the old continue-without-re-read lost.
    wait_for(
        Duration::from_secs(120),
        "the key written behind the failed TABLE_MAP",
        || async { (fired(&mock.requests(), "/catw").contains(&"2".to_string())).then_some(()) },
    )
    .await;

    // Round 2. The answered read above dropped the table's latch, so when the SAME kind returns
    // the operator must hear about it again rather than inherit silence from the last outage.
    // Stall first, then invalidate, so the TABLE_MAP behind the ALTER is the one that asks the
    // stalled question.
    mainp.stall(true);
    db.exec("ALTER TABLE items ADD COLUMN note2 VARCHAR(16) NULL")
        .await;
    db.exec("INSERT INTO items VALUES (3, 'c', NULL, NULL)")
        .await;
    let second = wait_for(
        Duration::from_secs(150),
        "a second line for the same (table, kind) — re-armed by the answer",
        || async {
            let lines = catalog_line();
            (lines.len() == 2).then(|| lines[1].clone())
        },
    )
    .await;
    assert!(
        second.contains(&format!("`{}`.`items`", db.schema))
            && second.contains("did not answer within"),
        "the re-armed line names the same table and kind: {second}"
    );
    mainp.heal();
    wait_for(
        Duration::from_secs(120),
        "the key behind the second fault",
        || async { (fired(&mock.requests(), "/catw").contains(&"3".to_string())).then_some(()) },
    )
    .await;
    assert_eq!(
        catalog_line().len(),
        2,
        "two faults, two lines: one per (table, kind) per outage, never per re-read"
    );

    inst.quiet().await;
    inst.stop().await;
}

// Two more tests of this section were written, run, and removed on what the servers answered —
// not on doubt about the product, and not on the assertion being inconvenient. They asked a
// replica question of the *server*: that a second dump thread registering a `server_id` an
// incumbent already holds is turned away, MySQL with 1236 ("A slave with the same
// server_uuid/server_id as this slave has connected to the master") and MariaDB with 4052
// (ER_SLAVE_SAME_ID). On that answer the rest followed: the engine, refused on an id it had not
// been given, rolls a new one (`reroll_server_id`, src/engine.rs:1943), and refused on the id its
// operator gave it, keeps that id, says so ("another replica connects with the same server id; set
// a unique LAZYWF_SERVER_ID", src/engine.rs:1947), and retries.
//
// Neither server here answers that way. Both let the newcomer register, and both dump threads then
// read the log: the engine streamed on the duplicated id for the whole window of each test, and
// nothing from that chain appears anywhere in either log — no 1236, no 4052, no "same server_uuid",
// not the WARN the refusal path writes — although every line the engines of both schemas wrote is
// in them. The positions are the ones each engine's own start banner reported, read from the log of
// the job that ran against the server that printed them (run 45045903180: the
// `integration (MySQL 8.4.13 (LTS), MariaDB 10.11.19 (LTS) + targets)` job for MySQL, the
// `integration (MariaDB 10.6.28 (AWS-only))` job for MariaDB):
//
//   MySQL 8.4.13     rival holds the engine's id:   streamed at binlog.000003:260320
//                    rival holds a fixed id:        streamed at binlog.000003:30817
//   MariaDB 10.6.28  rival holds the engine's id:   streamed at mysql-bin.000002:369998
//                    rival holds a fixed id:        streamed at mysql-bin.000002:21940
//
// (MariaDB 10.11.19 is not in that list, and the reason is worth keeping: `make test-e2e-all` stops
// at the first red, and at the head that still carried these two tests only one binary run happened
// in that job — one `test result:` line, and `binlog.000003` names and no `mysql-bin.` ones — so the
// pair was answered by MySQL 8.4.13 and never reached 10.11.19. The four tests that do ship run
// against 10.11.19 (the same job is green there, `96 passed; 0 failed; 2 ignored` twice over), but
// none of them asks the server the duplicate-id question, so nothing here claims to know how
// 10.11.19 answers it.)
//
// So what is untested, named and counted rather than left as a passing test that proves less than it
// reads as: the roll on a refused unfixed id (src/engine.rs:1943), and the refusal of a fixed id
// that keeps retrying (src/source/mod.rs:750 and src/engine.rs:1947). Both are servers that do not
// collide, and no test can make a server collide; for them to be reachable the server would have to
// answer `get_binlog_stream` (src/binlog/stream.rs:258) with a duplicate-id error, which is exactly
// what it does not do. A probe that would settle what the servers do answer is designed but not
// run: open the product's own `binlog::BinlogReader` twice with one `server_id` from the active
// log's start with a heartbeat, take the source's own `@@server_id` from the server rather than
// assume it, and print `SHOW REPLICAS`/`SHOW SLAVE HOSTS` before and after each attempt so the
// server itself says which ids registered and whether the incumbent survived. It is not in the tree
// because nothing in CI runs an `#[ignore]`d test, so it could only ever be run by hand, and a
// witness nobody can re-run is not evidence.
//
// The two arms that need a purged binlog (`on_missing_binlog`, src/engine.rs:1312, and `rebase`,
// src/engine.rs:1273) are out of a test's reach for the same kind of reason, and the reason is the
// point: no test can cause it. A test cannot delete from the server's log, and these servers expire
// it on their own schedule, so nothing here can put a stored coordinate behind the end of the log.
// That is a statement about what a test on a shared server may do, not about the code — nothing here
// says those arms are unreachable in production, and they are listed as a gap rather than tested.
//
// The gap closed on 2026-12-11 (backlog C-9, the owner's approval of a throwaway container), and the
// sentence above stands as what it always meant: on *these* servers, the shared `mysql84` and
// `mariadb1011`, no test purges anything. What reaches the arms is the region above, "purged binlog,
// on a server to destroy": `purged_binlog_under_a_reconnecting_reader_rebases_the_stream_and_resets`
// runs a real `PURGE BINARY LOGS` against the compose service `mysql84purge` and drives
// `on_missing_binlog` and `rebase` from the server's own 1236 (`make test-e2e-purge`).

/// Per-rule `source_lag_seconds`: the honest distance on the **source's** clock, where the
/// local-clock `lag_ms` and `stream_lag_ms` keep their old meanings untouched (the ported
/// `SourceClock`). Three states, in order: a caught-up rule reads 0 and stays 0 while an
/// unwatched table keeps producing rows events (they are not the rule's business and must not
/// move its head); a rule whose sink refuses the flush ages by the real seconds the source has
/// been ahead, on `/status` and on `lazywf_source_lag_seconds` alike, while the stream itself
/// keeps proving its head (heartbeats arrive — the backlog is the rule's, not the reader's); and
/// when the sink recovers the reading returns to 0. Condition-based throughout: no sleeps that
/// stand in for observations, and nothing asserts a number that only a wall clock can hit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn source_lag_ages_a_stuck_rule_and_reads_zero_when_caught_up() {
    let root = need_db!();
    let db = Db::fresh(&root, "src_lag").await;
    shop(&db).await;
    // A table no rule reads: its rows events must leave every rule's head where it stands.
    db.exec("CREATE TABLE items (id INT PRIMARY KEY, note VARCHAR(50))")
        .await;
    let mock = Mock::start().await;
    mock.respond(|_| (200, r#"{"errors":false,"items":[]}"#.into()));
    order_rule(&db, &mock).await;
    let metrics = Arc::new(lazy_wire_fire::metrics::Metrics::default());
    let inst = Instance::ready_with_metrics(config(&db, &[]), metrics.clone()).await;

    let rule_lag = || -> u64 {
        inst.health.status()["rules"]["orders"]["source_lag_seconds"]
            .as_u64()
            .expect("source_lag_seconds on the rule's /status summary")
    };
    let gauge = || -> u64 {
        metrics
            .render()
            .lines()
            .find_map(|l| l.strip_prefix("lazywf_source_lag_seconds{rule=\"orders\"} "))
            .and_then(|v| v.trim().parse().ok())
            .expect("the source-lag gauge is on the exposition")
    };

    // (1) Caught up: a real row delivered, the rule quiet — and then a little over two
    // heartbeat periods of rows on the unwatched table. The clock does not chase them:
    // only the rows of tables the rule reads feed its head.
    db.exec("INSERT INTO customers VALUES (1, 'Ann')").await;
    db.exec("INSERT INTO orders VALUES (10, 1, 'new', 12.50)")
        .await;
    wait_for(
        Duration::from_secs(20),
        "orders 10 delivered from its row events",
        || async {
            last_docs(&mock.requests())
                .get("10")
                .cloned()
                .flatten()
                .filter(|d| d["status"] == "new")
        },
    )
    .await;
    inst.quiet().await;
    // Zero arrives with the first heartbeat after the last watched row (the head is proven,
    // not assumed): wait for the reading, never sleep toward it.
    wait_for(
        Duration::from_secs(10),
        "the caught-up rule reads zero on /status",
        || async { (rule_lag() == 0).then_some(()) },
    )
    .await;
    let start = std::time::Instant::now();
    let mut n = 0;
    while start.elapsed() < Duration::from_millis(2600) {
        n += 1;
        db.exec(&format!("INSERT INTO items VALUES ({n}, 'unwatched')"))
            .await;
    }
    // And then the reading is *waited for*, not read once — which is the same rule the wait above
    // follows, and the reason this assert once reported the box instead of the product.
    // `source_lag_seconds` is 0 only in a publish that could prove the stream stood at the source's
    // head (`lag_with`: the rule settled, the reader reading, nothing left unread, the rule caught
    // up with what it was fed, and the head — a heartbeat's position, or the second proof, a rows
    // event of ANY table logged within the heartbeat period). One publish without that proof says
    // `now − applied` truthfully, and after two and a half seconds of unwatched INSERTs that is the
    // age of the last *watched* row: it read 4 on a runner whose dump thread was itself behind
    // (MySQL 9.7.4, CI run 46891603692 attempt 1, one status tick after the last insert) — an honest
    // number about the moment it was published, and nothing about the rule's head.
    //
    // So the unwatched table keeps being written until a publish answers 0: a source that never goes
    // quiet is what the second head proof needs, and it is the state the claim speaks of. That is
    // also what keeps the teeth — were a rows event of an unwatched table ever to move the head the
    // rules chase, `fed_ts` would sit above what the rule applied for exactly as long as the table
    // is being written, no publish in this window would read 0, and the wait would say so, instead
    // of one read passing on a quiet moment bought after the traffic stopped.
    //
    // The budget is a minute because the head is the server's to give, not the test's to demand:
    // the other tests of this file share this binlog, so a publish also needs no half-read
    // transaction of ANY schema in the reader's hand (`pending_read`) and a rows event read inside
    // the heartbeat period, and on a loaded runner the dump thread spends some seconds draining the
    // traffic it fell behind. That is the same honest reading the assert used to take as a failure,
    // so it is waited out rather than asserted through.
    let worst = std::cell::Cell::new(0u64);
    // Where the timed traffic above left the counter, so the summary can tell the two writes apart:
    // what the part (1) traffic wrote and what this wait had to add to earn its zero.
    let written = n;
    let seen = wait_for(
        Duration::from_secs(60),
        "the caught-up rule to read zero on /status while the unwatched table keeps being written \
         (the reading is 0 only in a publish that proves the stream's head, so a rule whose head an \
         unwatched rows event moved never gets one)",
        || {
            // `n` moves in the closure body, not in the future: an `FnMut` cannot lend a captured
            // `&mut` to a future that outlives one call.
            n += 1;
            let id = n;
            let db = &db;
            let worst = &worst;
            async move {
                db.exec(&format!("INSERT INTO items VALUES ({id}, 'unwatched')"))
                    .await;
                let l = rule_lag();
                worst.set(worst.get().max(l));
                (l == 0).then_some(id)
            }
        },
    )
    .await;
    eprintln!(
        "source lag: {seen} rows events of the unwatched table were written while the rule sat \
         caught up — {extra} of them by this wait, which keeps the source moving because a source \
         that goes quiet is a publish with no head proof — before one read 0; the highest reading \
         any publish carried on the way was {high} (a publish that cannot prove the head reports \
         the age of the last watched row, which is what this test once mistook for the rule's head)",
        extra = seen - written,
        high = worst.get(),
    );

    // (2) Stuck: the sink refuses, and one watched row arrives. The source is now ahead of
    // the rule for as long as the refusal lasts, and the reading shows exactly that — the
    // age of the head the rule has not been allowed to apply, growing with the stall.
    mock.respond(|_| (500, r#"{"errors":true}"#.into()));
    db.exec("INSERT INTO orders VALUES (11, 1, 'stuck', 5.00)")
        .await;
    wait_for(
        Duration::from_secs(30),
        "the stuck rule ages on the source's clock with its keys held back",
        || async {
            let s = inst.health.status();
            let r = &s["rules"]["orders"];
            (r["source_lag_seconds"].as_u64() >= Some(2)
                && gauge() >= 2
                && (r["pending_keys"].as_u64() > Some(0) || r["firing"] == true))
                .then_some(())
        },
    )
    .await;
    let s = inst.health.status();
    assert!(
        s["stream_lag_ms"].as_u64().unwrap_or(u64::MAX) < 2_000,
        "the stream itself lost its head (the reader's own distance must stay a \
         heartbeat's width while only the rule is stuck): {s}"
    );
    assert!(
        s["rules"]["orders"]["source_lag_seconds"].as_u64() >= Some(2),
        "the stuck rule did not age on /status: {s}"
    );

    // (3) Recovered: the keys go through, and both readings return to zero — the same
    // `0` the caught-up rule read before the stall, for the same reason.
    mock.respond(|_| (200, r#"{"errors":false,"items":[]}"#.into()));
    wait_for(
        Duration::from_secs(30),
        "the stuck row delivered after the sink recovered",
        || async {
            last_docs(&mock.requests())
                .get("11")
                .cloned()
                .flatten()
                .filter(|d| d["status"] == "stuck")
        },
    )
    .await;
    inst.quiet().await;
    wait_for(
        Duration::from_secs(10),
        "the recovered rule reads zero again",
        || async { (rule_lag() == 0).then_some(()) },
    )
    .await;
    wait_for(
        Duration::from_secs(10),
        "the gauge settles at zero with the status line",
        || async { (gauge() == 0).then_some(()) },
    )
    .await;
    assert_eq!(
        inst.health.status()["rules"]["orders"]["pending_keys"].as_u64(),
        Some(0),
        "keys still pending while the readings say caught up"
    );
    inst.stop().await;
}

// ── keys whose binlog bytes are not UTF-8 (backlog B-1) ─────────────────────────────
//
// A row image carries each key column in the bytes of the column's own charset, and
// `rows::convert` renders it as text before the key template and the keys_sql parameters
// ever see it. What a key column's bytes make of that rendering is what these probes pin:
// the rule is created before its first row, so every key here arrives through the binlog.

/// The `items` rule of the key-charset probes: one select with an `_op` column, so a key
/// no select returns a row for is a delete (the merger's contract, `Merger::finish`).
async fn charset_rule(db: &Db, mock: &Mock, select: &str) {
    db.target(
        "search",
        "http",
        &mock.url(),
        Some("JSON_CONTAINS(body, 'false', '$.errors')"),
        "{}",
    )
    .await;
    let selects = json!([select]);
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, selects, template, debounce_ms, max_delay_ms) VALUES ('items', 'search', ?, ?, 500, 2000)",
        (selects.to_string(), BULK),
    )
    .await;
    db.trigger("items", "items", Some("{{new.code}}"), None)
        .await;
}

/// A rule named `name` keyed by `key` on `table`, with one select carrying an `_op`
/// column — `charset_rule` for a table other than `items`.
async fn keyed_rule(db: &Db, mock: &Mock, name: &str, table: &str, key: &str, select: &str) {
    db.target(
        "search",
        "http",
        &mock.url(),
        Some("JSON_CONTAINS(body, 'false', '$.errors')"),
        "{}",
    )
    .await;
    bulk_rule(db, name, table, key, select).await;
}

/// The rule and its trigger of [`keyed_rule`], over the `search` target that helper created:
/// several rules of one probe share that one endpoint, the way several rules of one installation
/// share one OpenSearch.
async fn bulk_rule(db: &Db, name: &str, table: &str, key: &str, select: &str) {
    let selects = json!([select]);
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, selects, template, debounce_ms, max_delay_ms) VALUES (?, 'search', ?, ?, 500, 2000)",
        (name, selects.to_string(), BULK),
    )
    .await;
    db.trigger(name, table, Some(key), None).await;
}

/// Every key the mock has seen in a `_bulk` body: the `_id` of an update line or a delete line.
/// `Mock::keys_received` reads the keys a template renders with `{{join keys ","}}`, which the
/// `_bulk` template does not, so what a key really was is read out of the actions themselves.
fn bulk_keys(reqs: &[Req]) -> std::collections::BTreeSet<String> {
    reqs.iter()
        .flat_map(|r| r.ndjson())
        .filter_map(|l| {
            l.get("update")
                .or_else(|| l.get("delete"))
                .and_then(|d| d["_id"].as_str().map(String::from))
        })
        .collect()
}

/// The keys that arrived at the mock in `{"delete":...}` lines.
fn deleted_keys(reqs: &[Req]) -> Vec<String> {
    reqs.iter()
        .flat_map(|r| r.ndjson())
        .filter_map(|l| {
            l.get("delete")
                .and_then(|d| d["_id"].as_str().map(String::from))
        })
        .collect()
}

/// A latin1 key: 0xC9 in the binlog is `É` in cp1252, which is what MySQL's latin1 is.
/// The row lives throughout: its document must follow the row, and nothing may delete it.
/// The wrong outcome this catches (measured on main, 2026-11-27): the key bytes lose to
/// `String::from_utf8_lossy` (`rows::convert` → `docs::to_json_ref`), so the binlog side
/// marks U+FFFD, the select binds the replacement characters, matches nothing, and the
/// merger reads a missing row as a delete — the target deletes the document of a live row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn latin1_key_follows_the_row() {
    let root = need_db!();
    let db = Db::fresh(&root, "keylatin1").await;
    db.exec("CREATE TABLE items (code VARCHAR(20) CHARACTER SET latin1 NOT NULL PRIMARY KEY, qty INT NOT NULL) ENGINE=InnoDB")
        .await;
    tables(&db).await;
    let mock = Mock::start().await;
    mock.respond(|_| (200, r#"{"errors":false,"items":[]}"#.into()));
    charset_rule(
        &db,
        &mock,
        "SELECT code AS _key, qty AS qty, IF(qty < 0, 'delete', NULL) AS _op \
         FROM items WHERE code IN (:keys)",
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;

    db.exec("INSERT INTO items VALUES ('É', 1)").await;
    db.tick().await;
    let hex: Vec<(String,)> = db.query("SELECT HEX(code) FROM items").await;
    assert_eq!(
        hex[0].0, "C9",
        "the column must hold latin1's single byte for É"
    );

    let upsert = |qty: i64| {
        let mock = &mock;
        move || async move {
            let reqs = mock.requests();
            let dels = deleted_keys(&reqs);
            assert!(
                dels.is_empty(),
                "a live row's document was deleted: {dels:?} (keys seen: {:?})",
                bulk_keys(&reqs)
            );
            last_docs(&reqs)
                .get("É")
                .cloned()
                .flatten()
                .filter(|v| v["qty"] == json!(qty))
        }
    };
    wait_for(
        Duration::from_secs(15),
        "the upsert of É at qty 1",
        upsert(1),
    )
    .await;
    db.exec("UPDATE items SET qty = 2 WHERE code = 'É'").await;
    db.tick().await;
    wait_for(
        Duration::from_secs(15),
        "the upsert of É at qty 2",
        upsert(2),
    )
    .await;
    assert_eq!(
        last_docs(&mock.requests()).get("É").cloned().flatten(),
        Some(json!({"qty": 2})),
        "the document of the latin1 key"
    );
    inst.stop().await;
}

/// A key in a charset lazywf has no table for, holding bytes no decoder reads as text: the
/// guard at the decode point drops it, so the row costs the target nothing at all — no
/// `keys_sql` lookup, no document, no delete. The ASCII row of the same table, written and
/// deleted beside it, proves the rule is running: its keys and its delete arrive as they
/// always did. (Measured on main: the key lost to `String::from_utf8_lossy`, the select bound
/// the replacement characters and matched nothing, so the merger read a missing row as a
/// delete — and a DELETE of such a row could carry another row's key.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unreadable_key_never_reaches_the_target() {
    let root = need_db!();
    let db = Db::fresh(&root, "keylatin2").await;
    db.exec(
        "CREATE TABLE items (id INT PRIMARY KEY, \
         code VARCHAR(20) CHARACTER SET latin2 NOT NULL, qty INT NOT NULL) ENGINE=InnoDB",
    )
    .await;
    tables(&db).await;
    let mock = Mock::start().await;
    mock.respond(|_| (200, r#"{"errors":false,"items":[]}"#.into()));
    charset_rule(
        &db,
        &mock,
        "SELECT code AS _key, qty AS qty, IF(qty < 0, 'delete', NULL) AS _op \
         FROM items WHERE code IN (:keys)",
    )
    .await;

    // What this test proves rests on two facts about the server, checked rather than assumed:
    // the column really is latin2, and the row really holds a byte no UTF-8 decoder reads. If
    // either stopped holding, the test would have nothing to say — so it says so here instead
    // of passing quietly.
    let cs: Vec<(Option<String>,)> = db
        .query(
            "SELECT CHARACTER_SET_NAME FROM information_schema.COLUMNS \
             WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'items' AND COLUMN_NAME = 'code'",
        )
        .await;
    assert_eq!(
        cs.first().and_then(|r| r.0.as_deref()),
        Some("latin2"),
        "the column's charset is what decides the decoding, and this case is latin2's"
    );
    let inst = Instance::ready(config(&db, &[])).await;
    // 0xB5 is latin2's `đ`: one byte, no valid UTF-8 sequence begins with it
    db.exec("INSERT INTO items (id, code, qty) VALUES (1, _latin2 0xB5, 5)")
        .await;
    db.exec("INSERT INTO items (id, code, qty) VALUES (2, 'plain', 6)")
        .await;
    let hex: Vec<(String,)> = db.query("SELECT HEX(code) FROM items ORDER BY id").await;
    assert_eq!(hex[0].0, "B5", "the row must hold latin2's own byte");
    assert_eq!(hex[1].0, "706C61696E", "the ASCII row is its own bytes");
    db.tick().await;

    // The row the decoder can read: written, and deleted, exactly as any other.
    let docs = wait_for(
        Duration::from_secs(15),
        "the upsert of the readable row",
        || async {
            let got = last_docs(&mock.requests());
            (got.get("plain").cloned().flatten().is_some()).then_some(got)
        },
    )
    .await;
    assert_eq!(
        docs.get("plain").cloned().flatten(),
        Some(json!({"qty": 6})),
        "the document of the readable row"
    );
    // The rule says why the other row marked nothing: waiting for the report is also how the
    // test knows that row was read at all, so what follows is not a race the unreadable key
    // could win by arriving late.
    let err = wait_for(
        Duration::from_secs(15),
        "the refusal of the unreadable key",
        || async { db.status("items").await.and_then(|s| s.3) },
    )
    .await;
    println!("keylatin2 last_error: {err}");
    for want in [
        "items",
        "`code`",
        "varchar",
        "replacement character",
        "lazy-wire-fire marks no key",
        "lookup",
    ] {
        assert!(err.contains(want), "the refusal says {err:?}, not `{want}`");
    }
    // The unreadable row marks nothing: no key of it, and no key of the decoder's own
    // characters either — the whole target log is the readable row's.
    let seen = bulk_keys(&mock.requests());
    assert!(
        seen.iter()
            .all(|k| !k.contains(char::REPLACEMENT_CHARACTER)),
        "a key of the decoder's own characters reached the target: {seen:?}"
    );
    assert_eq!(
        seen.iter().map(String::as_str).collect::<Vec<_>>(),
        vec!["plain"],
        "the unreadable row marked {seen:?}"
    );

    // Both rows go: the readable one's delete arrives under its own key, and the unreadable
    // one still costs nothing — no delete of its invented key, and no delete of anyone else's.
    mock.clear();
    db.exec("DELETE FROM items WHERE id IN (1, 2)").await;
    db.tick().await;
    let dels = wait_for(
        Duration::from_secs(15),
        "the delete of the readable row",
        || async {
            let d: Vec<String> = deleted_keys(&mock.requests())
                .into_iter()
                .filter(|k| k == "plain")
                .collect();
            (!d.is_empty()).then_some(d)
        },
    )
    .await;
    assert_eq!(dels, vec!["plain".to_string()]);
    sleep_ms(2_000).await;
    let dels = deleted_keys(&mock.requests());
    assert_eq!(
        dels,
        vec!["plain".to_string()],
        "the unreadable row's DELETE went out too, or carried another key"
    );
    inst.stop().await;
}

/// A utf8mb4 key is its own UTF-8 in the binlog, so the key path must not change a byte
/// of it: this pins what works today against the charset decoding of the fix.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn utf8mb4_key_follows_the_row() {
    let root = need_db!();
    let db = Db::fresh(&root, "keyutf8mb4").await;
    db.exec("CREATE TABLE items (code VARCHAR(20) CHARACTER SET utf8mb4 NOT NULL PRIMARY KEY, qty INT NOT NULL) ENGINE=InnoDB")
        .await;
    tables(&db).await;
    let mock = Mock::start().await;
    mock.respond(|_| (200, r#"{"errors":false,"items":[]}"#.into()));
    charset_rule(
        &db,
        &mock,
        "SELECT code AS _key, qty AS qty, IF(qty < 0, 'delete', NULL) AS _op \
         FROM items WHERE code IN (:keys)",
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;

    db.exec("INSERT INTO items VALUES ('É😀', 1)").await;
    db.tick().await;
    let hex: Vec<(String,)> = db.query("SELECT HEX(code) FROM items").await;
    assert_eq!(hex[0].0, "C389F09F9880", "the column holds the key's UTF-8");

    let upsert = |qty: i64| {
        let mock = &mock;
        move || async move {
            let reqs = mock.requests();
            let dels = deleted_keys(&reqs);
            assert!(
                dels.is_empty(),
                "a live row's document was deleted: {dels:?} (keys seen: {:?})",
                bulk_keys(&reqs)
            );
            last_docs(&reqs)
                .get("É😀")
                .cloned()
                .flatten()
                .filter(|v| v["qty"] == json!(qty))
        }
    };
    wait_for(
        Duration::from_secs(15),
        "the upsert of É😀 at qty 1",
        upsert(1),
    )
    .await;
    db.exec("UPDATE items SET qty = 2 WHERE code = 'É😀'").await;
    db.tick().await;
    wait_for(
        Duration::from_secs(15),
        "the upsert of É😀 at qty 2",
        upsert(2),
    )
    .await;
    assert_eq!(
        last_docs(&mock.requests()).get("É😀").cloned().flatten(),
        Some(json!({"qty": 2})),
        "the document of the utf8mb4 key"
    );
    inst.stop().await;
}

/// The bytes of a `BINARY(16)` key, named the way SQL names them: the key is the column's
/// bytes as the UPPERCASE hex text `HEX()` returns, and that text is the key everywhere
/// downstream — the dedup buffer, the target's document key, the template's `keys` and
/// `docs[].key`. Its `:keys` go to the user's statement through `UNHEX(?)`, so
/// `WHERE code IN (:keys)` matches the binary column as the user wrote it and the `_key` the
/// statement returns comes back as the same hex text. #232 refused such a key (the lossy
/// render made 0xF0..0xFF replacement characters: the key marked nothing, its select matched
/// no row, and a DELETE removed a live row's document); lazyview #394 answered the same bytes
/// as hex, and this is lazywf following it. A UUID is the shape this column really holds,
/// written on each server's own spelling of the function.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn binary_key_keys_as_hex() {
    let root = need_db!();
    let db = Db::fresh(&root, "keybinhex").await;
    db.exec(
        "CREATE TABLE items (code BINARY(16) NOT NULL PRIMARY KEY, qty INT NOT NULL) ENGINE=InnoDB",
    )
    .await;
    tables(&db).await;
    let mariadb = {
        let mut c = db.conn().await;
        let v: String = c.query_first("SELECT VERSION()").await.unwrap().unwrap();
        common::quit(c).await;
        v.contains("MariaDB")
    };
    // The same UUID on both servers: MySQL has `UUID_TO_BIN` and MariaDB has not, so there
    // the bytes are `UNHEX(REPLACE(UUID(),'-',''))`. Which spelling built them must not
    // matter — the key is the bytes, and the bytes are the UUID's.
    let bin = |u: &str| {
        if mariadb {
            format!("UNHEX(REPLACE('{u}','-',''))")
        } else {
            format!("UUID_TO_BIN('{u}')")
        }
    };
    let hex_of = |u: &str| u.replace('-', "").to_uppercase();
    let mock = Mock::start().await;
    mock.respond(|_| (200, r#"{"errors":false,"items":[]}"#.into()));
    charset_rule(
        &db,
        &mock,
        "SELECT code AS _key, HEX(code) AS hex_id, qty AS qty, IF(qty < 0, 'delete', NULL) AS _op \
         FROM items WHERE code IN (:keys)",
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;

    let uuid = "12345678-9abc-4def-a123-456789abcdef";
    db.exec(&format!("INSERT INTO items VALUES ({}, 3)", bin(uuid)))
        .await;
    db.tick().await;
    let key = hex_of(uuid);
    // The key is what the SERVER's `HEX` says, not what this file happens to expect: one
    // spelling of the bytes, on either server, in either direction.
    let server_hex: String = db
        .query("SELECT HEX(code) FROM items WHERE qty = 3")
        .await
        .remove(0);
    assert_eq!(
        server_hex, key,
        "the key must be SQL's own HEX() of the column"
    );
    // The upsert of the hex key, with nothing deleted yet: `permitted` is what the row's
    // history allows to have been deleted (empty while the row holds `key`, and once it has
    // moved, the key it left behind — the shape of `a_plain_hex_column_carries_the_key`).
    let permitted: Vec<String> = Vec::new();
    wait_for(
        Duration::from_secs(15),
        "the upsert under the UUID's hex key",
        || async {
            let reqs = mock.requests();
            let dels = deleted_keys(&reqs);
            let wrong: Vec<&String> = dels.iter().filter(|d| !permitted.contains(d)).collect();
            assert!(
                wrong.is_empty(),
                "a live row's document was deleted: {wrong:?} (only {permitted:?} may go out, \
                 keys seen: {:?})",
                bulk_keys(&reqs)
            );
            last_docs(&reqs)
                .get(&key)
                .cloned()
                .flatten()
                .filter(|v| v["qty"] == json!(3))
        },
    )
    .await;
    // The row was FOUND by that key, not merely named by it: a document whose `hex_id` is the
    // key's own bytes is one the select returned for `WHERE code IN (UNHEX(?))`, which is the
    // half that the lossy path could never answer (it matched no row and so deleted the
    // document of a live row).
    let doc = last_docs(&mock.requests())
        .get(&key)
        .cloned()
        .flatten()
        .expect("the document of the UUID row");
    assert_eq!(doc["qty"], json!(3), "the document of the hex key");
    assert_eq!(
        doc["hex_id"],
        json!(key),
        "the select matched the BINARY(16) key: its own HEX(code) is the key the target got"
    );

    // The row moves to another UUID: the old hex key goes out once as a delete, the new one
    // arrives. Both keys are hex text, and the only thing that changed is the bytes.
    let moved = "abcdef00-1122-3344-5566-778899aabbcc";
    let new_key = hex_of(moved);
    db.exec(&format!(
        "UPDATE items SET code = {}, qty = 4 WHERE qty = 3",
        bin(moved)
    ))
    .await;
    db.tick().await;
    let permitted: Vec<String> = vec![key.clone()];
    wait_for(
        Duration::from_secs(15),
        "the upsert under the moved key",
        || async {
            let reqs = mock.requests();
            let dels = deleted_keys(&reqs);
            let wrong: Vec<&String> = dels.iter().filter(|d| !permitted.contains(d)).collect();
            assert!(
                wrong.is_empty(),
                "a live row's document was deleted: {wrong:?} (only {permitted:?} may go out, \
                 keys seen: {:?})",
                bulk_keys(&reqs)
            );
            last_docs(&reqs)
                .get(&new_key)
                .cloned()
                .flatten()
                .filter(|v| v["qty"] == json!(4))
        },
    )
    .await;
    // and the key the row left behind really did go out, once: the wait above says nothing
    // about the old key, so the delete is waited for and counted rather than assumed.
    let gone = key.clone();
    let dels = wait_for(
        Duration::from_secs(15),
        "the delete of the key the row moved away from",
        || async {
            let d: Vec<String> = deleted_keys(&mock.requests())
                .into_iter()
                .filter(|k| *k == gone)
                .collect();
            (!d.is_empty()).then_some(d)
        },
    )
    .await;
    assert_eq!(
        dels,
        vec![key.clone()],
        "the old hex key is deleted exactly once"
    );
    let doc = last_docs(&mock.requests())
        .get(&new_key)
        .cloned()
        .flatten()
        .expect("the document under the moved key");
    assert_eq!(
        doc["hex_id"],
        json!(new_key),
        "the moved row is found by its new hex key too"
    );

    // The row's delete carries the hex text of the key it held.
    db.exec("DELETE FROM items WHERE qty = 4").await;
    db.tick().await;
    let dels = wait_for(
        Duration::from_secs(15),
        "the delete of the row's hex key",
        || async {
            let d: Vec<String> = deleted_keys(&mock.requests())
                .into_iter()
                .filter(|k| *k == new_key)
                .collect();
            (!d.is_empty()).then_some(d)
        },
    )
    .await;
    assert_eq!(dels, vec![new_key]);
    // A key it can name exactly is a key it may mark: nothing was refused on the way.
    let status = db.status("items").await.expect("the rule's status row");
    assert!(
        status.3.is_none(),
        "the rule that keys on hex reports {:?}",
        status.3
    );
    inst.stop().await;
}

/// A `VARBINARY` key whose bytes are not valid UTF-8 at all: `0xC9` (a latin1 `É`, broken
/// UTF-8 on its own), `0xE282` (the first two bytes of a three-byte character) and
/// `0xF09F9880` (😀). Under the lossy render all three became replacement characters — two of
/// them the SAME text, so two rows shared a key and one row's DELETE could carry the other's.
/// As hex they are three distinct keys, each the server's own `HEX()` of its bytes, and each
/// row's document follows its own row; deleting one deletes only it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn varbinary_key_keys_as_hex() {
    let root = need_db!();
    let db = Db::fresh(&root, "keyvarbin").await;
    db.exec(
        "CREATE TABLE items (code VARBINARY(32) NOT NULL PRIMARY KEY, qty INT NOT NULL) ENGINE=InnoDB",
    )
    .await;
    tables(&db).await;
    let mock = Mock::start().await;
    mock.respond(|_| (200, r#"{"errors":false,"items":[]}"#.into()));
    charset_rule(
        &db,
        &mock,
        "SELECT code AS _key, HEX(code) AS hex_id, qty AS qty, IF(qty < 0, 'delete', NULL) AS _op \
         FROM items WHERE code IN (:keys)",
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;

    for (hex, qty) in [("C9", 1i64), ("E282", 2), ("F09F9880", 3)] {
        db.exec(&format!("INSERT INTO items VALUES (UNHEX('{hex}'), {qty})"))
            .await;
    }
    db.tick().await;
    // Each of the three rows is upserted under its own hex key, with the document its own
    // select returned: three keys that the lossy render could have made two.
    for (hex, qty) in [("C9", 1i64), ("E282", 2), ("F09F9880", 3)] {
        let key = hex.to_string();
        wait_for(
            Duration::from_secs(15),
            &format!("the upsert under {hex}"),
            || async {
                last_docs(&mock.requests())
                    .get(&key)
                    .cloned()
                    .flatten()
                    .filter(|v| v["qty"] == json!(qty) && v["hex_id"] == json!(hex))
            },
        )
        .await;
    }
    let seen = bulk_keys(&mock.requests());
    assert_eq!(
        seen.len(),
        3,
        "three rows must hold three distinct keys, keys seen: {seen:?}"
    );
    assert!(
        deleted_keys(&mock.requests()).is_empty(),
        "three live rows: nothing may be deleted"
    );
    // Deleting one row deletes its hex key alone, once.
    db.exec("DELETE FROM items WHERE qty = 2").await;
    db.tick().await;
    let dels = wait_for(Duration::from_secs(15), "the delete of E282", || async {
        let d: Vec<String> = deleted_keys(&mock.requests())
            .into_iter()
            .filter(|k| k == "E282")
            .collect();
        (!d.is_empty()).then_some(d)
    })
    .await;
    assert_eq!(dels, vec!["E282".to_string()]);
    assert_eq!(
        deleted_keys(&mock.requests()),
        vec!["E282".to_string()],
        "the two live rows keep their documents: no delete but the one the row owes"
    );
    let status = db.status("items").await.expect("the rule's status row");
    assert!(
        status.3.is_none(),
        "the rule that keys on hex reports {:?}",
        status.3
    );
    inst.stop().await;
}

/// A `keys_sql` that binds a binary column and returns it as `_key`: the bound value goes out
/// as hex text through `UNHEX(?)`, so the statement matches the row the user wrote, and the
/// `_key` it answers comes back as the same hex text, so the key it finds is a key the flush
/// can fire. The proof is the SIBLING row: `grp` is what the query binds, and the only way a
/// row that never changed can have its document arrive in this flush is that its own bytes
/// were bound exactly and returned exactly.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn keys_sql_over_a_binary_column_returns_the_hex_key() {
    let root = need_db!();
    let db = Db::fresh(&root, "keyqsbin").await;
    db.exec(
        "CREATE TABLE items (code BINARY(4) NOT NULL PRIMARY KEY, grp BINARY(4) NOT NULL, \
         qty INT NOT NULL) ENGINE=InnoDB",
    )
    .await;
    tables(&db).await;
    let mock = Mock::start().await;
    mock.respond(|_| (200, r#"{"errors":false,"items":[]}"#.into()));
    db.target(
        "search",
        "http",
        &mock.url(),
        Some("JSON_CONTAINS(body, 'false', '$.errors')"),
        "{}",
    )
    .await;
    let selects = json!([
        "SELECT code AS _key, HEX(code) AS hex_id, qty AS qty, IF(qty < 0, 'delete', NULL) AS _op \
         FROM items WHERE code IN (:keys)"
    ]);
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, selects, template, debounce_ms, max_delay_ms) \
         VALUES ('items', 'search', ?, ?, 500, 2000)",
        (selects.to_string(), BULK),
    )
    .await;
    db.trigger(
        "items",
        "items",
        Some("{{new.code}}"),
        Some("SELECT code AS _key FROM items WHERE grp = :new.grp"),
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;

    // Two rows of one group (`grp` = AABBCCDD) and a row of another: only the group's two keys
    // may arrive together.
    db.exec("INSERT INTO items VALUES (UNHEX('F09F9880'), UNHEX('AABBCCDD'), 1)")
        .await;
    db.exec("INSERT INTO items VALUES (UNHEX('00112233'), UNHEX('AABBCCDD'), 2)")
        .await;
    db.exec("INSERT INTO items VALUES (UNHEX('DEADBEEF'), UNHEX('11223344'), 3)")
        .await;
    db.tick().await;
    for (hex, qty) in [("F09F9880", 1i64), ("00112233", 2), ("DEADBEEF", 3)] {
        let key = hex.to_string();
        wait_for(
            Duration::from_secs(15),
            &format!("the upsert under {hex}"),
            || async {
                last_docs(&mock.requests())
                    .get(&key)
                    .cloned()
                    .flatten()
                    .filter(|v| v["qty"] == json!(qty) && v["hex_id"] == json!(hex))
            },
        )
        .await;
    }
    // Now move one row of the group: its own key is marked by the template, and its `grp` binds
    // the keys_sql, which must answer the SIBLING's bytes as `00112233`. The sibling's row did
    // not change, so the flush that refreshes its document can only have found it through the
    // bound bytes and the hex `_key`.
    db.exec("UPDATE items SET qty = 7 WHERE code = UNHEX('F09F9880')")
        .await;
    db.tick().await;
    wait_for(
        Duration::from_secs(15),
        "the moved row's own document",
        || async {
            last_docs(&mock.requests())
                .get("F09F9880")
                .cloned()
                .flatten()
                .filter(|v| v["qty"] == json!(7))
        },
    )
    .await;
    wait_for(
        Duration::from_secs(15),
        "the sibling the keys_sql found by its bound bytes",
        || async {
            let reqs = mock.requests();
            let docs = last_docs(&reqs);
            // the flush that moved F09F9880 also named 00112233: both are in one request
            let together = reqs.iter().any(|r| {
                let k = bulk_keys(std::slice::from_ref(r));
                k.contains("F09F9880") && k.contains("00112233")
            });
            together
                .then(|| {
                    docs.get("00112233")
                        .cloned()
                        .flatten()
                        .filter(|v| v["qty"] == json!(2))
                })
                .flatten()
        },
    )
    .await;
    assert!(
        deleted_keys(&mock.requests()).is_empty(),
        "three live rows: nothing may be deleted, deletes {:?}",
        deleted_keys(&mock.requests())
    );
    let status = db.status("items").await.expect("the rule's status row");
    assert!(
        status.3.is_none(),
        "the rule that keys on hex reports {:?}",
        status.3
    );
    inst.stop().await;
}

/// A `POINT` key: geometry arrives over the binlog as opaque WKB under a NULL charset, so
/// its key text would be lossy bytes too — refused like the binary family, on each server's
/// spelling of the type (`point`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn geometry_key_is_refused_at_load() {
    let root = need_db!();
    let db = Db::fresh(&root, "keypoint").await;
    db.exec("CREATE TABLE places (id INT PRIMARY KEY, p POINT NOT NULL) ENGINE=InnoDB")
        .await;
    tables(&db).await;
    let mock = Mock::start().await;
    mock.respond(|_| (200, r#"{"errors":false,"items":[]}"#.into()));
    keyed_rule(
        &db,
        &mock,
        "places",
        "places",
        "{{new.p}}",
        "SELECT id AS _key, ST_AsText(p) AS wkt, IF(id < 0, 'delete', NULL) AS _op \
         FROM places WHERE id IN (:keys)",
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;

    db.exec("INSERT INTO places VALUES (1, ST_GeomFromText('POINT(1 2)'))")
        .await;
    db.tick().await;
    let err = wait_for(
        Duration::from_secs(15),
        "the refusal of the POINT key",
        || async { db.status("places").await.and_then(|s| s.3) },
    )
    .await;
    for want in ["places", "point", "generated column", "HEX"] {
        assert!(
            err.to_lowercase().contains(&want.to_lowercase()),
            "the refusal must name {want}: {err}"
        );
    }
    sleep_ms(1_000).await;
    assert!(
        mock.requests().is_empty(),
        "the refused trigger fired a request, keys {:?}",
        mock.keys_received(),
    );
    inst.stop().await;
}

/// HEX-2: the bytes of a `binary`-family column name themselves by the uppercase hex text of
/// SQL's `HEX()` in the DOCUMENT too, not only in the key (#250 answered the key; before this
/// follow-up one column had two spellings — the key was hex and the document was lossy UTF-8,
/// so a document could not be read back as the row it came from and two rows whose bytes
/// differed only in what no charset can read shared one document). The same rule proves the
/// other half: the row object a Full key renders and a template's context reads carries the
/// same hex, and a text column of the same row is untouched.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn binary_columns_render_hex_in_documents() {
    let root = need_db!();
    let db = Db::fresh(&root, "docbinhex").await;
    db.exec(
        "CREATE TABLE notes (id INT PRIMARY KEY, code BINARY(4) NOT NULL, \
         tag VARBINARY(16) NOT NULL, body BLOB NOT NULL, note VARCHAR(32) NOT NULL) \
         ENGINE=InnoDB",
    )
    .await;
    tables(&db).await;
    let mock = Mock::start().await;
    mock.respond(|_| (200, r#"{"errors":false,"items":[]}"#.into()));
    // one rule reads the columns through its select (the wire's own marks name the bytes);
    db.target(
        "search",
        "http",
        &mock.url(),
        Some("JSON_CONTAINS(body, 'false', '$.errors')"),
        "{}",
    )
    .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, selects, template, debounce_ms, max_delay_ms) \
         VALUES ('docs_hex', 'search', ?, ?, 500, 2000)",
        (
            json!([
                "SELECT id AS _key, code, tag, body, note, IF(id < 0, 'delete', NULL) AS _op \
                 FROM notes WHERE id IN (:keys)"
            ])
            .to_string(),
            BULK,
        ),
    )
    .await;
    db.trigger("docs_hex", "notes", Some("{{new.id}}"), None)
        .await;
    // and two on mocks of their own for the other half — the row's own object, which is what a
    // Full (Handlebars) key renders and a template's `row`/`new` reads (`docs` is empty for a
    // rule without selects, so the object reaches a template through its key, never as a doc).
    // Their bodies are the keys themselves, not `_bulk` ndjson: `last_docs` and `bulk_keys`
    // parse every request of the mock they are given, so each shape needs its own mock.
    let full_mock = Mock::start().await;
    full_mock.respond(|_| (200, "ok".into()));
    db.target("full", "http", &full_mock.url(), None, "{}")
        .await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms, max_delay_ms) \
         VALUES ('full_hex', 'full', 'POST /full HTTP/1.1\\n\\n{{join keys \",\"}}', 500, 2000)",
        (),
    )
    .await;
    // A Full template naming the binary column directly: the key IS its hex text.
    db.trigger("full_hex", "notes", Some("c-{{row.code}}"), None)
        .await;
    let row_mock = Mock::start().await;
    row_mock.respond(|_| (200, "ok".into()));
    db.target("row", "http", &row_mock.url(), None, "{}").await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms, max_delay_ms) \
         VALUES ('row_hex', 'row', 'POST /row HTTP/1.1\\n\\n{{join keys \",\"}}', 500, 2000)",
        (),
    )
    .await;
    // The whole row object as the key: every column of the image, in its one rendering.
    db.trigger("row_hex", "notes", Some("{{json this}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;

    // The bytes of the row: a UUID's worth of them in `code`, bytes no charset can be read
    // as text in `tag` and `body`, and plain text in `note`.
    db.exec("INSERT INTO notes VALUES (1, X'DEADBEEF', X'FFFE', X'F09F988000', 'sku-1')")
        .await;
    db.tick().await;
    // The server's own answer first: the document must say what `HEX()` says, not what this
    // file happens to expect (the same proof style as `binary_key_keys_as_hex`).
    let (srv_code, srv_tag, srv_body, srv_note): (String, String, String, String) = db
        .query("SELECT HEX(code), HEX(tag), HEX(body), note FROM notes WHERE id = 1")
        .await
        .remove(0);
    assert_eq!(
        (
            srv_code.as_str(),
            srv_tag.as_str(),
            srv_body.as_str(),
            srv_note.as_str()
        ),
        ("DEADBEEF", "FFFE", "F09F988000", "sku-1"),
        "the fixture bytes, as the server reads them"
    );
    let doc = wait_for(
        Duration::from_secs(15),
        "the document of the binary row",
        || async {
            last_docs(&mock.requests())
                .get("1")
                .cloned()
                .flatten()
                .filter(|v| v["note"] == json!("sku-1"))
        },
    )
    .await;
    assert_eq!(doc["code"], json!(srv_code), "the document is the hex text");
    assert_eq!(doc["tag"], json!(srv_tag), "the document is the hex text");
    assert_eq!(doc["body"], json!(srv_body), "the document is the hex text");
    assert_eq!(doc["note"], json!("sku-1"), "a text column is untouched");

    // The row's own object, which is what a Full key renders and a template's `row`/`new` reads
    // (before HEX-2 this rendering was lossy UTF-8 — the replacement characters were the whole
    // difference, and two rows whose bytes differed only where no charset can read them were the
    // same key).
    let row_key = wait_for(
        Duration::from_secs(15),
        "the row object a Full key renders, with the hex columns",
        || async {
            row_mock
                .requests()
                .iter()
                .map(|r| r.body.clone())
                .find(|b| b.contains(&format!("\"code\":\"{srv_code}\"")))
        },
    )
    .await;
    for want in [
        &format!("\"code\":\"{srv_code}\""),
        &format!("\"tag\":\"{srv_tag}\""),
        &format!("\"body\":\"{srv_body}\""),
        "\"note\":\"sku-1\"",
    ] {
        assert!(
            row_key.contains(want),
            "the row object does not hold {want}: {row_key}"
        );
    }
    assert!(
        !row_key.contains(char::REPLACEMENT_CHARACTER),
        "the row object still renders the bytes lossily: {row_key}"
    );

    // A Full key template over the binary column renders its key from the very same object.
    let full = wait_for(
        Duration::from_secs(15),
        "the Full-key render of the binary column",
        || async {
            full_mock
                .requests()
                .iter()
                .map(|r| r.body.clone())
                .find(|b| b.contains("c-DEADBEEF"))
        },
    )
    .await;
    assert!(
        !full.contains(char::REPLACEMENT_CHARACTER),
        "the Full key still renders the bytes lossily: {full}"
    );
    inst.stop().await;
}

/// HEX-3: one rule whose triggers name their keys two ways — hex from a `binary`-family
/// column on one table, text from a `VARCHAR` on another — is refused at LOAD: the refusal
/// lands on `/status` without any row having to arrive, it names both triggers with their
/// tables and both kinds, and the rule marks nothing (no key, no select, no delete) while a
/// rule whose triggers agree loads and fires as before. One flush binds one buffer's `:keys`
/// one way; the second trigger can be neither bound nor trusted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mixed_key_kinds_are_refused_at_load() {
    let root = need_db!();
    let db = Db::fresh(&root, "keymix").await;
    db.exec("CREATE TABLE codes (id INT PRIMARY KEY, code BINARY(4) NOT NULL) ENGINE=InnoDB")
        .await;
    db.exec("CREATE TABLE tags (id INT PRIMARY KEY, tag VARCHAR(32) NOT NULL) ENGINE=InnoDB")
        .await;
    tables(&db).await;
    let mock = Mock::start().await;
    let agree_mock = Mock::start().await;
    for m in [&mock, &agree_mock] {
        m.respond(|_| (200, r#"{"errors":false,"items":[]}"#.into()));
    }
    for (name, url) in [("search", mock.url()), ("agree", agree_mock.url())] {
        db.target(
            name,
            "http",
            &url,
            Some("JSON_CONTAINS(body, 'false', '$.errors')"),
            "{}",
        )
        .await;
    }
    // The mixed rule: a hex trigger on `codes` and a text trigger on `tags`, no rows needed
    // for the refusal — the load asks the catalog, not the stream.
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms, max_delay_ms) \
         VALUES ('mixed', 'search', ?, 500, 2000)",
        (BULK,),
    )
    .await;
    db.trigger("mixed", "codes", Some("{{new.code}}"), None)
        .await;
    db.trigger("mixed", "tags", Some("{{new.tag}}"), None).await;
    // The agreeing rule: two triggers, both keys text, one table each — loads and fires.
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, selects, template, debounce_ms, max_delay_ms) \
         VALUES ('agree', 'agree', ?, ?, 500, 2000)",
        (
            json!([
                "SELECT id AS _key, tag, IF(id < 0, 'delete', NULL) AS _op \
                 FROM tags WHERE id IN (:keys)"
            ])
            .to_string(),
            BULK,
        ),
    )
    .await;
    db.trigger("agree", "tags", Some("{{new.id}}"), None).await;
    db.trigger("agree", "tags", Some("t-{{new.tag}}"), None)
        .await;
    let inst = Instance::ready(config(&db, &[])).await;

    // The refusal is there before a single row of either table moves: a fact of the
    // configuration, not of an event or of the order routes were built in.
    let err = wait_for(
        Duration::from_secs(15),
        "the refusal of the mixed rule",
        || async { db.status("mixed").await.and_then(|s| s.3) },
    )
    .await;
    for want in [
        "both kinds of key",
        "trigger 1 (",
        "`codes`",
        "trigger 2 (",
        "`tags`",
        "hex text of bytes",
        "text some charset decodes",
    ] {
        assert!(
            err.to_lowercase().contains(&want.to_lowercase()),
            "the refusal must name {want}: {err}"
        );
    }
    // Rows arrive on both tables: the refused rule stays silent — no key, no select, no
    // delete — while its position stands and the agreeing rule marks as it always did.
    db.exec("INSERT INTO codes VALUES (1, X'DEADBEEF')").await;
    db.exec("INSERT INTO tags VALUES (7, 'promo')").await;
    db.tick().await;
    let doc = wait_for(
        Duration::from_secs(15),
        "the agreeing rule's document",
        || async {
            last_docs(&agree_mock.requests())
                .get("7")
                .cloned()
                .flatten()
                .filter(|v| v["tag"] == json!("promo"))
        },
    )
    .await;
    assert_eq!(doc["tag"], json!("promo"), "the agreeing rule fires");
    sleep_ms(1_000).await;
    assert!(
        mock.requests().is_empty(),
        "the refused rule fired a request, keys {:?}",
        mock.keys_received(),
    );
    assert!(
        db.status("agree").await.and_then(|s| s.3).is_none(),
        "the agreeing rule reports an error"
    );
    inst.stop().await;
}

/// The workaround the refusal message names, proven on a server that writes generated columns
/// into its row images: a STORED generated column that projects the binary column as hex carries
/// the key exactly — the bytes stay in `code`, the key is the utf8mb4 text of `code_hex`, and the
/// document follows the row and its delete. On a server that leaves the projection out of its UPDATE
/// and DELETE images the same rule keys its INSERTs all the same (an INSERT image holds every
/// column) and has the rows it cannot answer refused one at a time, the reason on `/status` — never a
/// document under a shifted key, and never a delete driven by one. Which of the two worlds the run
/// is in comes from the printed wire facts, not the version.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stored_hex_projection_carries_the_key() {
    let root = need_db!();
    let db = Db::fresh(&root, "keyhex").await;
    db.exec(
        "CREATE TABLE codes (id INT PRIMARY KEY, code BINARY(4) NOT NULL, \
         code_hex CHAR(32) AS (HEX(code)) STORED, qty INT NOT NULL) ENGINE=InnoDB",
    )
    .await;
    tables(&db).await;

    // The wire first: an image of four values is one that carries the projection, and the rules
    // below are judged by that, the way the `VIRTUAL` probe judges its server.
    let facts = wire_facts(&db, "codes", 3, || async {
        db.exec("INSERT INTO codes (id, code, qty) VALUES (1, UNHEX('AABBCCDD'), 1)")
            .await;
        db.exec("UPDATE codes SET qty = 2 WHERE id = 1").await;
        db.exec("DELETE FROM codes WHERE id = 1").await;
    })
    .await;
    for line in &facts {
        println!("keyhex {line}");
    }
    let images: Vec<&String> = facts.iter().filter(|l| l.contains("value(s)")).collect();
    assert_eq!(
        images.len(),
        3,
        "the wire facts, one line per row event:\n{}",
        facts.join("\n")
    );
    for line in &images {
        for want in ["table map 4 columns", "layout [id,code,code_hex,qty]"] {
            assert!(
                line.contains(want),
                "no `{want}` in {line}\nthe wire facts:\n{}",
                facts.join("\n")
            );
        }
    }
    let short = images
        .iter()
        .any(|l| l.starts_with("Update") && !l.contains("row image 4 value(s)"));

    let mock = Mock::start().await;
    mock.respond(|_| (200, r#"{"errors":false,"items":[]}"#.into()));
    keyed_rule(
        &db,
        &mock,
        "codes",
        "codes",
        "{{new.code_hex}}",
        "SELECT code_hex AS _key, qty AS qty, IF(qty < 0, 'delete', NULL) AS _op \
         FROM codes WHERE code_hex IN (:keys)",
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;

    db.exec("INSERT INTO codes (id, code, qty) VALUES (1, UNHEX('F09F9880'), 5)")
        .await;
    db.tick().await;
    if short {
        // This server leaves the projection out of its UPDATE and DELETE images. An INSERT image
        // holds every column, so the row arrives under the key the server computed — read from the
        // slot the image's own names say it is, which is the whole point of the pairing. What this
        // server cannot answer is the rows whose image runs short, and this rule's key IS the column
        // they leave out: those rows are refused one at a time, so neither a shifted key nor the
        // delete a later DELETE might drive goes out.
        wait_for(
            Duration::from_secs(15),
            "the insert under F09F9880, read from a complete image",
            || async {
                last_docs(&mock.requests())
                    .get("F09F9880")
                    .cloned()
                    .flatten()
                    .filter(|v| v["qty"] == json!(5))
            },
        )
        .await;
        db.exec("UPDATE codes SET qty = 6 WHERE id = 1").await;
        db.tick().await;
        let err = wait_for(
            Duration::from_secs(15),
            "the refusal of a key on the column a short image leaves out",
            || async { db.status("codes").await.and_then(|s| s.3) },
        )
        .await;
        println!("keyhex last_error: {err}");
        for want in [
            "came up short",
            "generated column `code_hex`",
            "reads `code_hex`",
        ] {
            assert!(err.contains(want), "the refusal says {err:?}, not `{want}`");
        }
        // The refused row marked nothing, and the DELETE behind it cannot remove the document of a
        // key it never read.
        db.exec("DELETE FROM codes WHERE id = 1").await;
        db.tick().await;
        sleep_ms(2_000).await;
        let reqs = mock.requests();
        assert!(
            deleted_keys(&reqs).is_empty(),
            "a row whose image was refused deleted a document: {:?}",
            deleted_keys(&reqs)
        );
        assert!(
            last_docs(&reqs)
                .get("F09F9880")
                .cloned()
                .flatten()
                .is_none_or(|v| v["qty"] != json!(6)),
            "the value of a refused row reached the target: {:?}",
            bulk_keys(&reqs)
        );
        inst.stop().await;
        return;
    }

    let upsert = |qty: i64| {
        let mock = &mock;
        move || async move {
            let reqs = mock.requests();
            let dels = deleted_keys(&reqs);
            assert!(
                dels.is_empty(),
                "a live row's document was deleted: {dels:?} (keys seen: {:?})",
                bulk_keys(&reqs)
            );
            last_docs(&reqs)
                .get("F09F9880")
                .cloned()
                .flatten()
                .filter(|v| v["qty"] == json!(qty))
        }
    };
    wait_for(
        Duration::from_secs(15),
        "the upsert under F09F9880",
        upsert(5),
    )
    .await;
    db.exec("DELETE FROM codes WHERE id = 1").await;
    db.tick().await;
    let dels = wait_for(
        Duration::from_secs(15),
        "the delete under F09F9880",
        || async {
            let d: Vec<String> = deleted_keys(&mock.requests())
                .into_iter()
                .filter(|k| k == "F09F9880")
                .collect();
            (!d.is_empty()).then_some(d)
        },
    )
    .await;
    assert_eq!(dels, vec!["F09F9880".to_string()]);
    let status = db.status("codes").await.expect("the rule's status row");
    assert!(
        status.3.is_none(),
        "the rule that can read its columns reports {:?}",
        status.3
    );
    inst.stop().await;
}

/// The workaround a rule can still choose: a plain column the application keeps, written as
/// `HEX(code)`, carries the key exactly — no generated column involved, so the row image holds
/// it wherever the run happens. It is the same text the engine now renders for the `BINARY(4)`
/// column itself (see `binary_key_keys_as_hex`), which is why the two keys agree; the column is
/// the application's, so the test moves it too: an UPDATE to another hex value moves the
/// document, which is proven both ways — the new key's document arrives, and the old key's goes
/// out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_plain_hex_column_carries_the_key() {
    let root = need_db!();
    let db = Db::fresh(&root, "keyplain").await;
    db.exec(
        "CREATE TABLE codes (id INT PRIMARY KEY, code BINARY(4) NOT NULL, \
         code_hex CHAR(8) NOT NULL, qty INT NOT NULL) ENGINE=InnoDB",
    )
    .await;
    tables(&db).await;
    let mock = Mock::start().await;
    mock.respond(|_| (200, r#"{"errors":false,"items":[]}"#.into()));
    keyed_rule(
        &db,
        &mock,
        "codes",
        "codes",
        "{{new.code_hex}}",
        "SELECT code_hex AS _key, qty AS qty, IF(qty < 0, 'delete', NULL) AS _op \
         FROM codes WHERE code_hex IN (:keys)",
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;

    // The application writes the hex itself, which is the point of the workaround: the bytes
    // stay in `code` and nothing but a text column stands between the row and its key.
    db.exec(
        "INSERT INTO codes (id, code, code_hex, qty) VALUES (1, UNHEX('F09F9880'), \
         HEX(UNHEX('F09F9880')), 5)",
    )
    .await;
    db.tick().await;
    // One closure for both upsert waits, and it takes the KEY it waits for: a closure that read
    // one hard-coded key would let the wait after the UPDATE pass on the document of the FIRST
    // upsert, so the test would prove nothing about the key the row had just moved to.
    // `permitted` is what the row's history allows to have been deleted so far — nothing while
    // the row holds `key`, and once the UPDATE has moved it, the key the row left behind.
    let upsert = |key: &'static str, qty: i64, permitted: &'static [&'static str]| {
        let mock = &mock;
        move || async move {
            let reqs = mock.requests();
            let allowed: Vec<String> = permitted.iter().map(|k| k.to_string()).collect();
            let dels = deleted_keys(&reqs);
            let wrong: Vec<&String> = dels.iter().filter(|d| !allowed.contains(d)).collect();
            assert!(
                wrong.is_empty(),
                "a live row's document was deleted: {wrong:?} (only {permitted:?} may go out, \
                 keys seen: {:?})",
                bulk_keys(&reqs)
            );
            last_docs(&reqs)
                .get(key)
                .cloned()
                .flatten()
                .filter(|v| v["qty"] == json!(qty))
        }
    };
    wait_for(
        Duration::from_secs(15),
        "the upsert under F09F9880",
        upsert("F09F9880", 5, &[]),
    )
    .await;
    // The column is the application's, so an update of it moves the document: the old key goes
    // out as a delete and the new one arrives. (The rule sees both keys, each in its own row.)
    db.exec(
        "UPDATE codes SET code = UNHEX('00112233'), code_hex = HEX(UNHEX('00112233')) \
         WHERE id = 1",
    )
    .await;
    db.tick().await;
    // The new key's document, and no delete but the one the move owes: an UPDATE marks both
    // images' keys (`Engine::row_keys`), the select finds no live row under the old key, and the
    // merger reads that as a delete. Whenever that flush lands — before the first poll of the
    // wait or after it — the closure above holds, which is what made this test flaky.
    wait_for(
        Duration::from_secs(15),
        "the upsert under 00112233",
        upsert("00112233", 5, &["F09F9880"]),
    )
    .await;
    // and it really did go out, once: the wait that passed says nothing about the OLD key, so
    // the delete is waited for and counted rather than left to whatever the flush sent.
    let dels = wait_for(
        Duration::from_secs(15),
        "the delete of the key the row moved away from",
        || async {
            let d: Vec<String> = deleted_keys(&mock.requests())
                .into_iter()
                .filter(|k| k == "F09F9880")
                .collect();
            (!d.is_empty()).then_some(d)
        },
    )
    .await;
    assert_eq!(dels, vec!["F09F9880".to_string()]);
    db.exec("DELETE FROM codes WHERE id = 1").await;
    db.tick().await;
    let dels = wait_for(
        Duration::from_secs(15),
        "the delete under 00112233",
        || async {
            let d: Vec<String> = deleted_keys(&mock.requests())
                .into_iter()
                .filter(|k| k == "00112233")
                .collect();
            (!d.is_empty()).then_some(d)
        },
    )
    .await;
    assert_eq!(dels, vec!["00112233".to_string()]);
    // The whole log of the target holds exactly the two deletes the row's history owes, in the
    // order they were owed: the key it moved away from, then the key it died with.
    assert_eq!(
        deleted_keys(&mock.requests()),
        vec!["F09F9880".to_string(), "00112233".to_string()],
        "the deletes the target saw"
    );
    let status = db.status("codes").await.expect("the rule's status row");
    assert!(status.3.is_none(), "the rule reports {:?}", status.3);
    inst.stop().await;
}

/// A STORED generated column leaves the UPDATE and DELETE images of some servers just as a VIRTUAL
/// one does. Two things this pins that the `VIRTUAL` probe does not:
///
/// * a rule reading a *plain* column that stands BEHIND the projection reads its own value on every
///   server — the value the layout names `name` is the one written for `name`, because the image's
///   own column names say so. It is the rule that reads the projection itself that has nothing to
///   read on a server that omits it, and it is refused for those rows alone;
/// * the control rule on the other table reads only columns standing before the projection, on a
///   table whose image runs short in the same way, and marks its keys correctly on every server —
///   the shape of the table decides nothing, what the rule reads does.
///
/// Which of the two worlds a run is in comes from the printed wire facts, not the version: servers
/// that write the projection into their images (MySQL and Percona do; among MariaDB, 11.4.14, 11.8.10,
/// 12.3.4, 13.1.2 and 13.2.1-rc write it and 11.4.13, 11.8.9 and 12.3.3 leave it out) run all three
/// rules untouched, with the values the server computed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rule_reading_past_a_stored_column_reads_what_the_image_carries() {
    let root = need_db!();
    let db = Db::fresh(&root, "storedread").await;
    db.exec(
        "CREATE TABLE items (id INT PRIMARY KEY, price INT NOT NULL, \
         price_hex CHAR(32) AS (HEX(price)) STORED, name VARCHAR(60) NOT NULL) ENGINE=InnoDB",
    )
    .await;
    // The control: same shape, and the projection stands LAST, so every column the rule reads is
    // one the image carries even where it runs short.
    db.exec(
        "CREATE TABLE kept (id INT PRIMARY KEY, name VARCHAR(60) NOT NULL, stock INT NOT NULL, \
         note_hex CHAR(32) AS (HEX(stock)) STORED) ENGINE=InnoDB",
    )
    .await;
    tables(&db).await;

    let facts = wire_facts(&db, "items", 3, || async {
        db.exec("INSERT INTO items (id, price, name) VALUES (1, 5, 'probe')")
            .await;
        db.exec("UPDATE items SET price = 6 WHERE id = 1").await;
        db.exec("DELETE FROM items WHERE id = 1").await;
    })
    .await;
    for line in &facts {
        println!("storedread {line}");
    }
    let kept_facts = wire_facts(&db, "kept", 3, || async {
        db.exec("INSERT INTO kept (id, name, stock) VALUES (1, 'probe', 1)")
            .await;
        db.exec("UPDATE kept SET stock = 2 WHERE id = 1").await;
        db.exec("DELETE FROM kept WHERE id = 1").await;
    })
    .await;
    for line in &kept_facts {
        println!("storedread {line}");
    }
    let images: Vec<&String> = facts.iter().filter(|l| l.contains("value(s)")).collect();
    assert_eq!(images.len(), 3, "the wire facts:\n{}", facts.join("\n"));
    for line in &images {
        for want in ["table map 4 columns", "layout [id,price,price_hex,name]"] {
            assert!(
                line.contains(want),
                "no `{want}` in {line}\n{}",
                facts.join("\n")
            );
        }
    }
    let short = images
        .iter()
        .any(|l| l.starts_with("Update") && !l.contains("row image 4 value(s)"));
    // The short-image line's canary (docker-compose.test.yml, `mariadb114short`). This line exists
    // only for a server that omits the STORED projection from the UPDATE/DELETE images; every
    // assertion above passes on BOTH kinds of image, so a pin drift to a full-image patch (a
    // Dependabot bump, a hand edit) would silently empty the line of its purpose. The matrix entry
    // for that line sets LAZYWF_TEST_EXPECT_SHORT_IMAGES=1 (ci.yml; the Makefile's test-matrix
    // loop) and the drift then fails HERE.
    if std::env::var("LAZYWF_TEST_EXPECT_SHORT_IMAGES").is_ok_and(|v| v == "1") {
        assert!(
            short,
            "the line no longer writes short images and its pin was moved: this server writes FULL \
             UPDATE row images, but the matrix entry asks for the short-image line — the image must \
             stay MariaDB 11.4.13, the last 11.4 patch that leaves the STORED projection out of the \
             UPDATE/DELETE images (see the docker-compose.test.yml note and #264):\n{}",
            facts.join("\n")
        );
    }
    // The control's image runs short in exactly the same way where this server skips STORED
    // columns — which is what makes its keys the proof that reads before the projection are safe.
    let kept_images: Vec<&String> = kept_facts
        .iter()
        .filter(|l| l.contains("value(s)"))
        .collect();
    let kept_short = kept_images
        .iter()
        .any(|l| l.starts_with("Update") && !l.contains("row image 4 value(s)"));
    assert_eq!(
        kept_short,
        short,
        "both tables have a STORED column, so both images run short together: \n{}\n{}",
        facts.join("\n"),
        kept_facts.join("\n")
    );
    if short {
        for line in kept_images
            .iter()
            .filter(|l| l.starts_with("Update") || l.starts_with("Delete"))
        {
            assert!(
                line.contains("layout [id,name,stock,note_hex]"),
                "the control's layout: {line}"
            );
        }
    }

    let mock = Mock::start().await;
    mock.respond(|_| (200, r#"{"errors":false,"items":[]}"#.into()));
    keyed_rule(
        &db,
        &mock,
        "items",
        "items",
        "{{new.name}}",
        "SELECT name AS _key, price AS price, IF(price < 0, 'delete', NULL) AS _op \
         FROM items WHERE name IN (:keys)",
    )
    .await;
    // The control rule shares the endpoint: one target, two rules, and the keys say which is
    // which (`alpha`/`beta` are the control's own names).
    bulk_rule(
        &db,
        "kept",
        "kept",
        "{{new.name}}",
        "SELECT name AS _key, stock AS stock, IF(stock < 0, 'delete', NULL) AS _op \
         FROM kept WHERE name IN (:keys)",
    )
    .await;
    // The third rule is the one that reads the projection itself, which is the only column a short
    // image of this table does not hold. It is a rule like any other at load time on every server:
    // what differs is what an event can answer for it, row by row.
    bulk_rule(
        &db,
        "hexed",
        "items",
        "{{new.price_hex}}",
        "SELECT price_hex AS _key, price AS price, IF(price < 0, 'delete', NULL) AS _op \
         FROM items WHERE price_hex IN (:keys)",
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;

    db.exec("INSERT INTO items (id, price, name) VALUES (2, 7, 'gadget'), (3, 1, 'bolt')")
        .await;
    db.exec("INSERT INTO kept (id, name, stock) VALUES (2, 'alpha', 5), (3, 'beta', 6)")
        .await;
    db.tick().await;

    // The control rule: correct keys on every server, and no refusal anywhere.
    let got = wait_for(
        Duration::from_secs(15),
        "the control rule's names",
        || async {
            let got: std::collections::BTreeSet<String> = bulk_keys(&mock.requests())
                .into_iter()
                .filter(|k| k == "alpha" || k == "beta")
                .collect();
            (got.contains("alpha") && got.contains("beta")).then_some(got)
        },
    )
    .await;
    assert_eq!(
        got,
        ["alpha".to_string(), "beta".to_string()]
            .into_iter()
            .collect(),
        "the rule that reads before the projection marked {got:?}"
    );
    let kept = wait_for(
        Duration::from_secs(15),
        "the control rule's status row",
        || async { db.status("kept").await },
    )
    .await;
    assert!(
        kept.3.is_none(),
        "the rule that reads before the projection reports {:?}",
        kept.3
    );

    // The rule that reads a plain column standing BEHIND the projection: the same keys, with the
    // row's own values, on every server. Where the image runs short this is exactly the case the
    // pairing answers — a read by index would have handed `name` the value of the column before it,
    // or no value at all — and where the image is complete it is the read this server always made.
    let got = wait_for(
        Duration::from_secs(15),
        "the names of both rows",
        || async {
            let got: std::collections::BTreeSet<String> = bulk_keys(&mock.requests())
                .into_iter()
                .filter(|k| k == "gadget" || k == "bolt")
                .collect();
            (got.contains("gadget") && got.contains("bolt")).then_some(got)
        },
    )
    .await;
    assert_eq!(
        got,
        ["gadget".to_string(), "bolt".to_string()]
            .into_iter()
            .collect(),
        "the rule that reads a plain column after a STORED one marked {got:?}"
    );
    // Nothing is refused at load any more: the rule that reads past the projection carries no
    // refusal on either kind of server, because what it reads is in every image of this table.
    let err = wait_for(
        Duration::from_secs(15),
        "the items rule's status row",
        || async {
            let s = db.status("items").await?;
            (!s.0.is_empty() && s.1 > 0).then_some(s.3)
        },
    )
    .await;
    assert!(
        err.is_none(),
        "the rule that reads past the projection reports {err:?}"
    );

    // The rule on the projection itself — the one column a short image of this table does not hold.
    // Its INSERT rows are readable wherever the run happens (`price` is an INT, so `HEX(price)` is the
    // hex of the NUMBER: HEX(7) is `7` and HEX(1) is `1`), and here the two kinds of server part.
    // Polled by hand rather than with `wait_for`, because a failure here can only be read from what
    // the mock saw and what each rule's status row says: the panic names both.
    let until = std::time::Instant::now() + deadline(Duration::from_secs(15));
    let got = loop {
        let got: std::collections::BTreeSet<String> = bulk_keys(&mock.requests())
            .into_iter()
            .filter(|k| k == "7" || k == "1")
            .collect();
        if got.contains("7") && got.contains("1") {
            break got;
        }
        if std::time::Instant::now() > until {
            panic!(
                "the rule that reads the projection marked neither of its insert rows: every key \
                 the mock saw {:?}; the three rules' status rows: items={:?} kept={:?} hexed={:?}",
                bulk_keys(&mock.requests()),
                db.status("items").await,
                db.status("kept").await,
                db.status("hexed").await,
            );
        }
        sleep_ms(100).await;
    };
    assert_eq!(
        got,
        ["7".to_string(), "1".to_string()].into_iter().collect(),
        "the rule that reads the projection marked {got:?} from its insert images"
    );
    db.exec("UPDATE items SET price = 9 WHERE id = 3").await;
    db.tick().await;
    if short {
        // `price_hex` is the column this server's UPDATE image leaves out, so the row cannot say
        // what its key is: that row is refused for this trigger — the other two rules marked from
        // the same event — and the new value never arrives.
        let err = wait_for(
            Duration::from_secs(15),
            "the refusal of the rule that reads the projection",
            || async { db.status("hexed").await.and_then(|s| s.3) },
        )
        .await;
        println!("storedread hexed last_error: {err}");
        for want in [
            "came up short",
            "generated column `price_hex`",
            "reads `price_hex`",
        ] {
            assert!(err.contains(want), "the refusal says {err:?}, not `{want}`");
        }
        sleep_ms(1_000).await;
        let got: Vec<String> = bulk_keys(&mock.requests())
            .into_iter()
            .filter(|k| k == "9")
            .collect();
        assert!(
            got.is_empty(),
            "a row whose image does not carry the projection marked its key: {got:?} (status: {err})"
        );
    } else {
        wait_for(Duration::from_secs(15), "the moved projection", || async {
            bulk_keys(&mock.requests()).contains("9").then_some(())
        })
        .await;
        let err = wait_for(
            Duration::from_secs(15),
            "the hexed rule's status row",
            || async {
                let s = db.status("hexed").await?;
                (!s.0.is_empty() && s.1 > 0).then_some(s.3)
            },
        )
        .await;
        assert!(
            err.is_none(),
            "the rule that reads the projection reports {err:?}"
        );
    }
    inst.stop().await;
}

/// The other kind of short image — and the reason the decision cannot be simply "the images are
/// missing the generated columns". `binlog_row_image=MINIMAL` for ONE session (a session variable:
/// the server keeps its own `FULL`, which is what every other connection on it sees) writes an
/// UPDATE after-image of the changed columns alone and a before-image of the primary key alone. That
/// subset is nobody's generated columns, and nothing in the event says which column its one value
/// belongs to, so the engine pairs nothing from it: the row is refused for the trigger — no key, no
/// `keys_sql` lookup, no delete — with the reason once on the rule, and no version number asked
/// anywhere. The INSERT of the same table, whose image holds every column, is read as it always was,
/// which is what makes the refusal an answer about a row and not about the rule.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_minimal_row_image_refuses_its_rows() {
    let root = need_db!();
    let db = Db::fresh(&root, "minimal").await;
    db.exec(
        "CREATE TABLE docs (id INT PRIMARY KEY, tag VARCHAR(30) NOT NULL, stock INT NOT NULL) \
         ENGINE=InnoDB",
    )
    .await;
    tables(&db).await;
    let mock = Mock::start().await;
    mock.respond(|_| (200, r#"{"errors":false,"items":[]}"#.into()));
    keyed_rule(
        &db,
        &mock,
        "docs",
        "docs",
        "{{new.tag}}",
        "SELECT tag AS _key, stock AS stock, IF(stock < 0, 'delete', NULL) AS _op \
         FROM docs WHERE tag IN (:keys)",
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;

    db.exec("INSERT INTO docs (id, tag, stock) VALUES (1, 'probe', 1)")
        .await;
    db.tick().await;
    // The rule's first row: an INSERT image holds every column (there is no before-image to leave
    // anything out of), so it is read like any other and the document arrives under its own key.
    wait_for(
        Duration::from_secs(15),
        "the insert under probe",
        || async {
            last_docs(&mock.requests())
                .get("probe")
                .cloned()
                .flatten()
                .filter(|v| v["stock"] == json!(1))
        },
    )
    .await;
    assert!(
        wait_for(
            Duration::from_secs(15),
            "the docs rule's status row",
            || async { db.status("docs").await },
        )
        .await
        .3
        .is_none(),
        "a complete image reports nothing"
    );

    // Both writes on ONE session, because `binlog_row_image` is a session variable and it is the
    // session that writes whose images are being described.
    let mut w = db.conn().await;
    w.query_drop("SET SESSION binlog_row_image = MINIMAL")
        .await
        .expect("SET SESSION binlog_row_image = MINIMAL");
    let seen: Option<String> = w
        .exec_first("SELECT @@SESSION.binlog_row_image", ())
        .await
        .unwrap();
    assert_eq!(
        seen.as_deref(),
        Some("MINIMAL"),
        "the session did not take it"
    );
    // One column changes: the after-image is `stock` alone and the before-image is `id` alone, out
    // of a table of three columns. No name says where either value belongs.
    w.query_drop("UPDATE docs SET stock = 9 WHERE id = 1")
        .await
        .expect("UPDATE docs");
    quit(w).await;
    db.tick().await;
    let err = wait_for(
        Duration::from_secs(15),
        "the refusal of an image nobody can account for",
        || async { db.status("docs").await.and_then(|s| s.3) },
    )
    .await;
    println!("minimal last_error: {err}");
    for want in [
        "came up short",
        "their own bitmap leaves out columns other than",
        "reads `tag`",
    ] {
        assert!(err.contains(want), "the refusal says {err:?}, not `{want}`");
    }
    // It does not name a generated column: this table has none, and an image whose bitmap cannot be
    // accounted for is not the generated columns' story.
    assert!(!err.contains("generated column `"), "{err}");
    // Nothing of the refused row reached the target: no document under the value it could not read.
    sleep_ms(1_000).await;
    assert!(
        last_docs(&mock.requests())
            .get("probe")
            .cloned()
            .flatten()
            .is_none_or(|v| v["stock"] != json!(9)),
        "the value of an image nobody could account for reached the target: {:?}",
        bulk_keys(&mock.requests())
    );

    // And the DELETE behind it — a before-image of the primary key alone — cannot remove a document
    // whose key the engine never read.
    let mut w = db.conn().await;
    w.query_drop("SET SESSION binlog_row_image = MINIMAL")
        .await
        .expect("SET SESSION binlog_row_image = MINIMAL");
    w.query_drop("DELETE FROM docs WHERE id = 1")
        .await
        .expect("DELETE FROM docs");
    quit(w).await;
    db.tick().await;
    sleep_ms(2_000).await;
    assert!(
        deleted_keys(&mock.requests()).is_empty(),
        "a refused delete removed a document: {:?}",
        deleted_keys(&mock.requests())
    );
    inst.stop().await;
}

/// A `BIT(8)` key stays accepted: the decoder reads BIT as an integer, so its key text is
/// exact — the refusal walks past it. The document follows the row and its DELETE arrives
/// under the same key, proving the key round-trips through the select as well.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bit_key_follows_the_row() {
    let root = need_db!();
    let db = Db::fresh(&root, "keybit").await;
    db.exec(
        "CREATE TABLE flags (id INT PRIMARY KEY, bits BIT(8) NOT NULL, tag VARCHAR(20) NOT NULL) ENGINE=InnoDB",
    )
    .await;
    tables(&db).await;
    let mock = Mock::start().await;
    mock.respond(|_| (200, r#"{"errors":false,"items":[]}"#.into()));
    keyed_rule(
        &db,
        &mock,
        "flags",
        "flags",
        "{{new.bits}}",
        "SELECT bits AS _key, tag AS tag, IF(id < 0, 'delete', NULL) AS _op \
         FROM flags WHERE bits IN (:keys)",
    )
    .await;
    let inst = Instance::ready(config(&db, &[])).await;

    db.exec("INSERT INTO flags VALUES (1, b'11010001', 'a')")
        .await;
    db.tick().await;
    wait_for(
        Duration::from_secs(15),
        "the upsert under the BIT key 209",
        || async {
            last_docs(&mock.requests())
                .get("209")
                .cloned()
                .flatten()
                .filter(|v| v["tag"] == json!("a"))
        },
    )
    .await;
    db.exec("DELETE FROM flags WHERE id = 1").await;
    db.tick().await;
    let dels = wait_for(
        Duration::from_secs(15),
        "the delete under the BIT key 209",
        || async {
            let d: Vec<String> = deleted_keys(&mock.requests())
                .into_iter()
                .filter(|k| k == "209")
                .collect();
            (!d.is_empty()).then_some(d)
        },
    )
    .await;
    assert_eq!(dels, vec!["209".to_string()]);
    // and the rule stands unrefused: no load-time error on it
    let st = db.status("flags").await;
    assert!(
        st.as_ref()
            .and_then(|s| s.3.as_ref())
            .is_none_or(|e| !e.contains("refuses")),
        "the BIT key was refused: {:?}",
        st.and_then(|s| s.3)
    );
    inst.stop().await;
}

/// A health port another process holds is a startup ERROR, not an endless retry (owner ruling,
/// 2026-11-29). The `src/main.rs` unit twin drives `start()` in-process; this is the same ruling
/// against the real binary against a real server: the child must exit 1, leave the one `error!`
/// line naming `LAZYWF_HEALTH_ADDR`, the address and the OS's reason, and read nothing from the
/// binlog — the tool's tables never even appear in the schema, because the engine does not start
/// until every listener the configuration asked for has bound (so the status table can get no
/// position: there is nothing to get one in).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_health_port_held_by_another_process_stops_the_child_before_the_binlog() {
    let root = need_db!();
    let db = Db::fresh(&root, "health_bind_held").await;
    // The port the child will not get: held by this process for the whole run of the child.
    let held = std::net::TcpListener::bind("127.0.0.1:0").expect("a free port to hold");
    let addr = held.local_addr().expect("its address");
    let tail = |t: &str| t.lines().rev().take(20).collect::<Vec<_>>().join("\n");
    let log_path = std::env::temp_dir().join(format!(
        "lwf-health-bind-held-{}-{}.log",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.subsec_micros())
            .unwrap_or(0)
    ));
    let file = std::fs::File::create(&log_path).expect("create the child's log");
    // The suite holds the heavy-suite lock on an inherited descriptor; a child must not
    // inherit it (tests/common/fault.rs: a leaked child held the host-wide lock for 12 min).
    common::fault::close_inherited_lock_fds();
    let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_lazywf"));
    // The parent's environment must not leak configuration into the child.
    for (k, _) in std::env::vars().filter(|(k, _)| k.starts_with("LAZYWF_")) {
        cmd.env_remove(k);
    }
    cmd.env("LAZYWF_DSN", &db.dsn)
        .env("LAZYWF_HEALTH_ADDR", addr.to_string())
        .env("LAZYWF_INSTANCE", "health_bind_held")
        .env("LAZYWF_SERVER_ID", test_server_id().to_string())
        .env("RUST_LOG", "info")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::from(
            file.try_clone().expect("clone the log file"),
        ))
        .stderr(std::process::Stdio::from(file));
    let mut child = cmd.spawn().expect("spawn lazywf");
    let status = tokio::time::timeout(Duration::from_secs(60), child.wait()).await;
    let status = match status {
        Ok(Ok(st)) => st,
        Ok(Err(e)) => panic!("waiting for the child: {e} (log {})", log_path.display()),
        Err(_) => {
            // A child of this test alone — stop it before reporting. The timeout is itself the
            // regression: a refused bind that retries instead of stopping.
            let _ = child.start_kill();
            panic!(
                "the child kept running 60 s on a refused health port: a bind failure must \
                 stop the startup, not retry it (log {})",
                log_path.display()
            );
        }
    };
    let text = std::fs::read_to_string(&log_path).expect("read the child's log");
    assert_eq!(
        status.code(),
        Some(1),
        "the fatal startup error's exit 1 (tail:\n{})",
        tail(&text)
    );
    assert!(
        text.contains(&format!("LAZYWF_HEALTH_ADDR={addr}: cannot listen:")),
        "the one error line naming the variable and the address (tail:\n{})",
        tail(&text)
    );
    assert!(
        text.contains("Address already in use"),
        "the line names the OS's own reason (tail:\n{})",
        tail(&text)
    );
    assert!(
        text.contains(
            "(the port is in use or not permitted; choose a free address, or set it to `off`)"
        ),
        "and the plain hint (tail:\n{})",
        tail(&text)
    );
    assert!(
        text.contains("ERROR"),
        "an error, not a warning (tail:\n{})",
        tail(&text)
    );
    assert_eq!(
        text.matches("cannot listen").count(),
        1,
        "the refusal is made once, not every 5 s (tail:\n{})",
        tail(&text)
    );
    assert!(
        !text.contains("health endpoint on"),
        "the endpoint line belongs to a bind that worked:\n{text}"
    );
    assert!(
        !text.contains("streaming the binlog"),
        "nothing was read from the binlog before the bind:\n{text}"
    );
    // Nothing consumed, nothing committed, nothing written: the engine never ran, so the tool's
    // tables were never created — "the status table gets no position" in its strongest form.
    let tables: Vec<(String,)> = db
        .query(
            "SELECT TABLE_NAME FROM information_schema.TABLES \
             WHERE TABLE_SCHEMA = DATABASE() ORDER BY TABLE_NAME",
        )
        .await;
    assert!(
        tables.is_empty(),
        "the engine touched the schema although the bind refused: {:?}",
        tables
    );
    let _ = std::fs::remove_file(&log_path);
}

/// The in-process twin of chaos's
/// `h5_a_boot_the_box_took_is_restarted_and_a_third_stall_fails`, for the start helper the seeds
/// in this file actually use: [`Instance::ready`], which runs the engine in a task of this
/// process. #228 left a startup control statement that does not answer within
/// [`common::fault::CONTROL_BOUND`] a failed start ON PURPOSE — a control connection that hangs
/// after connecting must leave a failed start, because that is the fault the supervisor answers by
/// restarting — and on an IO-stalled box that fatal is the box talking: three of the query-account
/// seeds died on it here for lwf-worker-rustls, with `run()` handing back the
/// `CREATE TABLE if-needed` stall as the reason the engine never got ready. So this start helper
/// restarts the engine task up to [`common::fault::BOOT_CONTROL_RESTARTS`] times and then reports
/// the engine's own answer, as it always did.
///
/// The fault is the one h5 drives, because it needs no product cooperation: a second session holds
/// `LOCK TABLES ... WRITE` on the tool's status table, and the boot's next control statement — the
/// read of `lazy_wire_fire_status`, and the `CREATE TABLE IF NOT EXISTS` of `model::ensure` behind
/// it — queues behind that metadata lock. Both halves again: two stalls and the engine comes up,
/// with the lock released only once the harness has written the two restart lines it is being
/// tested for; and a third stall is the test's own failure. A restart that never ends reports
/// nothing, which is the lesson `h3` learned the hard way.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_boot_the_box_took_is_restarted_and_a_third_stall_fails_in_process() {
    use common::fault::CONTROL_BOUND;
    // The engine's own name for this test, so the restart lines it counts below are the ones this
    // test armed and not another seed's stall on a bad box.
    const INSTANCE: &str = "bootstall_seed";
    let restarts = || {
        warnings()
            .iter()
            .filter(|l| l.contains("the engine died at boot before ready") && l.contains(INSTANCE))
            .count()
    };
    let root = need_db!();
    let db = Db::fresh(&root, "bootstall").await;
    // No corpse of an earlier run of this seed may be connected: the server keeps a session it is
    // queueing for a lock even after its client is gone, and the lock it took first is the instance
    // `GET_LOCK` — the next engine then waits for a lock whose owner does not exist instead of
    // meeting the fault (measured: 171 s, `tmp/out/lwf-worker-t5-p2/proc-diag-mysql84.log`).
    common::fault::kill_schema_sessions(&db.dsn).await;
    let cfg = || config(&db, &[("LAZYWF_INSTANCE", INSTANCE)]);
    // One clean start first, so the fault below is a stall on a real startup statement and not on
    // a schema that was never built.
    Instance::ready(cfg()).await.stop().await;

    // ---- (a) two stalls, then a box that answers -------------------------------------------
    let mut blocker = db.conn().await;
    // The text protocol, as `Db::exec` uses it: `LOCK TABLES` is one of the statements the
    // prepared-statement protocol refuses (1295).
    blocker
        .query_drop("LOCK TABLES lazy_wire_fire_status WRITE")
        .await
        .expect("a second session holding the tool's status table");
    // Released from the session that took it (`UNLOCK TABLES` is session-scoped) when the harness
    // has recorded restarting this engine twice — the event that proves both stalls landed, and
    // not a clock: how long a boot waits on the held lock is the product's own schedule. The
    // restart itself closes the dead attempt's queued sessions (`fault::kill_queued_sessions`),
    // which is what lets the next attempt meet the fault instead of standing by for a lock whose
    // owner no longer exists.
    let before = restarts();
    let releaser = tokio::spawn(async move {
        let until = std::time::Instant::now() + Duration::from_secs(240);
        while restarts() < before + 2 && std::time::Instant::now() < until {
            sleep_ms(200).await;
        }
        blocker
            .query_drop("UNLOCK TABLES")
            .await
            .expect("releasing the metadata lock");
        quit(blocker).await;
    });
    let at = std::time::Instant::now();
    let up = Instance::ready(cfg()).await;
    let took = at.elapsed();
    releaser
        .await
        .expect("the task that releases the lock panicked");
    assert!(
        took >= CONTROL_BOUND * 2,
        "the stalled engine was ready in {took:?}, shorter than two control bounds: the lock never \
         held that boot, so the restarts this seed exists for never happened"
    );
    // The same fact from the harness's own record: two restarts, each naming the statement it gave
    // up on, the bound, the attempt and the box's pressure.
    assert_eq!(
        restarts() - before,
        2,
        "the stalled boot left {} `the engine died at boot before ready` lines in the captured log \
         instead of the two the policy grants before the third stall becomes the test's own failure",
        restarts() - before
    );
    up.stop().await;

    // ---- (b) a third stall: the test's own failure ------------------------------------------
    let mut holder = db.conn().await;
    holder
        .query_drop("LOCK TABLES lazy_wire_fire_status WRITE")
        .await
        .expect("a second session holding the tool's status table, for good");
    // In a task: the verdict this half wants is the panic `ready` raises once the restarts are
    // spent, and a panic here would take the seed down before its own summary could be read.
    let before_third = restarts();
    let stalled = cfg();
    let verdict = tokio::spawn(async move { Instance::ready(stalled).await }).await;
    holder
        .query_drop("UNLOCK TABLES")
        .await
        .expect("releasing the lock after the third stall");
    quit(holder).await;
    // Nothing of this seed's own engines stays connected: the last attempt died with its statement
    // in flight, and a session queued on a lock is not one the server drops by itself.
    common::fault::kill_schema_sessions(&db.dsn).await;
    match verdict {
        Ok(inst) => {
            inst.stop().await;
            panic!(
                "an engine whose boot stalled three times came up ready: this start helper is the \
                 supervisor for that fatal, and the supervisor restarts twice — a retry with no \
                 end is how a suite hides a boot that never comes back"
            );
        }
        Err(e) => {
            let msg = e
                .into_panic()
                .downcast_ref::<String>()
                .cloned()
                .unwrap_or_default();
            assert!(
                msg.contains("the engine did not get ready")
                    && msg.contains("did not answer within"),
                "the third stall ended without the engine's own answer that its boot's control \
                 statement did not answer: {msg}"
            );
            // The two restarts came first, so what failed is the third stall and not a boot that
            // never reached the bound at all.
            assert_eq!(
                restarts() - before_third,
                2,
                "the engine that had to fail on a third stall restarted {} times first: the policy \
                 is two restarts and then the engine's own answer",
                restarts() - before_third
            );
        }
    }
    eprintln!(
        "boot stall: two stalled in-process boots came up ready in {took:?} ({CONTROL_BOUND:?} per \
         control statement), the third failed the test with the engine's own answer"
    );
}

// --------------------------------------------------------------------------- OpenTelemetry

/// Where the two otel tests put the declarative-config file a run is pointed at: under the target
/// directory, never `/tmp` and never beside the sources (the rule lazyview's own tests follow in
/// `src/otel/tests.rs`).
fn otel_config_path(name: &str) -> std::path::PathBuf {
    let mut dir = std::env::temp_dir();
    if let Ok(t) = std::env::var("CARGO_TARGET_DIR") {
        dir = std::path::PathBuf::from(t);
    }
    dir = dir.join("lwf-otel-e2e");
    std::fs::create_dir_all(&dir).unwrap_or_else(|e| panic!("create {}: {e}", dir.display()));
    dir.join(name)
}

/// Writes one of the config consts above where the child will read it. The parse check is the point
/// of this helper: lazyview's own rule for a bad file is one `WARN` and a NORMAL START, so a brace
/// out of place here would not fail the test — it would run the child with telemetry off and leave a
/// "no spans arrived" failure for someone else to misread. (Observed: a batch config with one `}` too
/// many, an hour of drains, and a `the file is not valid JSON` line in the child's log the test never
/// looked at.) A test whose subject IS a bad file writes through `otel_config_path` instead, as
/// `a_malformed_otel_config_…` does.
fn write_otel_config(name: &str, text: &str) -> std::path::PathBuf {
    serde_json::from_str::<serde_json::Value>(text).unwrap_or_else(|e| {
        panic!("{name}: the test's own otel config is not valid JSON: {e}\n{text}")
    });
    let path = otel_config_path(name);
    std::fs::write(&path, text).unwrap_or_else(|e| panic!("write {}: {e}", path.display()));
    path
}

/// One watched table, one rule, one http target: what a run has to do anyway, so the spans the
/// next two tests read are the spans of a run that is doing its job.
async fn otel_shop(db: &Db, rule: &str) -> Mock {
    shop(db).await;
    let hook = Mock::start().await;
    hook.respond(|_| (200, "{}".into()));
    db.target("hook", "http", &hook.url(), None, "{}").await;
    db.exec_params(
        "INSERT INTO lazy_wire_fire_rule (name, target, template, debounce_ms) VALUES (?, ?, 'POST /hook HTTP/1.1\n\n{{join keys \",\"}}', 100)",
        (rule, "hook"),
    )
    .await;
    db.trigger(rule, "orders", Some("{{new.id}}"), None).await;
    hook
}

/// `OTEL_CONFIG_FILE` on a real run: the standard variable is the switch *and* the config, and the
/// spans lazyview's `src/binlog/stream.rs` opens leave the process. The child is the real binary
/// (not the in-process engine) because that is the thing an operator turns on: `src/config.rs`
/// gates the file, `src/engine.rs` hands it to `otel::init` with lazywf's own identity, and the
/// exporter the file names sends `ExportTraceServiceRequest` to the collector in
/// [`common::otlp`], which keeps the bytes and answers grpc-status 0.
///
/// What is asserted is what lazyview puts on the wire: the two span names it defines (one per
/// read batch, one per source transaction) with the attributes of each — the position and flavor of
/// a batch, the position, event count and row count of a transaction — exported over gRPC to the
/// endpoint *the file's* `${OTEL_EXPORTER_OTLP_ENDPOINT}` substitution names (lazyview installs no
/// SDK environment detector, so an export reaching this collector at all is the file having been the
/// config source). Since lazyview #466 the span names carry *this* host's prefix, `scope` of
/// `otel::Host` (which `src/engine.rs` passes as `lazy-wire-fire`): the names here are
/// `lazy-wire-fire.binlog.*`. Since lazyview #504 the attribute keys follow the same rule in the
/// other direction — an attribute the OTel semantic conventions own keeps their name verbatim (the
/// source's product is `db.system.name`), and every other key is this host's own
/// `lazy-wire-fire.<suffix>`, so a real export of this tool names no lazyview anywhere. Both halves
/// are asserted: the keys out of the spans themselves, and the absence over the whole message (lazyview's
/// own `each_host_names_its_own_scope_and_spans` proves the foreign-host half).
///
/// The resource is asserted now, on both sides of its one rule. lazyview's exporter wrappers
/// (`RateLimited` and `Built` in `src/otel.rs`) did not forward `SpanExporter::set_resource`, so
/// the SDK's no-op default ran and no resource — neither `service.name` nor `telemetry.sdk.*` —
/// ever reached a collector (lazyview #465, fixed upstream in e927495). What
/// goes out from this run is therefore the resource `otel::init` built: the host's
/// `service.name` (`lazy-wire-fire`) under the file's own attributes, and the file wins where it
/// names one of those keys itself. The first child here sets no `service.name` and the exported
/// resource must carry the host's; the second child's file sets one and it must be what goes
/// out. Both are read out of the resource itself (`Collector::resource_attributes`), which is what
/// #466 made necessary: the host's name is also the instrumentation scope of every span, so "the
/// host's name is nowhere in these bytes" stopped being a statement about the resource — and the
/// scope of all three children is asserted to be `lazy-wire-fire` anyway, since that is the half
/// the file cannot override. The host's own half of the seam (the file is the gate and the source,
/// and the name given to `init` is lazywf's) is likewise proven by `src/tests/config_otel_tests.rs`
/// and lazyview's tests.
///
/// Three children, one job each, because the third's load would slow the two that only read a
/// resource:
///
/// 1. a `simple` file with no `service.name`: the host's resource and both span names reach the
///    wire, and the child's log carries #490's downgrade `WARN` exactly once, naming the file;
/// 2. a `simple` file that names its own `service.name`: that name, not the host's default, is the
///    resource, while the scope stays the host's;
/// 3. a `batch` file and 300 single-row transactions: every span leaves in ONE export — the flush
///    `otel::shutdown` makes on SIGTERM, which is why no timer tick is allowed to compete for them
///    — and the test asserts that message was bigger than h2's initial flow-control window
///    (`Collector::largest_call_bytes`). Two things rest on that. A real collector must release
///    flow-control capacity as it reads, or an export over 64 KB never arrives at all (what CI hit;
///    `serve` does release it, and removing it makes this test fail with `65535 bytes, 0 whole
///    frame(s)`); and the exit path must flush, because nothing in that child is read until it has
///    exited. It is a batch case, so it is the one child whose file says `batch`: a `simple`
///    processor exports per span and could not make the message big at all, which is why children
///    one and two keep `simple` and stay the proof of #490's downgrade from a live run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn otel_config_file_exports_the_binlog_spans_of_a_run() {
    let root = need_db!();
    let db = Db::fresh(&root, "otel_export").await;
    let hook = otel_shop(&db, "otel").await;

    let collector = common::otlp::Collector::start().await;
    let file = write_otel_config(
        "on.json",
        r#"{
  "file_format": "1.2",
  "resource": { "attributes_list": "${OTEL_RESOURCE_ATTRIBUTES}" },
  "propagator": ["tracecontext", "baggage"],
  "tracer_provider": {
    "sampler": "always_on",
    "processors": [
      { "simple": { "exporter": { "otlp_grpc": {
          "endpoint": "${OTEL_EXPORTER_OTLP_ENDPOINT:-http://localhost:4317}",
          "timeout": "5s" } } } }
    ],
    "limits": { "attribute_count_limit": 128, "event_count_limit": 128, "link_count_limit": 128 }
  }
}"#,
    );
    let endpoint = collector.endpoint();
    let mut inst = common::fault::Lazy::start(
        "otel_export",
        &db,
        &[
            ("OTEL_CONFIG_FILE", file.to_str().expect("a utf-8 path")),
            ("OTEL_EXPORTER_OTLP_ENDPOINT", endpoint.as_str()),
        ],
        None,
    );
    assert!(
        inst.ready(60).await,
        "the child with telemetry on never became ready (the environment took it)"
    );

    db.exec("INSERT INTO orders VALUES (4101, 7, 'new', 1)")
        .await;
    db.exec("INSERT INTO orders VALUES (4102, 7, 'new', 2)")
        .await;
    wait_for(
        Duration::from_secs(20),
        "the action of the two rows",
        || async {
            let k = hook.keys_received();
            (k.contains("4101") && k.contains("4102")).then_some(())
        },
    )
    .await;

    // Condition-based, as everywhere in this suite: the spans arrive when the reader ends a
    // transaction, and a batch's span when the read loop goes quiet outside one. With #490 the
    // processors below (`simple`, which lazyview installs as batch) export on their own thread on
    // the batch schedule, so these waits are the export timer, not the span end: 30 s is several
    // ticks of lazyview's `BATCH_SCHEDULE_DELAY`.
    let sent = || collector.body_text();
    wait_for(
        Duration::from_secs(30),
        "the collector to see a read batch span",
        || async {
            sent()
                .contains("lazy-wire-fire.binlog.read_batch")
                .then_some(())
        },
    )
    .await;
    wait_for(
        Duration::from_secs(30),
        "the collector to see a source transaction span",
        || async {
            sent()
                .contains("lazy-wire-fire.binlog.transaction")
                .then_some(())
        },
    )
    .await;
    // The structural waits that go with the two above, and for their same reason: `body_text` shows
    // bytes as they arrive, while the two readers below answer only from a gRPC frame they read
    // whole. Waiting on the name alone let a run see the name in half a message and then read `[]`
    // for the resource around it (2026-12-03, CI). What an assertion reads is what its wait waits
    // for, so the answer cannot be taken from a different state than the one the wait proved.
    common::otlp::wait_for_export(
        &collector,
        Duration::from_secs(30),
        "the collector to read the host's resource out of an export",
        |c| {
            let r = c.resource_attributes();
            r.iter()
                .any(|(k, v)| k == "service.name" && v == "lazy-wire-fire")
                && r.iter()
                    .any(|(k, v)| k == "telemetry.sdk.name" && !v.is_empty())
        },
    )
    .await;
    // The two binlog spans by name, and the same whole-frame reason for waiting on the reader rather
    // than on `body_text`: what an assertion reads is what its wait waited for. Both names have to be
    // readable before the key assertions below, because a batch span and a transaction span are ended
    // at different moments — the transaction at its boundary, the batch when the read loop goes quiet
    // or a flush starts — so one can be in a parsed frame while the other is still on the wire.
    const BATCH: &str = "lazy-wire-fire.binlog.read_batch";
    const TX: &str = "lazy-wire-fire.binlog.transaction";
    common::otlp::wait_for_export(
        &collector,
        Duration::from_secs(30),
        "the collector to read both binlog spans out of an export",
        |c| {
            let names: Vec<String> = c.spans().into_iter().map(|s| s.name).collect();
            names.iter().any(|n| n == BATCH) && names.iter().any(|n| n == TX)
        },
    )
    .await;
    let body = sent();
    for (needle, what) in [
        (
            BATCH,
            "the span the read loop opens for one batch of events, under lazywf's own scope (#466)",
        ),
        (
            TX,
            "the span the reader opens for one source transaction, under the same prefix",
        ),
    ] {
        assert!(
            body.contains(needle),
            "{what} ({needle}) is not in what the collector was given:\n{}",
            body.chars().take(4000).collect::<String>()
        );
    }
    // The attribute keys, read out of the spans themselves — and each one checked on the span that
    // owns it, because an attribute of one span says nothing about another: `{scope}.events` on the
    // batch span would answer nothing about what a transaction span carries. lazyview #504 made the
    // key's spelling the host's own: an attribute the OTel conventions name goes out under that name
    // verbatim (`db.system.name`), and every other key is `{scope}.{suffix}` with this host's scope,
    // so a lazy-wire-fire run exports `lazy-wire-fire.*` and nothing named after the project the
    // reader was copied from. `body_text` cannot answer either half of that: the host's name is also
    // the instrumentation scope of every span (#466), so a dotted name anywhere in these bytes says
    // nothing about which field it sat in — and two of these five values are counts, not text at all,
    // which is why the reader has to render every `AnyValue` kind (`common::otlp::any_value`).
    let batch_attrs = collector.attributes_of(BATCH);
    let tx_attrs = collector.attributes_of(TX);
    // A panic message says which keys a span did carry, once each: the keys are the question, and
    // hundreds of transactions' worth of pairs would bury the answer.
    fn once(attrs: &[(String, String)]) -> Vec<&str> {
        let mut keys: Vec<&str> = attrs.iter().map(|(k, _)| k.as_str()).collect();
        keys.sort_unstable();
        keys.dedup();
        keys
    }
    for (span, attrs, key, what) in [
        (
            BATCH,
            &batch_attrs,
            "lazy-wire-fire.source.position",
            "the position the batch opened at, under the host's own key",
        ),
        (
            BATCH,
            &batch_attrs,
            "db.system.name",
            "the source's product, which the conventions name, so it keeps their name verbatim",
        ),
        (
            TX,
            &tx_attrs,
            "lazy-wire-fire.source.position",
            "where the transaction opened and, once it ended, where replay would restart",
        ),
        (
            TX,
            &tx_attrs,
            "lazy-wire-fire.events",
            "how many events the transaction covered — a count, so an integer attribute",
        ),
        (
            TX,
            &tx_attrs,
            "lazy-wire-fire.rows",
            "how many rows of it a rule was asked about — the other integer",
        ),
    ] {
        assert!(
            attrs.iter().any(|(k, _)| k == key),
            "{key} ({what}) is not an attribute of the {span} span: {} carried {:?}",
            span,
            once(attrs),
        );
    }
    // `db.system.name` is the DBMS product, not a label: `src/binlog/stream.rs`'s `flavor_name` is
    // the only thing that can put that value there.
    let flavor = batch_attrs
        .iter()
        .find(|(k, _)| k == "db.system.name")
        .map(|(_, v)| v.as_str());
    assert!(
        matches!(flavor, Some("mysql") | Some("percona") | Some("mariadb")),
        "db.system.name carries {flavor:?}, which is not a flavor the reader can name"
    );
    // The GTID of a transaction, when the server runs with GTIDs at all: MySQL without GTIDs (the
    // `mysql80*` legs, as in RDS's default parameter group) has none to carry, and lazyview sets the
    // key only where a GTID log event named one.
    let mut control = db.conn().await;
    let gtid_mode: Option<String> = control
        .query_first("SELECT @@GLOBAL.gtid_mode")
        .await
        .unwrap_or(None);
    control.disconnect().await.ok();
    if gtid_mode.as_deref() == Some("ON") {
        let gtid = tx_attrs
            .iter()
            .find(|(k, _)| k == "lazy-wire-fire.source.gtid")
            .map(|(_, v)| v.clone());
        assert!(
            gtid.as_deref()
                .is_some_and(|g| g.split(':').next().is_some_and(|u| u.len() == 36)),
            "this server runs with GTIDs, so a transaction span is expected to carry \
             lazy-wire-fire.source.gtid with a `uuid:seq` set; it carried {gtid:?} (transaction \
             spans carried {:?})",
            once(&tx_attrs),
        );
    }
    // And the other half of #504: no key or name of a real export names lazyview any more. A span
    // attribute, a span name or a resource attribute could all have carried it.
    assert!(
        !body.contains("lazyview."),
        "something in the exported message still names lazyview, which #504 ends: the spans and \
         their keys belong to the host that opened them. Batch spans carried {:?}, transaction \
         spans {:?}",
        once(&batch_attrs),
        once(&tx_attrs),
    );
    // The same negative once read as keys instead of as bytes: `#504` is about the *key*, so a decoded
    // key naming lazyview is the fault itself, and reading the keys means a `lazyview.` that happens
    // to sit inside a value can neither raise this nor hide in it.
    let named: Vec<String> = collector
        .span_attributes()
        .into_iter()
        .map(|(k, _)| k)
        .filter(|k| k.contains("lazyview"))
        .collect();
    assert!(
        named.is_empty(),
        "these span attribute keys still name lazyview, which #504 ends: {named:?}"
    );
    // The resource reaches the wire (lazyview #465): this file sets no `service.name`, so the one
    // the host handed `otel::init` goes out with every request, beside the SDK detector's own keys.
    // Both are read out of the *resource*, not out of the bytes anywhere in the request, because
    // #466 made a bare `contains` worthless here: the host's name is also the instrumentation
    // scope of every span, so it is in these bytes whatever the resource says.
    let resource = collector.resource_attributes();
    assert!(
        resource
            .iter()
            .any(|(k, v)| k == "service.name" && v == "lazy-wire-fire"),
        "the host's service.name, handed to init by src/engine.rs, is not the resource the \
         collector was given: {resource:?}"
    );
    assert!(
        resource
            .iter()
            .any(|(k, v)| k == "telemetry.sdk.name" && !v.is_empty()),
        "the SDK detector's key, which rides only on a resource that reached the exporter, is \
         not in it: {resource:?}"
    );
    // The namespace every span was opened under, which is the half of #466 an operator's file
    // cannot move: the host's own, never the one inherited from lazyview.
    let scopes = collector.scope_names();
    assert!(
        !scopes.is_empty() && scopes.iter().all(|s| s == "lazy-wire-fire"),
        "the spans came under another instrumentation scope than lazywf's: {scopes:?}"
    );
    // The one RPC it makes is the OTLP one, over gRPC.
    assert!(
        collector.calls() > 0,
        "the collector answered no export at all"
    );
    for p in collector.paths() {
        assert_eq!(
            p,
            common::otlp::TRACE_EXPORT_PATH,
            "exported somewhere else"
        );
    }
    assert!(
        collector
            .header("content-type")
            .is_some_and(|c| c.starts_with("application/grpc")),
        "the exporter did not speak gRPC: {:?}",
        collector.header("content-type")
    );

    // #490's promise, read where an operator reads it. This file names `simple`, and lazyview
    // installs it as a batch processor with exactly one `WARN` saying so. The in-process proof is
    // lazyview's own `a_files_simple_processor_becomes_a_batch_processor_with_one_warn`
    // (src/otel/tests.rs), which asserts the note against `seen_notes()` — the module's record of
    // what `warn_once` has said; what is asserted here is the same note surviving into a real run's
    // log, once, because a per-span version of it would be a log flood and silence would leave an
    // operator running a config that does not say what it does. `config_file_label` (src/otel.rs)
    // is what puts the operator's own path in the line, the same as #466 did for the malformed-file
    // WARN (whose in-process proof is lazyview's `a_malformed_config_file_warns_naming_its_path`).
    let log1 = std::fs::read_to_string(&inst.log_path)
        .unwrap_or_else(|e| panic!("read {}: {e}", inst.log_path.display()));
    let tail1 = || log1.lines().rev().take(30).collect::<Vec<_>>().join("\n");
    let downgrade = "simple exports synchronously";
    assert_eq!(
        log1.matches(downgrade).count(),
        1,
        "the child must say once that its `simple` processor was installed as a batch one:\n{}",
        tail1()
    );
    assert!(
        log1.lines()
            .any(|l| l.contains(downgrade) && l.contains(file.to_str().expect("a utf-8 path"))),
        "that WARN must name the file the operator pointed the run at:\n{}",
        tail1()
    );

    // The file's own `service.name` wins (the one priority `resource()` in `src/otel.rs`
    // keeps): a second child whose file names the service itself must export THAT name in its
    // resource, and the host's default must not be the service name of anything it sends. Since
    // #466 the assertion is made *inside* the resource, because the host's name still reaches this
    // collector too — as the instrumentation scope of every span, which no file can override — so
    // "the name is nowhere in the request" would now fail for the wrong reason and "it is in the
    // request" would pass for one.
    let collector2 = common::otlp::Collector::start().await;
    // `simple`, like the first child's, and for the same reason as the first child's: what this
    // child's job is stays one thing — the resource's priority. Nothing here needs a batch
    // processor's accumulation; the run that carries a message across h2's flow-control window is
    // the third child's job, below, where the file says `batch` because that case is a batch one.
    let file2 = write_otel_config(
        "on_named.json",
        r#"{
  "file_format": "1.2",
  "resource": { "attributes": [{ "name": "service.name", "value": "orders-relay" }] },
  "propagator": ["tracecontext", "baggage"],
  "tracer_provider": {
    "sampler": "always_on",
    "processors": [
      { "simple": { "exporter": { "otlp_grpc": {
          "endpoint": "${OTEL_EXPORTER_OTLP_ENDPOINT:-http://localhost:4317}",
          "timeout": "5s" } } } }
    ],
    "limits": { "attribute_count_limit": 128, "event_count_limit": 128, "link_count_limit": 128 }
  }
}"#,
    );
    let endpoint2 = collector2.endpoint();
    let mut inst2 = common::fault::Lazy::start(
        "otel_export_named",
        &db,
        &[
            ("OTEL_CONFIG_FILE", file2.to_str().expect("a utf-8 path")),
            ("OTEL_EXPORTER_OTLP_ENDPOINT", endpoint2.as_str()),
        ],
        None,
    );
    assert!(
        inst2.ready(60).await,
        "the second child (the file naming its own service) never became ready"
    );
    db.exec("INSERT INTO orders VALUES (4103, 7, 'named', 3)")
        .await;
    let sent2 = || collector2.body_text();
    wait_for(
        Duration::from_secs(30),
        "the second collector to see a read batch span",
        || async {
            sent2()
                .contains("lazy-wire-fire.binlog.read_batch")
                .then_some(())
        },
    )
    .await;
    // The structural wait that goes with the resource assertions below, for the reason the first
    // child's comment gives: `body_text` shows bytes as they arrive, while the reader answers only
    // from a gRPC frame it read whole.
    common::otlp::wait_for_export(
        &collector2,
        Duration::from_secs(30),
        "the second collector to read the file's service.name out of a resource",
        |c| {
            c.resource_attributes()
                .iter()
                .any(|(k, v)| k == "service.name" && v == "orders-relay")
        },
    )
    .await;
    let resource2 = collector2.resource_attributes();
    assert!(
        resource2
            .iter()
            .any(|(k, v)| k == "service.name" && v == "orders-relay"),
        "the file's own service.name is not the resource the second collector was given: \
         {resource2:?}"
    );
    assert!(
        !resource2
            .iter()
            .any(|(k, v)| k == "service.name" && v == "lazy-wire-fire"),
        "the host's default service.name went out although the file named one of its own: \
         {resource2:?}"
    );
    // And the scope stayed the host's: the file renames the service, not the code that opened the
    // span (#466 — `scope` is a parameter of `init`, never of the config file).
    let scopes2 = collector2.scope_names();
    assert!(
        !scopes2.is_empty() && scopes2.iter().all(|s| s == "lazy-wire-fire"),
        "the second run's spans came under another instrumentation scope: {scopes2:?}"
    );
    let stop2 = inst2.term().await;
    assert!(
        !stop2.is_environment_kill(),
        "the environment took the second child before its resource could be checked"
    );
    collector2.stop();

    // A third child, with the one job no short run can do: put a single export over h2's initial
    // flow-control window. The reader opens a transaction span per source transaction, so a few
    // hundred single-row transactions is a few hundred spans, which at the ~600 bytes each of these
    // spans cost (attributes, ids, and the resource every `ResourceSpans` repeats) is a message of
    // 100 KB-plus — well past the 65 535 bytes h2 lets a sender write before the receiver must say
    // the bytes are spent. That boundary is where CI stopped this test three rounds running, and
    // what it printed there (`65535 bytes, 0 whole frame(s)`) is what named the fault: a collector
    // that reads a body without calling `FlowControl::release_capacity` (tests/common/otlp.rs's
    // `serve`) hears one window and nothing after it, so the message never closes and the
    // structural readers have nothing to walk. A short run — either child above — stays inside one
    // window and cannot see that, so the case lives here as data.
    //
    // The file says `batch` because this is a batch case and only a batch processor can make it:
    // `schedule_delay` is pushed past the length of the test so no timer tick competes for the
    // spans, and all of them leave in the ONE export `otel::shutdown` flushes on SIGTERM. That
    // ordering does two more things. A `simple` processor exports per span and could never produce
    // a big message; and because nothing is read until the child has exited, a shutdown that failed
    // to flush would leave this collector empty and fail below rather than pass quietly.
    //
    // 300 is what this host's commit cost allows: one INSERT is one commit and one fsync, measured
    // here at ~84 ms (concurrent sessions do not coalesce it on this box), so the load is ~25 s.
    // Each is its own transaction on purpose — 300 rows in one statement is ONE transaction, and
    // therefore one span.
    let collector3 = common::otlp::Collector::start().await;
    let file3 = write_otel_config(
        "on_bulk.json",
        r#"{
  "file_format": "1.2",
  "resource": { "attributes": [{ "name": "service.name", "value": "orders-bulk" }] },
  "propagator": ["tracecontext", "baggage"],
  "tracer_provider": {
    "sampler": "always_on",
    "processors": [
      { "batch": { "exporter": { "otlp_grpc": {
          "endpoint": "${OTEL_EXPORTER_OTLP_ENDPOINT:-http://localhost:4317}",
          "timeout": "15s" } },
        "schedule_delay": "300s", "export_timeout": "30s",
        "max_queue_size": 16384, "max_export_batch_size": 8192 } }
    ],
    "limits": { "attribute_count_limit": 128, "event_count_limit": 128, "link_count_limit": 128 }
  }
}"#,
    );
    let endpoint3 = collector3.endpoint();
    let mut inst3 = common::fault::Lazy::start(
        "otel_export_bulk",
        &db,
        &[
            ("OTEL_CONFIG_FILE", file3.to_str().expect("a utf-8 path")),
            ("OTEL_EXPORTER_OTLP_ENDPOINT", endpoint3.as_str()),
        ],
        None,
    );
    assert!(
        inst3.ready(60).await,
        "the third child (the one that carries a big export) never became ready"
    );
    let mut bulk = db.conn().await;
    for i in 0..300u32 {
        bulk.query_drop(format!(
            "INSERT INTO orders VALUES ({}, 7, 'bulk', {i})",
            20_000 + i
        ))
        .await
        .unwrap_or_else(|e| panic!("bulk insert {i}: {e}"));
    }
    drop(bulk);
    let stop3 = inst3.term().await;
    assert!(
        !stop3.is_environment_kill(),
        "the environment took the third child before its export could be checked"
    );
    let sent3 = || collector3.body_text();
    wait_for(
        Duration::from_secs(30),
        "the third collector to see a read batch span",
        || async {
            sent3()
                .contains("lazy-wire-fire.binlog.read_batch")
                .then_some(())
        },
    )
    .await;
    common::otlp::wait_for_export(
        &collector3,
        Duration::from_secs(30),
        "the third collector to read a resource out of the flushed export",
        |c| {
            c.resource_attributes()
                .iter()
                .any(|(k, v)| k == "service.name" && v == "orders-bulk")
        },
    )
    .await;
    // The scope is the host's here too: the load does not change who opened the spans.
    let scopes3 = collector3.scope_names();
    assert!(
        !scopes3.is_empty() && scopes3.iter().all(|s| s == "lazy-wire-fire"),
        "the third run's spans came under another instrumentation scope: {scopes3:?}"
    );
    // And the load did its job: the export the two readers just walked crossed the window CI found.
    // Without this line every assertion above passes while the framing that broke there goes
    // untested, so the fixture is checked, not trusted.
    let largest = collector3.largest_call_bytes();
    assert!(
        largest > 65_535,
        "the largest export was {largest} bytes, no bigger than h2's initial flow-control window, \
         so this run never sent a message across the boundary the collector has to release \
         capacity for; the collector holds {}",
        collector3.debug_state()
    );
    collector3.stop();

    // The exit path flushes: SIGTERM (the harness's own child, whose pid it recorded) runs
    // `otel::shutdown`, which must not hang on a collector that has stopped answering.
    let stop = inst.term().await;
    assert!(
        !stop.is_environment_kill(),
        "the environment took the child before the exit path could be checked"
    );
    collector.stop();
}

/// A file that is there and readable but is not valid JSON is lazyview's answer, kept verbatim:
/// one `WARN`, a normal start, the pipeline running, and no telemetry — never a failed start
/// (`src/otel.rs`'s header: telemetry must not be able to stop a pipeline). So this asserts the
/// opposite of an error: the child becomes ready, its action fires, the collector is asked for
/// nothing, and the log says once what went wrong *and where*: since lazyview #466 `read_file`
/// prefixes the reason with the path, which is what makes one WARN line actionable when
/// `OTEL_CONFIG_FILE` can name any file (`config::read_file`'s own tests and lazyview's
/// `a_malformed_config_file_warns_naming_its_path` cover the module; this is the same line seen
/// from a real run's log).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_malformed_otel_config_warns_and_the_run_goes_on_without_telemetry() {
    let root = need_db!();
    let db = Db::fresh(&root, "otel_malformed").await;
    let hook = otel_shop(&db, "otelbad").await;

    // The collector is up so that "no telemetry" is an observed fact, not an absence of proof.
    let collector = common::otlp::Collector::start().await;
    // Written raw, NOT through `write_otel_config`: that helper refuses to hand a child a file that is not
    // valid JSON, and this test's whole subject IS a file that is not valid JSON — going through the helper
    // would test the helper and never reach the child (and it does fail: `the test's own otel config is not
    // valid JSON`, CI on `9f8da37`). What this test checks is that the refusal happens in the CHILD: the
    // WARN below, the normal start, the action, and zero exports.
    let file = otel_config_path("malformed.json");
    std::fs::write(
        &file,
        r#"{ "file_format": "1.2", "tracer_provider": { "processors": [ ---"#,
    )
    .unwrap_or_else(|e| panic!("write {}: {e}", file.display()));
    let endpoint = collector.endpoint();
    let mut inst = common::fault::Lazy::start(
        "otel_malformed",
        &db,
        &[
            ("OTEL_CONFIG_FILE", file.to_str().expect("a utf-8 path")),
            ("OTEL_EXPORTER_OTLP_ENDPOINT", endpoint.as_str()),
        ],
        None,
    );
    assert!(
        inst.ready(60).await,
        "a malformed telemetry file stopped the start: it must leave a WARN and a normal run"
    );

    db.exec("INSERT INTO orders VALUES (4201, 8, 'new', 1)")
        .await;
    wait_for(Duration::from_secs(20), "the action of the row", || async {
        hook.keys_received().contains("4201").then_some(())
    })
    .await;

    let log = std::fs::read_to_string(&inst.log_path)
        .unwrap_or_else(|e| panic!("read {}: {e}", inst.log_path.display()));
    assert!(
        log.contains("not valid JSON"),
        "the run said nothing about the file it refused:\n{}",
        log.lines().rev().take(30).collect::<Vec<_>>().join("\n")
    );
    assert!(
        log.contains(&file.display().to_string()),
        "the WARN must name the file the operator pointed the run at (lazyview #466):\n{}",
        log.lines().rev().take(30).collect::<Vec<_>>().join("\n")
    );
    assert!(
        log.contains("OpenTelemetry"),
        "the WARN must say which subsystem stayed off:\n{log}"
    );
    assert_eq!(
        collector.calls(),
        0,
        "a refused file still exported {} batch(es)",
        collector.calls()
    );

    let stop = inst.term().await;
    assert!(
        !stop.is_environment_kill(),
        "the environment took the child before the exit path could be checked"
    );
    collector.stop();
}

// --------------------------------------------------------------------------- BP-1

/// BP-1 (backpressure): over `LAZYWF_PENDING_BUDGET` buffered keys the reader pauses at the
/// next transaction boundary and the engine waits for its flushes to drain — the one state
/// where the reader stands still by choice while everything else keeps running. This test
/// pins the four things an operator would otherwise have to trust from a log line:
///
/// * The pause announces itself twice in the same instant it is taken — the WARN line
///   carrying its numbers, and `/metrics` flipping `lazywf_backpressure_paused` to 1 (the
///   engine sets the flag and the gauge in one arm, `src/engine.rs`). Those two are the
///   pause's witness, and step (3) waits on them together: the gauge through a 10 ms sampler
///   task, so catching the flip does not depend on the test happening to poll inside a pause
///   that may be only a few hundred ms long. The `/status` object (`backpressure.paused`,
///   `buffered_keys`, `paused_ms`, `budget_keys`) is a snapshot on the status tick whose
///   publish is one await on the engine's own loop: a short pause can fall entirely between
///   completed publishes, so the test waits on the snapshot only where the state is steady —
///   the RUNNING pair (gauge 0 with `paused: false` in one poll) — and pins the snapshot's
///   own consistency wherever it is caught saying paused.
/// * The overshoot above the budget stays inside one transaction: the pause is taken only at
///   a boundary, so the last commit before it is the only writer after the budget was last
///   checked. With 10-key transactions and a budget of 100, the pause's own WARN line reads
///   at most 110 — a bigger number would mean the reader kept applying commits while it said
///   it had stopped. (The WARN, not just any paused `/status` publish: the drain belongs to
///   the pause, so a publish taken after the `begin` that empties the buffer can read fewer
///   while the pause still holds — see step (3) below.)
/// * The drain works while paused: the flush that was already in flight completes (the slow
///   target answers), the next flush begins, and the pause ends by itself.
/// * Nothing is lost or duplicated by the pause: all 245 keys arrive with the same documents
///   they would have without a budget, each exactly once (there is no fault in this test for
///   the at-least-once window to open — the chaos seed B1 is where a dump cut during a
///   pause is exercised).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reader_pauses_over_the_pending_budget_and_resumes_when_the_flushes_drain() {
    let root = need_db!();
    let db = Db::fresh(&root, "bp1_budget").await;
    shop(&db).await;
    let mock = Mock::start().await;
    mock.respond(|_| (200, r#"{"errors":false,"items":[]}"#.into()));
    order_rule(&db, &mock).await;
    let metrics = Arc::new(lazy_wire_fire::metrics::Metrics::default());
    let inst = Instance::ready_with_metrics(
        config(&db, &[("LAZYWF_PENDING_BUDGET", "100")]),
        metrics.clone(),
    )
    .await;

    let bp = || -> serde_json::Value {
        inst.health
            .status()
            .get("backpressure")
            .cloned()
            .unwrap_or(serde_json::Value::Null)
    };
    // Owns its `Arc` (a `move` closure) so the backpressure sampler below can clone it into
    // its own task instead of borrowing the test's stack.
    let gauge = {
        let m = Arc::clone(&metrics);
        move || -> u64 {
            m.render()
                .lines()
                .find_map(|l| l.strip_prefix("lazywf_backpressure_paused "))
                .and_then(|v| v.trim().parse().ok())
                .expect("the backpressure gauge is on the exposition")
        }
    };
    // (0) The health status starts empty and fills only with the first `persist` (one status
    // tick): the first publish that carries the object must carry it whole. The gauge is read
    // in the same poll as that first object, so the quiet-start agreement is one instant and
    // not two reads that a pause could slip between (nothing is written yet here, so today no
    // transition could occur — but the gauge-vs-/status comparison is made the same way as
    // every other one in this test, so it cannot become the next two-instant flake).
    let b0 = wait_for(
        Duration::from_secs(30),
        "the first /status publish to carry the backpressure object, with the gauge \
         agreeing on running in the same poll",
        || async {
            let b = bp();
            (b.get("paused").is_some() && gauge() == 0).then_some(b)
        },
    )
    .await;
    assert_eq!(
        b0["budget_keys"], 100,
        "the budget as configured is what /status shows"
    );
    assert_eq!(
        b0["paused"], false,
        "quiet at the start: nothing is buffered"
    );
    assert!(
        b0["paused_ms"].is_null(),
        "no pause has begun before the burst, so the operator sees no paused duration: {b0}"
    );

    // The target is slow — late but in time: every flush spends seconds in flight, which is
    // what lets the buffer stand full while one lane carries it. Both halves of that were
    // idle-box numbers (FLAKE-22). `delay(2500, 3000)` fixed the flush window at 2.5 s under a
    // 3000 ms client timeout with 500 ms of margin, while the burst that has to out-fill the
    // window costs whatever the host charges for a commit: under an IO stall (the two recorded
    // failures ran in one; the scale that should have covered it did not see IO pressure — see
    // `wait_scale`) a 10-row write here takes hundreds of ms to seconds, the flushes — one
    // lane, each `begin` taking the whole buffer — then drain faster than the writes arrive,
    // the count never crosses the budget at a boundary, no pause ever starts, and wait (3)
    // below dies on its timeout without the engine having done anything wrong. So the flush
    // window is derived from the write cost it must outrun, the idiom
    // [`measured_write_cost`] carries for both twins of this premise: four burst-shaped
    // transactions (ten rows each) into a table no trigger of this rule watches — `items` is
    // nobody's trigger here, so these rows queue no key and answer none of the rule's selects
    // — the widest kept.
    db.exec("CREATE TABLE items (id INT PRIMARY KEY, name VARCHAR(20))")
        .await;
    let write = measured_write_cost(&db, "items", 4, 10, |i| format!("({i}, 'p')")).await;
    // One flush must outlast the burst's filling of the buffer, so the boundary that
    // crosses the budget — the 11th transaction's 110 over the budget of 100 — is reached
    // while a flush is in flight and a pause actually starts. The pause then holds for the
    // REST of that flush's window and no longer: the drain belongs to the flush, and the
    // burst's own cost pushes the boundary later into the window (the recorded failure,
    // with the box at 46 % IO stall, showed pauses of 1150 ms and 639 ms — the writes
    // cost the host far more per commit than the pre-burst measurement caught). So the
    // window is what makes a pause HAPPEN, never what makes it long: step (3) witnesses
    // the pause at its transition (the WARN and the gauge flip, said by the engine in one
    // breath) rather than waiting on the published snapshot, whose 200 ms tick is exactly
    // what an IO stall stretches first (`persist` is an await on the engine's own loop,
    // and its cadence is stamped at its start). Never under the 2.5 s the test always had
    // — on an idle host these are the same numbers as before.
    let delay_ms = (18 * write.as_millis() as u64).max(2500);
    // And late but in time at any load: the client's clock runs from its own send, the mock's
    // from arrival, and a stalled box stretches the way between them. A slip past the timeout
    // would make the flush a failure whose keys go back into the buffer — and the WARN's
    // `buffered=` that (3) reads against the one-transaction overshoot bound would then
    // stand further past the budget than the engine ever promised at a boundary, for a reason
    // the assertion says nothing about. Margin: four measured writes, never under 2.5 s.
    let timeout_ms = delay_ms + (4 * write.as_millis() as u64).max(2500);
    db.exec(&format!(
        "UPDATE lazy_wire_fire_target SET timeout_ms = {timeout_ms} WHERE name = 'search'"
    ))
    .await;
    // The engine must hold the new timeout before the first flush exists: the rule's own row
    // moved past the edit, which is the proof the reload that edit armed has run (the
    // `wait_rule_past` note; a target-row edit arms it exactly as a rule-row edit does).
    let edited_at = binlog_end(&db).await;
    db.tick().await;
    wait_rule_past(&db, "orders", &edited_at).await;
    // `delay` is armed before the first row so the very first flush of the test is the slow
    // one; the second argument is the number the target row now carries, so the mock's
    // late-answer ledger classifies exactly as the engine's own client will.
    mock.delay(delay_ms, timeout_ms);

    // (1) One small transaction first, and the wait for its flush to reach the target: the
    // rule's lane is its own, so a generation in flight is exactly the state in which new
    // marks can only pile up — the burst below is what pushes the buffer over the budget.
    db.exec("INSERT INTO orders VALUES (1, 1, 'new', 1.00),(2, 1, 'new', 1.00),(3, 1, 'new', 1.00),(4, 1, 'new', 1.00),(5, 1, 'new', 1.00)")
        .await;
    wait_for(
        Duration::from_secs(30),
        "the first flush to reach the (slow) target",
        || async { mock.arrived("/orders/_bulk").map(|_| ()) },
    )
    .await;

    // The gauge, sampled from just before the burst to the end of the test: the pause's
    // witness. The `/status` object is a snapshot on the engine's status tick
    // (LAZYWF_STATUS_MS, 200 ms here), and one publish is an await on the engine's own loop
    // whose cadence is stamped at its start
    // (`persist` in src/engine.rs), so under an IO stall the gap between completed publishes
    // stretches past the tick — and the pause this test creates is exactly as short as the
    // stall it runs under (the recorded failure, a box at 46 % IO stall: pauses of 1150 ms
    // and 639 ms, while the wait for `paused == true && gauge == 1` in ONE poll died on its
    // timeout: a pause can fall entirely between two completed publishes, and no poll
    // can catch a state no publish ever carried). The flag and the gauge, by contrast, flip
    // in the same arm that writes the pause's WARN line (the `BpEvent` arms in
    // src/engine.rs): a pause always says all three, whatever the publish cadence does. The
    // sampler ticks every 10 ms and stops when it has seen 1; the same wait below demands
    // the WARN with its boundary numbers, and the engine says them in that one instant — so
    // a flag that paused without raising the gauge, or a gauge that rose without the WARN,
    // is caught by the timeout, exactly as the same-poll read of `/status` and the gauge
    // used to catch them. It runs from just before the burst to the end of the test, which
    // also keeps (4) honest: a gauge that never moved at all is visible in
    // `paused_saw_running` below.
    let gauge_seen = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let paused_saw_running = Arc::new(std::sync::atomic::AtomicBool::new(false));
    {
        let (seen, running, gauge_s) = (
            gauge_seen.clone(),
            paused_saw_running.clone(),
            gauge.clone(),
        );
        tokio::spawn(async move {
            while !seen.load(std::sync::atomic::Ordering::Relaxed) {
                // One render per tick: the 1 that ends the sampler and the 0 that witnesses
                // the gauge does move are two reads of the same number.
                let g = gauge_s();
                if g == 1 {
                    seen.store(true, std::sync::atomic::Ordering::Relaxed);
                    break;
                }
                if g == 0 {
                    running.store(true, std::sync::atomic::Ordering::Relaxed);
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });
    }

    // (2) The burst: 24 transactions of 10 keys each, written while that flush is in
    // flight. The reader crosses the budget mid-burst and pauses at a boundary; the pause
    // can only end when a flush completes and the next one begins, so it holds for the rest
    // of the in-flight flush.
    let mut next = 6u32;
    for _ in 0..24 {
        let rows: Vec<String> = (next..next + 10)
            .map(|i| format!("({i}, 1, 'new', 1.00)"))
            .collect();
        db.exec(&format!("INSERT INTO orders VALUES {}", rows.join(",")))
            .await;
        next += 10;
    }
    assert_eq!(next, 246);

    // (3) The pause, witnessed at the instant it is taken: the sampler's gauge at 1 and the
    // WARN that names the boundary, demanded in one wait. The flag and the gauge are set in
    // the same arm that logs that line (the `BpEvent` arms in src/engine.rs), so the engine
    // says all three together whatever the publish cadence does — and an engine whose gauge
    // stayed 0 while it claimed a pause, or whose pause went unannounced, never satisfies
    // this wait and dies on its timeout, exactly as the same-poll read of `/status` and the
    // gauge used to. What this wait deliberately does NOT require is `/status` itself saying
    // `paused` in the same poll: that object is a snapshot published on the status tick, and
    // one publish is an await on the engine's own loop stamped at its start (`persist`), so
    // under an IO stall a pause as short as the stall (the recorded failure: 1150 ms and
    // 639 ms at 46 % IO pressure) can fall entirely between completed publishes — a state no
    // poll could ever catch, while the engine was right. The consistency the snapshot owes
    // the witness is pinned below, wherever the read catches it. The one-transaction
    // overshoot is asked of the WARN, never of a published `buffered_keys`: a publish during
    // a pause is not promised the boundary value (the drain belongs to the pause — the
    // `begin` that takes the whole remainder out of the buffer runs while the pause still
    // holds, and the resume is decided only on a later turn), and a load run (2026-12-07)
    // caught `{"paused":true,"paused_ms":3028,"buffered_keys":0}` beside the WARN that said
    // `buffered=110`. The WARN is the same numbers, said between the compare that set the
    // flag and the one that set the gauge: that is where the overshoot is a property of the
    // engine, and that is where it is asserted.
    let boundary = wait_for(
        Duration::from_secs(30),
        "the reader to pause over the pending budget: the sampler's gauge at 1 and the \
         pause's WARN line with its boundary numbers",
        || async {
            if !gauge_seen.load(std::sync::atomic::Ordering::Relaxed) {
                return None;
            }
            warnings().into_iter().find_map(|w| {
                if !w.contains("reader paused") || !w.contains("budget=100") {
                    return None;
                }
                w.split("buffered=")
                    .nth(1)?
                    .chars()
                    .take_while(|c| c.is_ascii_digit())
                    .collect::<String>()
                    .parse::<u64>()
                    .ok()
            })
        },
    )
    .await;
    assert!(
        boundary > 100 && boundary <= 110,
        "the reader said it paused at the boundary with {boundary} buffered: over the budget \
         of 100 (it paused because of it) and no further than one 10-key transaction past it \
         (only a boundary pause may do that)"
    );
    // The snapshot, read once at the instant the witness completed and pinned only where it
    // stands: an engine whose `/status` never said `paused` at all passes (3), and this is
    // where that costs it. If the pause's own publish did catch the state — the normal case
    // on an idle host, where a 200 ms tick lands inside a pause of seconds — it must tell the
    // story the witness told: the budget it paused over named, and a duration the operator
    // can read. That is the one published-`paused_ms` promise left standing (a number while
    // paused, no value while running, pinned in (0)), and the three fields are read together
    // in one `status_json` build (`self.bp.paused`, `self.buffered_keys` and
    // `self.bp.since.elapsed()` in src/engine.rs), so they cannot disagree with each other
    // inside one read — there is nothing to re-read at a second instant.
    let snap = bp();
    if snap["paused"] == true {
        assert_eq!(
            snap["budget_keys"], 100,
            "the pause the gauge and the WARN said names the budget it paused over: {snap}"
        );
        assert!(
            snap["paused_ms"].is_number(),
            "a snapshot that says paused shows the operator how long it has held: {snap}"
        );
    }
    // The sampler saw the gauge at 0 before it caught the 1: the number moves, so a gauge
    // frozen at one value cannot pass as a pause's witness.
    assert!(
        paused_saw_running.load(std::sync::atomic::Ordering::Relaxed),
        "the gauge never read 0 before the pause, so its 1 is no witness"
    );

    // (4) The drain ends the pause by itself: the in-flight flush answers, `begin` takes the
    // whole rest (the counter falls to zero and then below the 90 % resume mark — the
    // hysteresis cannot strand a reader with an empty buffer), and the rest of the burst is
    // read. A second, shorter pause may follow as the rest crosses the budget; what is
    // asserted here is that the engine does not need a push to leave the pause. The gauge and
    // /status are read in the SAME poll and the pair is accepted only when both say running:
    // reading the gauge at a separate instant after this wait can catch a second pause that
    // began after the /status snapshot the wait already accepted (the gauge flips to 1 at the
    // transition while /status still says running because its snapshot predates that pause —
    // main's CI: resume at +0 ms, a second pause at +7 ms, the standalone `gauge()` read then
    // saw 1). That is a race between the test's two reads, not in the engine: inside the engine
    // the flag and the gauge are set in one arm (the BpEvent arms in src/engine.rs) and never
    // disagree inside a transition. Accepting the pair in one poll keeps the claim exactly as
    // strong as the old assert: if the gauge stayed 1 while /status said running for the whole
    // wait, no poll would ever accept it and wait_for fails on its timeout.
    wait_for(
        Duration::from_secs(90),
        "the reader to resume once the flushes drained the buffer and the exposition to say \
         running once /status does (the gauge reads 0 while /status says running, same poll)",
        || async { (bp()["paused"] == false && gauge() == 0).then_some(()) },
    )
    .await;

    // (5) The pause cost nothing: every key arrived with the document it would have had
    // without a budget, each exactly once.
    let docs = wait_for(
        Duration::from_secs(60),
        "all 245 keys to be delivered",
        || async {
            let d = last_docs(&mock.requests());
            let all = (1..246u32).all(|i| {
                d.get(&i.to_string())
                    .filter(|v| v.as_ref().is_some_and(|v| v["status"] == "new"))
                    .is_some()
            });
            all.then_some(d)
        },
    )
    .await;
    let ops: usize = mock
        .requests()
        .iter()
        .map(|r| {
            r.ndjson()
                .iter()
                .filter(|l| l.get("update").is_some())
                .count()
        })
        .sum();
    assert_eq!(
        ops, 245,
        "a pause is not a reason to deliver a key twice: {ops} update operations for 245 keys"
    );
    assert_eq!(docs.len(), 245, "one document per key");
}

// ---------------------------------------------------------------------------------------------
// BP-2 (lazyview #567 on this side): the paused consumer and its session `net_write_timeout`.

/// Seconds of session `net_write_timeout` for the reader the server has to end, and for the one it
/// must leave alone. Far apart on purpose (the numbers lazyview's own case #764 pinned): the low
/// one is what the server has to obey, the high one sits so far above it that the second reader
/// is still blocked in the same write on the same source at the same moment the first is gone.
const NWT_DIED_S: i64 = 2;
const NWT_LIVES_S: i64 = 600;
/// How far the server's own global has to sit above [`NWT_DIED_S`] for the case to prove anything:
/// at a global near the session value, "killed at the session value" and "killed at the global"
/// are the same observation. Both families ship 60; the case reads the real number and refuses to
/// run below this floor rather than report a proof it did not make. Never `SET GLOBAL` here — the
/// servers are shared, and the proof is a SESSION value from the first line down.
const NWT_GLOBAL_FLOOR_S: i64 = 30;
/// The rows both readers deliver before they stop polling for good (their ids are `1..=NWT_SEEN`).
const NWT_SEEN: i64 = 5;
/// The backlog that fills a dump connection's socket buffers — the only state in which the
/// server's blocked write and `net_write_timeout` mean anything — written **before** the readers
/// connect, so the block starts at the dump request and no concurrent writer sits in the clock.
/// [`NWT_BULK`] × 4 KB is more than the two socket buffers, the server's dump queue and the
/// client's read buffer together can hold still (lazyview #764 measured the same shape).
const NWT_BULK: i64 = 6_000;
/// Rows per statement of the backlog: one rows event of about 1 MB, under every server's
/// `max_allowed_packet` (MariaDB 10.11's default is 16 MB).
const NWT_BATCH: usize = 250;
/// Bytes of pad per row of the backlog.
const NWT_PAD: usize = 4_000;
/// What the witness allows above the timeout it is proving: the process list is read per poll and
/// the server rounds its own timer. The bound that has to hold tightly is the *lower* one (no
/// kill may precede the timeout it obeys); this one only has to stay clear of the global.
const NWT_SLACK: Duration = Duration::from_secs(15);

/// The same `rows` of the backlog, `NWT_BATCH` statements' worth at a time: one rows event of
/// about 1 MB each, ids `from..=to`, every row carrying a pad of [`NWT_PAD`] bytes.
async fn nwt_insert(db: &Db, table: &str, from: i64, to: i64) {
    let pad = "x".repeat(NWT_PAD);
    let mut id = from;
    while id <= to {
        let mut sql = format!("INSERT INTO `{table}` (id, pad) VALUES ");
        let mut n = 0usize;
        while id <= to {
            if n > 0 {
                sql.push_str(", ");
            }
            sql.push_str(&format!("({id}, '{pad}')"));
            id += 1;
            n += 1;
            if n == NWT_BATCH {
                break;
            }
        }
        db.exec(&sql).await;
    }
}

/// The server's dump sessions of one replication account: `(id, user, host)` of every
/// `Binlog Dump` thread it owns. The process list names the **replica user** of a dump session
/// and nothing else of the connection that asked for the dump — the only thing that tells two
/// paused readers apart, which is why every case here connects as accounts of its own.
async fn dump_sessions(db: &Db, user: &str) -> Vec<(u64, String, String)> {
    // The name is this case's own (`lwbp2*` + a suffix from the clock), never input, so the
    // literal is the only way to put it in a statement the harness's `query` can take.
    db.query::<(u64, String, String)>(&format!(
        "SELECT id, IFNULL(user, ''), IFNULL(host, '') FROM information_schema.processlist \
         WHERE command LIKE 'Binlog Dump%' AND user = '{user}'"
    ))
    .await
}

/// The dsn of one of the case's replication accounts: the suite's server, the account's own
/// credentials, and no default database (a dump asks for nothing else and uses none).
fn account_dsn(db: &Db, user: &str) -> String {
    let rest = db.dsn.split_once("://").map(|(_, r)| r).unwrap_or(&db.dsn);
    let authority = rest.rsplit_once('@').map(|(_, a)| a).unwrap_or(rest);
    format!("mysql://{user}:pw@{authority}")
}

/// Reads the case's rows off `r` until the row `stop` has been delivered, and returns every id
/// this reader delivered together with the position of the `Commit` that follows `stop` — the
/// position a consumer would save, and the one it resumes from.
///
/// The caller stops polling `r` when it wants the reader paused: that is the whole pause, no
/// thread parked and no clock held — the server simply finds nobody reading the socket.
async fn nwt_read(
    r: &mut lazyview::binlog::BinlogReader,
    schema: &str,
    stop: i64,
    tag: &str,
) -> (Vec<i64>, lazyview::source::Position) {
    use lazyview::source::{Item, RowsKind};
    // The one column this case reads is the id, decoded the way the engine decodes it (the
    // crate's own layout for the two columns the case creates: a plain BIGINT and a plain
    // VARCHAR). Values are read by ordinal, which is what a full image is: an INSERT's image is
    // never the minimized one (`binlog_row_image` minimizes the *before* image), so every row
    // this case reads carries both its columns.
    let layout = lazy_wire_fire::rows::Layout::new(
        vec!["id".into(), "pad".into()],
        vec![
            lazy_wire_fire::rows::ColKind::Plain,
            lazy_wire_fire::rows::ColKind::Plain,
        ],
    );
    let mut ours: std::collections::BTreeSet<u64> = std::collections::BTreeSet::new();
    let mut ids: Vec<i64> = Vec::new();
    let mut at_stop = false;
    let mut saved: Option<lazyview::source::Position> = None;
    let deadline = std::time::Instant::now() + Duration::from_secs(120);
    while saved.is_none() {
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        let item = match tokio::time::timeout(left, r.next()).await {
            Ok(Ok(Some(i))) => i,
            Ok(Ok(None)) => panic!(
                "{tag}: the server closed the stream after {} ids",
                ids.len()
            ),
            Ok(Err(e)) => panic!("{tag}: the stream failed after {} ids: {e:#}", ids.len()),
            Err(_) => panic!(
                "{tag}: nothing to read for 120s after {} ids (want {stop})",
                ids.len()
            ),
        };
        match item {
            Item::TableMap {
                table_id,
                schema: s,
                table,
                ..
            } if s == schema && table == "t" => {
                ours.insert(table_id);
            }
            Item::Rows {
                table_id,
                kind,
                event,
            } if ours.contains(&table_id) => {
                assert_eq!(
                    kind,
                    RowsKind::Insert,
                    "{tag}: only inserts are written to t"
                );
                let rows = r
                    .decoded_rows(table_id, &event)
                    .unwrap_or_else(|e| panic!("{tag}: decoding a rows event: {e:#}"));
                for (before, after) in &rows.rows {
                    assert!(
                        before.is_none(),
                        "{tag}: an insert event carries a before image"
                    );
                    let id = layout
                        .value(
                            after
                                .as_ref()
                                .unwrap_or_else(|| panic!("{tag}: an insert with no after image")),
                            0,
                        )
                        .as_i64()
                        .unwrap_or_else(|| panic!("{tag}: the id column is not an integer"));
                    ids.push(id);
                    at_stop |= id == stop;
                }
            }
            // The first boundary after our last row is our own group's: binlog groups are atomic,
            // so no other session's commit can come between our rows event and its XID.
            Item::Commit { pos } if at_stop => saved = Some(pos),
            _ => {}
        }
    }
    (ids, saved.expect("the loop ends on a saved position"))
}

/// The one way these cases ask the server who it is and what its global write timeout is.
async fn nwt_server_facts(db: &Db) -> (lazyview::source::Flavor, String, i64) {
    let mut c = db.conn().await;
    let info = lazyview::binlog::server_info(&mut c)
        .await
        .expect("reading the server's identity");
    let global: i64 = c
        .query_first::<i64, _>("SELECT @@GLOBAL.net_write_timeout")
        .await
        .expect("reading @@GLOBAL.net_write_timeout")
        .expect("the variable exists on both families");
    drop(c);
    (info.flavor, info.version, global)
}

/// #567 on the host side, at the reader level (the engine-level twin is the backpressure case
/// below): a consumer that stops polling `next()` while its target drains must not pay for its
/// own pause with the server's **global** `net_write_timeout` — it asks for a session value at
/// connect (lazyview #764's `connect_session`) and the server obeys it for its dump thread.
///
/// Two readers pause on the same source, on the same 24 MB of backlog the server has to write to
/// each of them, so both dump threads sit blocked in their write. One asked for 2 s of session
/// `net_write_timeout` at connect, the other for 600 s:
///
/// * the 2 s reader's dump thread is gone from the process list, and the time it took sits inside
///   `[2s, 2s + slack]` — a kill that cannot have come from the global, which the case reads and
///   requires at 30 s at least;
/// * at that same instant the 600 s reader's dump thread is still there, and its stream still
///   delivers every id it had not polled: two identically paused readers, one dead and one alive,
///   is the SESSION-not-GLOBAL half of the proof (a global timeout takes both);
/// * the dead one reconnects from the position it saved before the pause and reads the backlog
///   through the sentinel: its ids before the pause and its ids after the resume are one
///   contiguous run with nothing lost and nothing repeated.
///
/// What each family's dump thread is caught doing while it blocks is printed, not assumed — the
/// states differ (MySQL's `Sending to client` against MariaDB's queue thread) and the measured
/// difference belongs in the PR body, not in a skip.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stalled_reader_dies_at_its_session_timeout_while_its_twin_survives() {
    let root = need_db!();
    let db = Db::fresh(&root, "bp2_pair").await;
    let (flavor, version, global) = nwt_server_facts(&db).await;
    assert_ne!(
        flavor,
        lazyview::source::Flavor::Postgres,
        "no binlog dump thread here"
    );
    assert!(
        global >= NWT_GLOBAL_FLOOR_S,
        "@@GLOBAL.net_write_timeout is {global}s on {version} and the case needs at least \
         {NWT_GLOBAL_FLOOR_S}s to tell a session kill from a global one (both families default \
         to 60; raise it for this run instead of losing the proof)"
    );

    // Two accounts, because the process list tells dump threads apart by their replica user and
    // nothing else. REPLICATION SLAVE only: a dump asks for nothing else.
    let sfx = format!(
        "{:x}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
            & 0xff_ffff
    );
    let user_a = format!("lwbp2a{sfx}");
    let user_b = format!("lwbp2b{sfx}");
    db.exec("CREATE TABLE t (id BIGINT PRIMARY KEY, pad VARCHAR(4000) NOT NULL)")
        .await;
    for u in [&user_a, &user_b] {
        db.exec(&format!("CREATE USER '{u}'@'%' IDENTIFIED BY 'pw'"))
            .await;
        db.exec(&format!("GRANT REPLICATION SLAVE ON *.* TO '{u}'@'%'"))
            .await;
    }

    let opts = |user: &str| -> mysql_async::Opts {
        let b = mysql_async::OptsBuilder::from_opts(
            lazyview::binlog::replica_opts(&account_dsn(&db, user)).unwrap(),
        )
        .db_name(None::<String>);
        mysql_async::Opts::from(b)
    };
    let died = lazyview::binlog::SessionVar::new("net_write_timeout", NWT_DIED_S).unwrap();
    let lives = lazyview::binlog::SessionVar::new("net_write_timeout", NWT_LIVES_S).unwrap();
    let last_id = NWT_SEEN + NWT_BULK + 1;

    // The backlog first, with nobody connected: nothing blocks while it is written.
    let mut c = db.conn().await;
    let start = lazyview::binlog::current_position(&mut c).await.unwrap();
    drop(c);
    nwt_insert(&db, "t", 1, NWT_SEEN).await;
    nwt_insert(&db, "t", NWT_SEEN + 1, NWT_SEEN + NWT_BULK).await;
    nwt_insert(&db, "t", last_id, last_id).await;

    // A pauses here, at 2 s. Its clock starts at the connect, because that is the request the
    // server's dump thread starts writing on.
    let t0 = std::time::Instant::now();
    let mut a = lazyview::binlog::BinlogReader::connect_session(
        opts(&user_a),
        test_server_id(),
        flavor,
        &start,
        None,
        Duration::ZERO,
        None,
        std::slice::from_ref(&died),
    )
    .await
    .expect("connecting the reader that must be killed");
    let (seen_a, saved) = nwt_read(&mut a, &db.schema, NWT_SEEN, "A(paused)").await;
    assert_eq!(
        seen_a,
        (1..=NWT_SEEN).collect::<Vec<_>>(),
        "A delivered its first ids"
    );

    // B pauses the same way at 600 s: same source, same backlog, same blocked write.
    let mut b = lazyview::binlog::BinlogReader::connect_session(
        opts(&user_b),
        test_server_id(),
        flavor,
        &start,
        None,
        Duration::ZERO,
        None,
        std::slice::from_ref(&lives),
    )
    .await
    .expect("connecting the reader that must survive");
    let (seen_b, _) = nwt_read(&mut b, &db.schema, NWT_SEEN, "B(paused)").await;
    assert_eq!(
        seen_b,
        (1..=NWT_SEEN).collect::<Vec<_>>(),
        "B delivered its first ids"
    );

    // Wait for the server to end A's dump thread, and take B's state in the same read: that
    // instant is the whole proof, so nothing may run between the two observations.
    let with_a_gone = wait_for(
        Duration::from_secs(90),
        "the server to end A's dump thread while B's stays",
        || async {
            let all = dump_sessions(&db, &user_a).await;
            if !all.is_empty() {
                return None;
            }
            let with_a_gone = dump_sessions(&db, &user_b).await;
            with_a_gone.len().eq(&1).then_some(with_a_gone)
        },
    )
    .await;
    let after = t0.elapsed();
    println!(
        "[bp2] {flavor:?} v{version}: global net_write_timeout {global}s, A's session \
         {NWT_DIED_S}s, B's session {NWT_LIVES_S}s; B's dump thread alive {after:?} after A's \
         connect, when A's own was ended: {with_a_gone:?}"
    );
    assert!(
        after >= Duration::from_secs(NWT_DIED_S as u64 - 1),
        "A's dump thread was ended after {after:?}, sooner than the {NWT_DIED_S}s its own session \
         was set to: something other than net_write_timeout ended it"
    );
    assert!(
        after <= Duration::from_secs(NWT_DIED_S as u64) + NWT_SLACK,
        "A's dump thread lived {after:?} on a {NWT_DIED_S}s session timeout while the global is \
         {global}s: the session value did not govern the kill"
    );

    // And not only in the process list: B's stream is live at the reader level too, with the
    // whole backlog it never polled still in order behind it.
    let (b_ids, _) = nwt_read(&mut b, &db.schema, NWT_SEEN + NWT_BULK, "B(resumed)").await;
    assert_eq!(
        b_ids,
        ((NWT_SEEN + 1)..=(NWT_SEEN + NWT_BULK)).collect::<Vec<_>>(),
        "B read {} ids after its pause, the whole backlog in order",
        b_ids.len()
    );
    b.close().await.ok();

    // The resume: the dead reader comes back at the position it saved before the pause. It asks
    // for the long timeout again — this is the connection a consumer keeps, and it is about to
    // read again under the same conditions; A's 2 s was the one that had to die.
    drop(a);
    let mut a2 = lazyview::binlog::BinlogReader::connect_session(
        opts(&user_a),
        test_server_id(),
        flavor,
        &saved,
        None,
        Duration::ZERO,
        None,
        std::slice::from_ref(&lives),
    )
    .await
    .expect("resuming the killed reader from its saved position");
    let (a2_ids, end) = nwt_read(&mut a2, &db.schema, last_id, "A(resumed)").await;
    let mut stitched = seen_a.clone();
    stitched.extend(a2_ids.iter().copied());
    let want: Vec<i64> = (1..=last_id).collect();
    let first_missing = want
        .iter()
        .zip(stitched.iter())
        .find(|(w, g)| w != g)
        .map(|(w, g)| format!("expected {w}, got {g}"))
        .unwrap_or_else(|| "none".into());
    assert_eq!(
        stitched,
        want,
        "the pause lost or repeated rows: {} ids before it (1..={NWT_SEEN}) and {} after the \
         resume at {saved}, want the contiguous run 1..={last_id}; first difference: \
         {first_missing}",
        seen_a.len(),
        a2_ids.len(),
    );
    assert_ne!(
        end, saved,
        "the resume from {saved} read {last_id} rows and did not move the \
                            position"
    );
    println!("[bp2] resumed at {saved}, converged at {end}: {last_id} rows, none lost or repeated");
    a2.close().await.ok();
    for u in [&user_a, &user_b] {
        db.exec(&format!("DROP USER IF EXISTS '{u}'@'%'")).await;
    }
}

/// #567's lazywf half, at the engine: the BP-1 pause (the reader stops polling while the flushes
/// drain) may outlast the server's own `net_write_timeout`, and with it the server would end the
/// dump thread in the middle of the pause and the engine would pay for a pause it chose with a
/// reconnect. With `LAZYWF_NET_WRITE_TIMEOUT_MS` above the worst pause the same session setting
/// #764 put on the reader's connect keeps the stream: this case pauses the reader over the
/// pending budget, feeds the dump 24 MB it cannot write, holds that state past the server's
/// global plus margin, and demands of the engine's own dump session that it never left the
/// process list — the same `(id, host)` the pause started on — and then that the reader reads
/// the whole backlog on that same connection and every key arrives.
///
/// A real backpressure pause, not a parked socket: the budget is 100 keys, one flush is held in
/// flight by the slow target, and the burst carries the buffer past the budget while it sits.
/// Nothing here touches the server's globals: the proof is that the engine's own SESSION value
/// outran them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backpressure_pause_outlasts_the_server_timeout_when_the_session_value_is_higher() {
    let root = need_db!();
    let db = Db::fresh(&root, "bp2_hold").await;
    shop(&db).await;
    let mock = Mock::start().await;
    mock.respond(|_| (200, r#"{"errors":false,"items":[]}"#.into()));
    order_rule(&db, &mock).await;
    let (flavor, version, global) = nwt_server_facts(&db).await;
    assert_ne!(
        flavor,
        lazyview::source::Flavor::Postgres,
        "no binlog dump thread here"
    );
    assert!(
        global >= NWT_GLOBAL_FLOOR_S,
        "@@GLOBAL.net_write_timeout is {global}s on {version}: the case needs a global above \
         its session kill to tell the two apart"
    );

    // The engine's binlog account, so its dump thread is the only one the process-list reads
    // attribute to `user`: the proof follows that one session through the whole hold.
    let sfx = format!(
        "{:x}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
            & 0xff_ffff
    );
    let user = format!("lwbp2e{sfx}");
    db.exec(&format!("CREATE USER '{user}'@'%' IDENTIFIED BY 'pw'"))
        .await;
    db.exec(&format!(
        "GRANT REPLICATION SLAVE, REPLICATION CLIENT, SELECT ON *.* TO '{user}'@'%'"
    ))
    .await;

    // The target holds one flush in flight past the whole hold: the server's global plus margin
    // (the mock answers late but in time, and the target row's timeout outruns the answer).
    let hold_ms = (global as u64 + 25) * 1_000;
    let delay_ms = (global as u64 + 70) * 1_000;
    db.exec(&format!(
        "UPDATE lazy_wire_fire_target SET timeout_ms = {} WHERE name = 'search'",
        delay_ms + 30_000
    ))
    .await;

    let metrics = Arc::new(lazy_wire_fire::metrics::Metrics::default());
    let inst = Instance::ready_with_metrics(
        config(
            &db,
            &[
                ("LAZYWF_PENDING_BUDGET", "100"),
                ("LAZYWF_NET_WRITE_TIMEOUT_MS", "300000"),
                ("LAZYWF_BINLOG_USER", &user),
                ("LAZYWF_BINLOG_PASSWORD", "pw"),
            ],
        ),
        metrics.clone(),
    )
    .await;

    let gauge = {
        let m = Arc::clone(&metrics);
        move || -> u64 {
            m.render()
                .lines()
                .find_map(|l| l.strip_prefix("lazywf_backpressure_paused "))
                .and_then(|v| v.trim().parse().ok())
                .expect("the backpressure gauge is on the exposition")
        }
    };
    let bp = || -> serde_json::Value {
        inst.health
            .status()
            .get("backpressure")
            .cloned()
            .unwrap_or(serde_json::Value::Null)
    };

    // (1) The engine's own dump session: exactly one, identified by its account and its `(id,
    // host)`, the handle the whole case follows.
    let session = wait_for(
        Duration::from_secs(60),
        "the engine's binlog dump session to appear",
        || async {
            let s = dump_sessions(&db, &user).await;
            (s.len() == 1).then(|| s[0].clone())
        },
    )
    .await;
    println!(
        "[bp2] {flavor:?} v{version}: global net_write_timeout {global}s, the engine's \
              session asks for 300s; dump session {session:?}"
    );

    // (2) One small transaction, its flush slow (armed to answer only at `delay_ms`), and the
    // burst that carries the buffer past the budget while that flush sits: the pause is BP-1's
    // own, exactly as `reader_pauses_over_the_pending_budget...` builds it.
    mock.delay(delay_ms, delay_ms + 30_000);
    db.exec("INSERT INTO orders VALUES (1, 1, 'new', 1.00),(2, 1, 'new', 1.00),(3, 1, 'new', 1.00),(4, 1, 'new', 1.00),(5, 1, 'new', 1.00)")
        .await;
    wait_for(
        Duration::from_secs(30),
        "the first flush to reach the (slow) target",
        || async { mock.arrived("/orders/_bulk").map(|_| ()) },
    )
    .await;
    let mut next = 6u32;
    for _ in 0..24 {
        let rows: Vec<String> = (next..next + 10)
            .map(|i| format!("({i}, 1, 'new', 1.00)"))
            .collect();
        db.exec(&format!("INSERT INTO orders VALUES {}", rows.join(",")))
            .await;
        next += 10;
    }
    assert_eq!(next, 246);
    wait_for(
        Duration::from_secs(60),
        "the reader to pause over the pending budget (the gauge at 1)",
        || async { (gauge() == 1).then_some(()) },
    )
    .await;

    // (3) The backlog, written while the reader stands still: the dump thread now has 24 MB to
    // hand to a socket nobody reads, and sits blocked in its write for the rest of the case.
    // Its session says `net_write_timeout = 300`; the server's global says `{global}`.
    db.exec("CREATE TABLE items (id BIGINT PRIMARY KEY, pad VARCHAR(4000) NOT NULL)")
        .await;
    nwt_insert(&db, "items", 1, NWT_BULK).await;
    let blocked = std::time::Instant::now();

    // (4) The hold: past the server's own timeout plus margin, the engine's dump session is the
    // one instant it started the pause on — same id, same host — while the reader is still
    // paused. A dump thread the server ended does not come back with its id, and a reconnect
    // opens a new one: the pair `(id, host)` cannot survive either.
    wait_for(
        Duration::from_secs(global as u64 + 120),
        "the engine's dump session to outlast the server's own net_write_timeout while paused",
        || async {
            if blocked.elapsed() < Duration::from_millis(hold_ms) {
                return None;
            }
            let now = dump_sessions(&db, &user).await;
            (gauge() == 1 && now.first() == Some(&session)).then_some(())
        },
    )
    .await;
    println!(
        "[bp2] the dump session survived {} of blocked write (global {global}s, session 300s) \
         on {session:?}",
        blocked.elapsed().as_secs()
    );

    // (5) The drain and the resume: the held flush answers (the mock's delay has nearly run by
    // now, and later flushes go fast again), the reader resumes from where it stopped — the same
    // connection, the whole backlog in front of it — and every key arrives. Nothing is lost or
    // repeated by a pause the dump thread survived.
    mock.heal();
    wait_for(
        Duration::from_secs(delay_ms / 1_000 + 90),
        "the reader to resume once the flush drained (the gauge at 0 with /status running)",
        || async { (bp()["paused"] == false && gauge() == 0).then_some(()) },
    )
    .await;
    assert_eq!(
        dump_sessions(&db, &user).await.first(),
        Some(&session),
        "the resumed reader runs on the dump connection the pause started on, not a new one"
    );
    wait_for(
        Duration::from_secs(120),
        "all 245 keys to be delivered",
        || async {
            let d = last_docs(&mock.requests());
            let all = (1..246u32).all(|i| {
                d.get(&i.to_string())
                    .filter(|v| v.as_ref().is_some_and(|v| v["status"] == "new"))
                    .is_some()
            });
            all.then_some(())
        },
    )
    .await;
    db.exec(&format!("DROP USER IF EXISTS '{user}'@'%'")).await;
    inst.stop().await;
}
