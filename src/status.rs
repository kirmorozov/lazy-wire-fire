//! `lazy_wire_fire_status`: per rule (and `*` for the instance), the binlog position up to which
//! every action met `expect`. Only what a restart needs is kept here; key buffers live in memory.

use std::collections::HashMap;

use anyhow::{bail, Context, Result};
use mysql_async::prelude::*;
use mysql_async::{Conn, Row};

use lazyview::source::Position;

/// The instance's own row: where the stream resumes, and the server it belongs to.
pub const INSTANCE_ROW: &str = "*";

/// The largest cursor text the `binlog_cursor` column holds whole: a `MEDIUMTEXT` is 2^24−1
/// **bytes** wide, and the value travels inside a statement (`INSERT … VALUES (… ? …)`), so a
/// cursor that wanted every last byte of the column could never be sent to such a server.
/// lazyview's bound and its headroom, kept the same so a set that grows on one product grows
/// the same way on the other (lazyview `src/meta.rs`, issue #347: a `TEXT` column kept the
/// first 64 KiB of a 1,332-interval set and said nothing).
const MEDIUMTEXT_BYTES: usize = 16 * 1024 * 1024 - 1;
const CURSOR_HEADROOM_BYTES: usize = 4 * 1024;

/// The longest cursor text `binlog_cursor` can hold whole, and so the longest one [`write`]
/// accepts. Over the bound a cursor is **refused** — an error, nothing stored — never shortened:
/// the set inside it is what a resume on another server is checked against, and a save that
/// dropped part of it would silently disable that resume (lazyview's #347; lazyview's
/// `MAX_CURSOR_BYTES` is the same number for the same reason).
pub const MAX_CURSOR_BYTES: usize = MEDIUMTEXT_BYTES - CURSOR_HEADROOM_BYTES;

/// Whether the status table has the [`crate::model`] `ensure` path adds. Every statement here is
/// chosen by it, which is the point: under [`Columns::Absent`] the column is named in **no**
/// statement, so an install that could not add it — the account [`docs/server-setup.md`]
/// documents has `SELECT, INSERT, UPDATE, DELETE, CREATE` and no `ALTER` — runs the tool exactly as
/// it ran before the resume by GTID existed, instead of failing to start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Columns {
    /// `binlog_cursor` is there: it is read, and the set is stored while the engine is exact.
    Present,
    /// `binlog_cursor` is not: file and position only, and nothing of the set is kept here.
    Absent,
}

impl From<bool> for Columns {
    fn from(present: bool) -> Self {
        if present {
            Columns::Present
        } else {
            Columns::Absent
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Saved {
    pub pos: Option<Position>,
    pub reset_state: String,
    pub server_identity: Option<String>,
    /// The instance row's cursor text, `file:pos[g=…]` ([`lazyview::source::Cursor`]): the position
    /// plus the GTID set this instance consumed through it. `None` on every rule row, on a row
    /// written before the set existed, and on an instance the engine could not prove a set for:
    /// the same reading as "no set at all", which is exactly the pre-GTID resume (file and
    /// position, and the identity rules answer alone).
    pub cursor: Option<String>,
}

/// The instance rows, with the cursor: the shape [`Columns::Present`] reads.
const SELECT_ROWS: &str = "SELECT CAST(`rule` AS CHAR), CAST(`binlog_file` AS CHAR), `binlog_pos`, CAST(`reset_state` AS CHAR), \
     CAST(`server_identity` AS CHAR), CAST(`binlog_cursor` AS CHAR) FROM `lazy_wire_fire_status` WHERE `instance` = ?";

/// The same read without the cursor column: naming a column the install does not have would fail
/// the load every start begins with, which is the opposite of the degraded start [`Columns::Absent`]
/// is for.
const SELECT_ROWS_NO_CURSOR: &str = "SELECT CAST(`rule` AS CHAR), CAST(`binlog_file` AS CHAR), `binlog_pos`, CAST(`reset_state` AS CHAR), \
     CAST(`server_identity` AS CHAR) FROM `lazy_wire_fire_status` WHERE `instance` = ?";

pub async fn load(
    conn: &mut Conn,
    instance: &str,
    columns: Columns,
) -> Result<HashMap<String, Saved>> {
    let (sql, cursor_at) = match columns {
        Columns::Present => (SELECT_ROWS, Some(5)),
        Columns::Absent => (SELECT_ROWS_NO_CURSOR, None),
    };
    let rows: Vec<Row> = conn
        .exec(sql, (instance,))
        .await
        .context("reading lazy_wire_fire_status")?;
    let mut out = HashMap::new();
    for r in rows {
        let s = |i: usize| {
            r.get_opt::<Option<String>, _>(i)
                .and_then(|v| v.ok())
                .flatten()
        };
        let file = s(1).unwrap_or_default();
        let pos = r
            .get_opt::<Option<u64>, _>(2)
            .and_then(|v| v.ok())
            .flatten()
            .unwrap_or(0);
        out.insert(
            s(0).unwrap_or_default(),
            Saved {
                pos: (!file.is_empty()).then_some(Position { file, pos }),
                reset_state: s(3).unwrap_or_default(),
                server_identity: s(4),
                cursor: cursor_at.and_then(s).filter(|t| !t.is_empty()),
            },
        );
    }
    Ok(out)
}

/// One row as written.
#[derive(Debug, Clone, PartialEq)]
pub struct Write {
    pub rule: String,
    pub pos: Position,
    pub lag_ms: Option<u64>,
    pub reset_state: String,
    pub last_error: Option<String>,
    /// Unix milliseconds.
    pub last_error_at: Option<u64>,
    pub server_identity: Option<String>,
    /// The instance row's cursor text (`file:pos[g=…]`, the consumed set inside it); `None`
    /// writes NULL, which is what every rule row holds and what an unproven set holds (see
    /// [`Saved`]).
    pub cursor: Option<String>,
}

fn clip(s: &str, n: usize) -> String {
    match s.char_indices().nth(n) {
        Some((i, _)) => format!("{}…", &s[..i]),
        None => s.to_string(),
    }
}

/// One row, inserted or updated, with the cursor: the shape [`Columns::Present`] writes.
const UPSERT_WITH_CURSOR: &str =
    "INSERT INTO `lazy_wire_fire_status` (`instance`, `rule`, `binlog_file`, `binlog_pos`, `lag_ms`, `reset_state`, \
     `last_error`, `last_error_at`, `server_identity`, `binlog_cursor`, `updated_at`) \
     VALUES (?, ?, ?, ?, ?, ?, ?, FROM_UNIXTIME(? / 1000), ?, ?, NOW(3)) \
     ON DUPLICATE KEY UPDATE `binlog_file` = ?, `binlog_pos` = ?, `lag_ms` = ?, `reset_state` = ?, `last_error` = ?, \
     `last_error_at` = FROM_UNIXTIME(? / 1000), `server_identity` = ?, `binlog_cursor` = ?, `updated_at` = NOW(3)";

/// The same row without the cursor column: under [`Columns::Absent`] this is the only statement that
/// runs, so `binlog_cursor` is named nowhere and a missing column cannot fail a flush.
const UPSERT_NO_CURSOR: &str =
    "INSERT INTO `lazy_wire_fire_status` (`instance`, `rule`, `binlog_file`, `binlog_pos`, `lag_ms`, `reset_state`, \
     `last_error`, `last_error_at`, `server_identity`, `updated_at`) \
     VALUES (?, ?, ?, ?, ?, ?, ?, FROM_UNIXTIME(? / 1000), ?, NOW(3)) \
     ON DUPLICATE KEY UPDATE `binlog_file` = ?, `binlog_pos` = ?, `lag_ms` = ?, `reset_state` = ?, `last_error` = ?, \
     `last_error_at` = FROM_UNIXTIME(? / 1000), `server_identity` = ?, `updated_at` = NOW(3)";

/// Writes `rows` in one transaction.
pub async fn write(
    conn: &mut Conn,
    instance: &str,
    rows: &[Write],
    columns: Columns,
) -> Result<()> {
    if rows.is_empty() {
        return Ok(());
    }
    let with_cursor = matches!(columns, Columns::Present);
    // The two cannot disagree about the column existing: `Engine` takes `columns` from the same
    // `Consumed` that decides whether a cursor is ever offered, and under `Absent` that offer is
    // `None` anyway. What the filter here is for is the shape of the statement — with it, no
    // `Write`, however built, can make a flush name a column this install does not have.
    // The set a resume is checked against is never shortened to fit: a cursor the column
    // cannot hold whole fails the write loudly (lazyview's `cursor_too_long`), so the operator
    // sees the position stop advancing rather than a resume silently lose its anchor.
    if with_cursor {
        if let Some(c) = rows.iter().find_map(|w| w.cursor.as_deref()) {
            if c.len() > MAX_CURSOR_BYTES {
                let intervals = c.matches([',', '-', ':']).count();
                bail!(
                    "refusing to save a cursor of {} bytes: `binlog_cursor` holds at most {MAX_CURSOR_BYTES} \
                     (a fragmented gtid_executed: ~{intervals} separators); the set is never shortened, \
                     because a resume on another server is checked against it",
                    c.len()
                );
            }
        }
    }
    let sql = if with_cursor {
        UPSERT_WITH_CURSOR
    } else {
        UPSERT_NO_CURSOR
    };
    let mut tx = conn.start_transaction(Default::default()).await?;
    for w in rows {
        let mut vals: Vec<mysql_async::Value> = vec![
            w.pos.file.clone().into(),
            w.pos.pos.into(),
            w.lag_ms.into(),
            clip(&w.reset_state, 250).into(),
            w.last_error.as_deref().map(|e| clip(e, 4000)).into(),
            w.last_error_at.into(),
            w.server_identity.clone().into(),
        ];
        if with_cursor {
            vals.push(w.cursor.clone().into());
        }
        let mut params: Vec<mysql_async::Value> = vec![instance.into(), w.rule.clone().into()];
        params.extend(vals.iter().cloned());
        params.extend(vals);
        tx.exec_drop(sql, params)
            .await
            .with_context(|| format!("writing the status of `{}`", w.rule))?;
    }
    tx.commit().await?;
    Ok(())
}

pub async fn delete(conn: &mut Conn, instance: &str, rule: &str) -> Result<()> {
    conn.exec_drop(
        "DELETE FROM `lazy_wire_fire_status` WHERE `instance` = ? AND `rule` = ?",
        (instance, rule),
    )
    .await?;
    Ok(())
}
