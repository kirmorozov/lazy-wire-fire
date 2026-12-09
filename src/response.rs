//! A target's answer as one SQL row, and the SQL that reads it: a target's `expect` (a
//! condition) and a stray listing's `keys` / `next` (expressions). The source database
//! evaluates them, so they are plain MySQL / MariaDB SQL over the derived table `r`:
//!
//! | column | http | redis | mysql / pgsql |
//! |---|---|---|---|
//! | `status` | status code | NULL | NULL |
//! | `headers` | JSON object, names in lower case | NULL | NULL |
//! | `body` | the body when it is JSON, else NULL | the reply as JSON | listings: the rows as a JSON array |
//! | `text` | the body as text | a string or integer reply as text | NULL |
//! | `affected_rows` | NULL | NULL | rows the statement changed |
//!
//! Only the columns an expression names are sent. A condition that reads nothing but `r` (no
//! subquery, variable or function outside a deterministic set) is cached per distinct small
//! response, so repeated answers cost no query.

use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use indexmap::IndexMap;
use mysql_async::consts::ColumnType;
use mysql_async::prelude::*;
use mysql_async::{Column, Conn, Params, Pool, Value as My};
use serde_json::{Map, Value};

use crate::sql;
use crate::targets::redis::Reply;

/// The columns of `r` an expression names.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Uses {
    pub status: bool,
    pub headers: bool,
    pub body: bool,
    pub text: bool,
    pub affected_rows: bool,
}

impl Uses {
    fn of(e: &sql::Expression) -> Uses {
        let has = |c: &str| e.words.iter().any(|w| w.eq_ignore_ascii_case(c));
        Uses {
            status: has("status"),
            headers: has("headers"),
            body: has("body"),
            text: has("text"),
            affected_rows: has("affected_rows"),
        }
    }

    fn or(self, o: Uses) -> Uses {
        Uses {
            status: self.status || o.status,
            headers: self.headers || o.headers,
            body: self.body || o.body,
            text: self.text || o.text,
            affected_rows: self.affected_rows || o.affected_rows,
        }
    }
}

/// One response as the values of `r`; columns an expression does not name stay `None`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct Row {
    pub status: Option<i64>,
    pub headers: Option<String>,
    pub body: Option<String>,
    pub text: Option<String>,
    pub affected_rows: Option<u64>,
}

impl Row {
    pub fn http(uses: Uses, status: u16, headers: &[(String, String)], body: &[u8]) -> Row {
        Row {
            status: uses.status.then_some(i64::from(status)),
            headers: uses.headers.then(|| {
                let mut m = Map::new();
                for (n, v) in headers {
                    let n = n.to_ascii_lowercase();
                    match m.get_mut(&n) {
                        Some(Value::String(s)) => {
                            s.push_str(", ");
                            s.push_str(v);
                        }
                        _ => {
                            m.insert(n, Value::String(v.clone()));
                        }
                    }
                }
                Value::Object(m).to_string()
            }),
            body: (uses.body && serde_json::from_slice::<Value>(body).is_ok())
                .then(|| String::from_utf8_lossy(body).into_owned()),
            text: uses
                .text
                .then(|| String::from_utf8_lossy(body).into_owned()),
            affected_rows: None,
        }
    }

    pub fn reply(uses: Uses, reply: &Reply) -> Row {
        Row {
            body: uses.body.then(|| reply.to_json().to_string()),
            text: if uses.text {
                match reply {
                    Reply::Simple(s) => Some(s.clone()),
                    Reply::Int(i) => Some(i.to_string()),
                    Reply::Bulk(Some(b)) => Some(String::from_utf8_lossy(b).into_owned()),
                    _ => None,
                }
            } else {
                None
            },
            ..Row::default()
        }
    }

    pub fn affected(uses: Uses, n: u64) -> Row {
        Row {
            affected_rows: uses.affected_rows.then_some(n),
            ..Row::default()
        }
    }

    /// The result of one kafka produce as `body`: `{"topic": …, "partition": …, "offset": …}`
    /// (the record's offset: the partition's base offset plus its place in the batch).
    pub fn kafka(uses: Uses, topic: &str, partition: i32, offset: i64) -> Row {
        Row {
            body: uses.body.then(|| {
                serde_json::json!({"topic": topic, "partition": partition, "offset": offset})
                    .to_string()
            }),
            ..Row::default()
        }
    }

    /// The result of one servicebus send as `body`: `{"entity": …, "message_id": …}` (the
    /// entity the message went to and the document key it carried; `vars.dedup` is what
    /// puts a real MessageId on the wire).
    pub fn servicebus(uses: Uses, entity: &str, key: Option<&str>) -> Row {
        Row {
            body: uses
                .body
                .then(|| serde_json::json!({"entity": entity, "message_id": key}).to_string()),
            ..Row::default()
        }
    }

    /// A publish the broker confirmed on a stream: the answer `expect` sees for a record of
    /// the `rabbitmq-stream` kind (see `rabbitmq_stream.rs`).
    pub fn rabbitmq_stream(uses: Uses, stream: &str, publishing_id: u64) -> Row {
        Row {
            status: uses.status.then_some(200),
            body: uses.body.then(|| {
                serde_json::json!({"stream": stream, "publishing_id": publishing_id}).to_string()
            }),
            ..Row::default()
        }
    }

    /// The acknowledgement of one `grpc` item as the row `r`: `status` and `text` as the kind
    /// reads the server's verdict (200 and `ok` for what it took, 400 and `refused` for what it
    /// would not take at all), and `body` the acknowledgement itself — `seq`, `hash`, `status`,
    /// `reason` — so a rule's `expect` can hold the server to what it said rather than only to
    /// the fact that it said something.
    pub fn grpc(uses: Uses, status: u16, text: &str, body: &Value) -> Row {
        Row {
            status: uses.status.then_some(i64::from(status)),
            text: uses.text.then(|| text.to_string()),
            body: uses.body.then(|| body.to_string()),
            ..Row::default()
        }
    }

    /// A JSON answer as `body` (the rows of a SQL listing).
    pub fn json(uses: Uses, v: &Value) -> Row {
        Row {
            body: uses.body.then(|| v.to_string()),
            ..Row::default()
        }
    }

    /// What a registration check runs the SQL with: an empty answer of every column.
    fn sample(uses: Uses) -> Row {
        Row {
            status: uses.status.then_some(200),
            headers: uses.headers.then(|| "{}".into()),
            body: uses.body.then(|| "{}".into()),
            text: uses.text.then(String::new),
            affected_rows: uses.affected_rows.then_some(0),
        }
    }

    fn size(&self) -> usize {
        [&self.headers, &self.body, &self.text]
            .iter()
            .map(|s| s.as_ref().map_or(0, String::len))
            .sum()
    }

    fn params(&self, uses: Uses) -> Params {
        let text = |s: &Option<String>| s.clone().map_or(My::NULL, |s| My::Bytes(s.into_bytes()));
        let mut p = Vec::new();
        if uses.status {
            p.push(self.status.map_or(My::NULL, My::Int));
        }
        if uses.headers {
            p.push(text(&self.headers));
        }
        if uses.body {
            p.push(text(&self.body));
        }
        if uses.text {
            p.push(text(&self.text));
        }
        if uses.affected_rows {
            p.push(self.affected_rows.map_or(My::NULL, My::UInt));
        }
        if p.is_empty() {
            Params::Empty
        } else {
            Params::Positional(p)
        }
    }
}

/// The explicit length matters: MySQL types a parameter in a derived table's select list as
/// at most 65535 bytes otherwise and truncates longer answers (a page of search hits).
const TEXT: &str = "CAST(? AS CHAR(16777215) CHARACTER SET utf8mb4)";

/// `(SELECT … ) AS r` with a `?` for each column `uses` names and NULL for the others.
fn derived(uses: Uses) -> String {
    let col = |used: bool, expr: &str, name: &str| {
        if used {
            format!("{expr} AS {name}")
        } else {
            format!("NULL AS {name}")
        }
    };
    format!(
        "(SELECT {}, {}, {}, {}, {}) AS r",
        col(uses.status, "CAST(? AS SIGNED)", "status"),
        col(uses.headers, TEXT, "headers"),
        col(uses.body, TEXT, "body"),
        col(uses.text, TEXT, "text"),
        col(uses.affected_rows, "CAST(? AS UNSIGNED)", "affected_rows"),
    )
}

/// Lexes one expression over `r`.
pub fn check(src: &str) -> Result<sql::Expression> {
    sql::expression(src).map_err(|e| {
        anyhow!("{e} (a SQL expression over the response row `r`: status, headers, body, text, affected_rows)")
    })
}

/// Functions whose result depends on their arguments alone (and words followed by `(` that
/// are operators). A condition calling anything else is not cached.
const DETERMINISTIC: &[&str] = &[
    "AND",
    "OR",
    "NOT",
    "XOR",
    "IN",
    "OF",
    "IS",
    "LIKE",
    "REGEXP",
    "RLIKE",
    "IF",
    "IFNULL",
    "COALESCE",
    "NULLIF",
    "ISNULL",
    "CAST",
    "CONVERT",
    "BINARY",
    "LOWER",
    "UPPER",
    "LCASE",
    "UCASE",
    "LENGTH",
    "CHAR_LENGTH",
    "CHARACTER_LENGTH",
    "OCTET_LENGTH",
    "SUBSTRING",
    "SUBSTR",
    "SUBSTRING_INDEX",
    "LEFT",
    "RIGHT",
    "LOCATE",
    "INSTR",
    "POSITION",
    "CONCAT",
    "CONCAT_WS",
    "TRIM",
    "LTRIM",
    "RTRIM",
    "REPLACE",
    "REVERSE",
    "LPAD",
    "RPAD",
    "ABS",
    "FLOOR",
    "CEIL",
    "CEILING",
    "ROUND",
    "TRUNCATE",
    "MOD",
    "SIGN",
    "GREATEST",
    "LEAST",
    "FIELD",
    "FIND_IN_SET",
    "ELT",
    "HEX",
    "REGEXP_LIKE",
    "REGEXP_SUBSTR",
    "REGEXP_INSTR",
    "REGEXP_REPLACE",
];

fn deterministic(e: &sql::Expression) -> bool {
    !e.variables
        && !e.words.iter().any(|w| w.eq_ignore_ascii_case("select"))
        && e.calls.iter().all(|c| {
            let u = c.to_ascii_uppercase();
            u.starts_with("JSON_") || DETERMINISTIC.contains(&u.as_str())
        })
}

const CACHE_ENTRIES: usize = 256;
const CACHE_MAX_BYTES: usize = 1024;

/// A condition over `r`: met when the database returns a row for `WHERE (<condition>)`.
pub struct Condition {
    pub src: String,
    pub uses: Uses,
    sql: String,
    cache: Option<Mutex<IndexMap<Row, bool>>>,
    /// How long the checkout of the connection this condition is asked on waits
    /// ([`Condition::met`]). Set to the product's bound by [`Condition::new`]; only a test changes
    /// it ([`Condition::with_statement_timeout`]), the way [`Env::with_statement_timeout`] does for
    /// the flush path's own checkouts.
    ///
    /// [`Env::with_statement_timeout`]: crate::action::Env::with_statement_timeout
    statement_timeout: Duration,
}

impl Condition {
    pub fn new(src: &str) -> Result<Condition> {
        let e = check(src)?;
        let uses = Uses::of(&e);
        Ok(Condition {
            src: src.to_string(),
            uses,
            sql: format!("SELECT 1 FROM {} WHERE ({src}\n)", derived(uses)),
            cache: deterministic(&e).then(|| Mutex::new(IndexMap::new())),
            statement_timeout: crate::engine::CONTROL_STATEMENT_TIMEOUT,
        })
    }

    /// The bound this condition's checkout waits under. Only a test changes it: a stall watched
    /// in milliseconds is the same code path as one watched in seconds, and no test needs to wait
    /// ten seconds to know which one it took.
    #[cfg(test)]
    pub(crate) fn with_statement_timeout(mut self, timeout: Duration) -> Condition {
        self.statement_timeout = timeout;
        self
    }

    /// The answer cache, poisoned or not, when this condition is deterministic and `row` is small
    /// enough to key by. An entry is stored by one `insert`, so every entry the map holds is a
    /// complete (row → what the database answered) pair; what a task that died holding this lock can
    /// leave behind is an entry missing (the next `met` asks the database again) or, if the tear
    /// landed between the eviction and the insert, one entry over the cap (the next insert evicts).
    /// A poisoned cache therefore still answers from cache and still fills — never a second panic on
    /// the job task, and never an answer the database did not give.
    fn cache(&self, cacheable: bool) -> Option<MutexGuard<'_, IndexMap<Row, bool>>> {
        if !cacheable {
            return None;
        }
        Some(
            self.cache
                .as_ref()?
                .lock()
                .unwrap_or_else(|e| e.into_inner()),
        )
    }

    /// `Err`: the database could not evaluate it.
    pub async fn met(&self, pool: &Pool, row: &Row) -> Result<bool> {
        let cacheable = self.cache.is_some() && row.size() <= CACHE_MAX_BYTES;
        if let Some(cache) = self.cache(cacheable) {
            if let Some(m) = cache.get(row) {
                return Ok(*m);
            }
        }
        // The checkout is bounded like the flush path's own (`keys_sql`, the doc selects), because
        // this rides the same account as they do and hangs the same way: `met` is asked after a
        // send, on the flush's own task, so an unbounded wait here parks that flush with the keys
        // in its hands and the endpoint unable to answer. A timeout is the transient failure the
        // caller already has for `expect` not being evaluable (`Err`, not `Ok(Err(..))`).
        let mut conn =
            crate::action::query_conn(pool, "the `expect` check", self.statement_timeout).await?;
        let got: Option<mysql_async::Row> = conn
            .exec_first(self.sql.as_str(), row.params(self.uses))
            .await?;
        crate::action::note_query_answered();
        let met = got.is_some();
        self.remember(cacheable, row, met);
        Ok(met)
    }

    /// Puts the database's own answer for `row` in the cache, when this row may be cached at all.
    /// Poisoned or not — see [`Condition::cache`]: the entry goes in by one `insert`, so a torn
    /// moment costs an entry at most, and the next `met` asks the database about that row again.
    fn remember(&self, cacheable: bool, row: &Row, met: bool) {
        if let Some(mut cache) = self.cache(cacheable) {
            if cache.len() >= CACHE_ENTRIES {
                cache.shift_remove_index(0);
            }
            cache.insert(row.clone(), met);
        }
    }

    /// Runs it once with an empty answer: syntax, unknown columns and (on MySQL) bad JSON paths
    /// show up at registration.
    pub async fn validate(&self, conn: &mut Conn) -> Result<()> {
        let _: Option<mysql_async::Row> = conn
            .exec_first(self.sql.as_str(), Row::sample(self.uses).params(self.uses))
            .await?;
        Ok(())
    }
}

/// Expressions over `r`, evaluated together: one value each.
pub struct Values {
    pub uses: Uses,
    sql: String,
}

impl Values {
    pub fn new(exprs: &[&str]) -> Result<Values> {
        let mut uses = Uses::default();
        let mut cols = Vec::new();
        for (i, src) in exprs.iter().enumerate() {
            uses = uses.or(Uses::of(&check(src)?));
            cols.push(format!("({src}\n) AS v{i}"));
        }
        Ok(Values {
            uses,
            sql: format!("SELECT {} FROM {}", cols.join(", "), derived(uses)),
        })
    }

    /// The values as JSON: JSON text (`JSON_EXTRACT` results) is parsed, other text is a string.
    pub async fn eval(&self, pool: &Pool, row: &Row) -> Result<Vec<Value>> {
        let mut conn = pool.get_conn().await?;
        let got: mysql_async::Row = conn
            .exec_first(self.sql.as_str(), row.params(self.uses))
            .await?
            .ok_or_else(|| anyhow!("no row"))?;
        let cols = got.columns();
        // `mysql_common::Row::unwrap` panics only on a column that was `take()`n; nothing in
        // lazywf takes values out of a row, so every value is present.
        Ok(got
            .unwrap()
            .into_iter()
            .enumerate()
            .map(|(i, v)| value(v, cols.get(i)))
            .collect())
    }

    pub async fn validate(&self, conn: &mut Conn) -> Result<()> {
        let _: Option<mysql_async::Row> = conn
            .exec_first(self.sql.as_str(), Row::sample(self.uses).params(self.uses))
            .await?;
        Ok(())
    }
}

fn value(v: My, col: Option<&Column>) -> Value {
    let numeric = col.is_some_and(|c| {
        matches!(
            c.column_type(),
            ColumnType::MYSQL_TYPE_NEWDECIMAL
                | ColumnType::MYSQL_TYPE_DECIMAL
                | ColumnType::MYSQL_TYPE_TINY
                | ColumnType::MYSQL_TYPE_SHORT
                | ColumnType::MYSQL_TYPE_LONG
                | ColumnType::MYSQL_TYPE_LONGLONG
                | ColumnType::MYSQL_TYPE_INT24
                | ColumnType::MYSQL_TYPE_FLOAT
                | ColumnType::MYSQL_TYPE_DOUBLE
        )
    });
    match v {
        My::Bytes(b) if !numeric => serde_json::from_slice(&b)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&b).into_owned())),
        other => crate::docs::to_json(other, col),
    }
}

/// A target's `expect`. Empty: http needs a 2xx status, redis any reply but an error, SQL
/// targets a statement that ran. A condition that does not name `status` keeps the 2xx rule.
pub struct Expect {
    cond: Option<Condition>,
}

impl Expect {
    pub fn new(src: Option<&str>) -> Result<Expect> {
        Ok(Expect {
            cond: src
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(Condition::new)
                .transpose()?,
        })
    }

    pub fn uses(&self) -> Uses {
        self.cond.as_ref().map(|c| c.uses).unwrap_or_default()
    }

    /// [`Condition::with_statement_timeout`] for the owner of an `Expect`: the same test seam, on
    /// the type a target holds.
    #[cfg(test)]
    pub(crate) fn with_statement_timeout(self, timeout: Duration) -> Expect {
        Expect {
            cond: self.cond.map(|c| c.with_statement_timeout(timeout)),
        }
    }

    pub async fn validate(&self, conn: &mut Conn) -> Result<()> {
        match &self.cond {
            Some(c) => c.validate(conn).await,
            None => Ok(()),
        }
    }

    /// `Ok(Err(why))`: not met; `Err`: could not be evaluated (a transient failure).
    pub async fn http(
        &self,
        pool: &Pool,
        status: u16,
        headers: &[(String, String)],
        body: &[u8],
    ) -> Result<std::result::Result<(), String>> {
        let ok_2xx = (200..300).contains(&status);
        let Some(c) = &self.cond else {
            return Ok(if ok_2xx {
                Ok(())
            } else {
                Err(format!("status {status}"))
            });
        };
        if !c.uses.status && !ok_2xx {
            return Ok(Err(format!("status {status}")));
        }
        let row = Row::http(c.uses, status, headers, body);
        Ok(self
            .verdict(pool, &row)
            .await?
            .map_err(|e| format!("status {status}, {e}")))
    }

    /// Redis replies and SQL results: `row` builds the answer for the columns named.
    pub async fn row(
        &self,
        pool: &Pool,
        row: impl FnOnce(Uses) -> Row,
    ) -> Result<std::result::Result<(), String>> {
        match &self.cond {
            None => Ok(Ok(())),
            Some(c) => self.verdict(pool, &row(c.uses)).await,
        }
    }

    async fn verdict(&self, pool: &Pool, row: &Row) -> Result<std::result::Result<(), String>> {
        let c = self.cond.as_ref().expect("a condition");
        let met = c
            .met(pool, row)
            .await
            .with_context(|| format!("evaluating `expect` ({})", short(&c.src)))?;
        Ok(if met {
            Ok(())
        } else {
            Err(format!("`expect` not met ({})", short(&c.src)))
        })
    }
}

fn short(s: &str) -> String {
    let s = s.split_whitespace().collect::<Vec<_>>().join(" ");
    match s.char_indices().nth(120) {
        Some((i, _)) => format!("{}…", &s[..i]),
        None => s,
    }
}

#[cfg(test)]
#[path = "tests/response.rs"]
mod tests;
