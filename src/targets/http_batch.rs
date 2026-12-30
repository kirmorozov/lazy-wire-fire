//! Optional per-item results for the four plain HTTP kinds.
//!
//! A batch answer is positional: item `i` answers request item `i`. The two target
//! variables select the response array and each item's numeric status with JSON
//! Pointers; the status variable also accepts an ordered list for answers whose
//! action names differ. The complete answer is validated before any item is judged,
//! so a malformed or mismatched answer cannot confirm a prefix of a batch.

use anyhow::{anyhow, bail, Result};
use mysql_async::Pool;
use serde_json::{Map, Value};

use crate::model::{Kind, TargetDef};
use crate::response::Expect;
use crate::target::{json_type_name, Item};

pub const ITEMS_VAR: &str = "batch_items";
pub const ITEM_STATUS_VAR: &str = "batch_item_status";
const ACCEPTED_KINDS: &str = "http, http.basic, http.bearer and http.header";

/// The status pointers of one item, in the order in which they are tried.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StatusPointers {
    One(String),
    Many(Vec<String>),
}

impl StatusPointers {
    fn as_slice(&self) -> &[String] {
        match self {
            Self::One(pointer) => std::slice::from_ref(pointer),
            Self::Many(pointers) => pointers,
        }
    }
}

impl From<&str> for StatusPointers {
    fn from(pointer: &str) -> Self {
        Self::One(pointer.to_string())
    }
}

impl From<String> for StatusPointers {
    fn from(pointer: String) -> Self {
        Self::One(pointer)
    }
}

impl From<Vec<String>> for StatusPointers {
    fn from(pointers: Vec<String>) -> Self {
        Self::Many(pointers)
    }
}

/// The parsed opt-in, kept for the lifetime of a target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Config {
    pub items: String,
    pub item_status: StatusPointers,
}

fn plain_http(kind: Kind) -> bool {
    matches!(
        kind,
        Kind::Http | Kind::HttpBasic | Kind::HttpBearer | Kind::HttpHeader
    )
}

/// Load validation for the paired target variables. On every other kind either
/// variable is refused, rather than silently ignored.
pub fn check(kind: Kind, vars: &Map<String, Value>) -> Result<()> {
    if !plain_http(kind) {
        for name in [ITEMS_VAR, ITEM_STATUS_VAR] {
            if vars.contains_key(name) {
                bail!(
                    "`vars.{name}` is not used by kind {} (per-item batch responses are an option of {ACCEPTED_KINDS})",
                    kind.name()
                );
            }
        }
        return Ok(());
    }
    parse(vars).map(|_| ())
}

/// The checked configuration of a target, if it opted in.
pub(crate) fn from_def(def: &TargetDef) -> Result<Option<Config>> {
    check(def.kind, &def.vars)?;
    if !plain_http(def.kind) {
        return Ok(None);
    }
    parse(&def.vars)
}

fn parse(vars: &Map<String, Value>) -> Result<Option<Config>> {
    // Validate present values before asking whether the pair is complete: a
    // wrong type must not be hidden by a missing-partner error.
    let items = vars
        .get(ITEMS_VAR)
        .map(|value| string(value, ITEMS_VAR))
        .transpose()?;
    let status = vars.get(ITEM_STATUS_VAR).map(status_pointers).transpose()?;
    match (items, status) {
        (None, None) => Ok(None),
        (Some(_), None) => bail!("`vars.{ITEM_STATUS_VAR}` is required with `vars.{ITEMS_VAR}`"),
        (None, Some(_)) => bail!("`vars.{ITEMS_VAR}` is required with `vars.{ITEM_STATUS_VAR}`"),
        (Some(items), Some(status)) => {
            pointer(items, ITEMS_VAR)?;
            Ok(Some(Config {
                items: items.to_string(),
                item_status: status,
            }))
        }
    }
}

/// Parse either the original single pointer or an ordered list of pointers.
fn status_pointers(value: &Value) -> Result<StatusPointers> {
    match value {
        Value::String(pointer_value) => {
            pointer(pointer_value, ITEM_STATUS_VAR)?;
            Ok(StatusPointers::One(pointer_value.clone()))
        }
        Value::Array(values) => {
            if values.is_empty() {
                bail!(
                    "`vars.{ITEM_STATUS_VAR}` must be a string or a non-empty array of pointer strings"
                );
            }
            let mut pointers = Vec::with_capacity(values.len());
            for (i, value) in values.iter().enumerate() {
                let Some(pointer_value) = value.as_str() else {
                    bail!(
                        "`vars.{ITEM_STATUS_VAR}` entry {i} must be a string, found a {}",
                        json_type_name(value)
                    );
                };
                pointer(pointer_value, ITEM_STATUS_VAR)?;
                pointers.push(pointer_value.to_string());
            }
            Ok(StatusPointers::Many(pointers))
        }
        other => bail!(
            "`vars.{ITEM_STATUS_VAR}` must be a string or a non-empty array of pointer strings, found a {}",
            json_type_name(other)
        ),
    }
}

fn string<'a>(value: &'a Value, name: &str) -> Result<&'a str> {
    value.as_str().ok_or_else(|| {
        anyhow!(
            "`vars.{name}` must be a string, found a {}",
            json_type_name(value)
        )
    })
}

/// Validate the JSON Pointer syntax without looking at a response. The empty
/// pointer is the pointer to the whole value, as in RFC 6901.
fn pointer(value: &str, name: &str) -> Result<()> {
    if value.is_empty() {
        return Ok(());
    }
    let Some(rest) = value.strip_prefix('/') else {
        bail!("`vars.{name}` must be a JSON Pointer (for example `/items`)");
    };
    let mut rest = rest.chars();
    while let Some(c) = rest.next() {
        if c == '~' && !matches!(rest.next(), Some('0') | Some('1')) {
            bail!("`vars.{name}` is not a valid JSON Pointer: `~` must be followed by `0` or `1`");
        }
    }
    Ok(())
}

fn status_code(value: &Value) -> std::result::Result<u16, &'static str> {
    if !value.is_number() {
        return Err("is not numeric");
    }
    let Some(number) = value.as_u64() else {
        return Err("is not a non-negative integer");
    };
    let status = u16::try_from(number).map_err(|_| "is out of range (100..=599)")?;
    if !(100..=599).contains(&status) {
        return Err("is out of range (100..=599)");
    }
    Ok(status)
}

/// Convert one complete outer HTTP answer into positional item outcomes.
///
/// All JSON, pointer, array, object, and status checks happen before the first
/// `expect` evaluation. Transient statuses are classified before `expect`; every
/// other item is judged with its own JSON as `body` and its own status as `status`.
pub(crate) async fn items(
    body: &[u8],
    n: usize,
    config: &Config,
    expect: &Expect,
    pool: &Pool,
    headers: &[(String, String)],
    url: &str,
) -> Result<Vec<Item>> {
    let answer: Value = serde_json::from_slice(body)
        .map_err(|e| anyhow!("{url}: the batch response is not valid JSON: {e}"))?;
    let selected = answer.pointer(&config.items).ok_or_else(|| {
        anyhow!(
            "{url}: `vars.{ITEMS_VAR}` pointer `{}` did not select a value",
            config.items
        )
    })?;
    let array = selected.as_array().ok_or_else(|| {
        anyhow!(
            "{url}: `vars.{ITEMS_VAR}` pointer `{}` did not select an array",
            config.items
        )
    })?;
    if array.len() != n {
        bail!(
            "{url}: `vars.{ITEMS_VAR}` selected {} items for {n} keys",
            array.len()
        );
    }

    // Keep the validated values and statuses together. No expect evaluation has
    // happened yet, so every structural failure still fails the whole request.
    let mut validated = Vec::with_capacity(n);
    for (i, item) in array.iter().enumerate() {
        if !item.is_object() {
            bail!("{url}: batch item {i} is not an object");
        }
        let mut selected = None;
        for pointer in config.item_status.as_slice() {
            if let Some(raw_status) = item.pointer(pointer) {
                selected = Some((pointer, raw_status));
                break;
            }
        }
        let (pointer, raw_status) = selected.ok_or_else(|| {
            let pointers = config
                .item_status
                .as_slice()
                .iter()
                .map(|pointer| format!("`{pointer}`"))
                .collect::<Vec<_>>()
                .join(", ");
            anyhow!(
                "{url}: batch item {i} has no status at `vars.{ITEM_STATUS_VAR}` pointer(s) [{pointers}]"
            )
        })?;
        let status = status_code(raw_status).map_err(|why| {
            anyhow!(
                "{url}: batch item {i} status at `vars.{ITEM_STATUS_VAR}` pointer `{pointer}` {why}"
            )
        })?;
        validated.push((item, status));
    }

    let mut out = Vec::with_capacity(n);
    for (i, (item, status)) in validated.into_iter().enumerate() {
        // Throttling and server failures are retried without spending a strike,
        // whatever the rule's expectation says. Every other status is judged by
        // `expect`, including a non-2xx response such as an idempotent delete.
        if status >= 500 || matches!(status, 408 | 429) {
            out.push(Item::Transient(format!("item {i}: status {status}")));
            continue;
        }
        let item_body = serde_json::to_vec(item)
            .map_err(|e| anyhow!("{url}: batch item {i} could not be encoded as JSON: {e}"))?;
        match expect.http(pool, status, headers, &item_body).await {
            Ok(Ok(())) => out.push(Item::Ok),
            Ok(Err(why)) => out.push(Item::Rejected(format!("item {i}: {why}"))),
            Err(e) => {
                // Do not guess about the rest of a positionally mapped answer
                // after an evaluation failure. The current item and every item
                // left unjudged are retryable, without a strike.
                out.push(Item::Transient(format!("item {i} of {url}: {e:#}")));
                for j in i + 1..n {
                    out.push(Item::Transient(format!(
                        "item {j}: not judged after item {i} could not be evaluated"
                    )));
                }
                break;
            }
        }
    }
    Ok(out)
}
