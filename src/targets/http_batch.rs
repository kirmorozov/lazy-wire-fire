//! Optional per-item results for the four plain HTTP kinds.
//!
//! A batch answer is positional: item `i` answers request item `i`. The two target
//! variables select the response array and each item's numeric status with JSON
//! Pointers. The complete answer is validated before any item is judged, so a
//! malformed or mismatched answer cannot confirm a prefix of a batch.

use anyhow::{anyhow, bail, Result};
use mysql_async::Pool;
use serde_json::{Map, Value};

use crate::model::{Kind, TargetDef};
use crate::response::Expect;
use crate::target::{json_type_name, Item};

pub const ITEMS_VAR: &str = "batch_items";
pub const ITEM_STATUS_VAR: &str = "batch_item_status";
const ACCEPTED_KINDS: &str = "http, http.basic, http.bearer and http.header";

/// The parsed opt-in, kept for the lifetime of a target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Config {
    pub items: String,
    pub item_status: String,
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
    let status = vars
        .get(ITEM_STATUS_VAR)
        .map(|value| string(value, ITEM_STATUS_VAR))
        .transpose()?;
    match (items, status) {
        (None, None) => Ok(None),
        (Some(_), None) => bail!("`vars.{ITEM_STATUS_VAR}` is required with `vars.{ITEMS_VAR}`"),
        (None, Some(_)) => bail!("`vars.{ITEMS_VAR}` is required with `vars.{ITEM_STATUS_VAR}`"),
        (Some(items), Some(status)) => {
            pointer(items, ITEMS_VAR)?;
            pointer(status, ITEM_STATUS_VAR)?;
            Ok(Some(Config {
                items: items.to_string(),
                item_status: status.to_string(),
            }))
        }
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

fn item_status(value: &Value) -> std::result::Result<u16, &'static str> {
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
/// `expect` evaluation. A 2xx item is judged with its own JSON as `body` and its
/// own status as `status`; other statuses are classified before `expect`.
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
        let raw_status = item.pointer(&config.item_status).ok_or_else(|| {
            anyhow!(
                "{url}: batch item {i} has no status at `vars.{ITEM_STATUS_VAR}` pointer `{}`",
                config.item_status
            )
        })?;
        let status = item_status(raw_status).map_err(|why| {
            anyhow!(
                "{url}: batch item {i} status at `vars.{ITEM_STATUS_VAR}` pointer `{}` {why}",
                config.item_status
            )
        })?;
        validated.push((item, status));
    }

    let mut out = Vec::with_capacity(n);
    for (i, (item, status)) in validated.into_iter().enumerate() {
        if !(200..300).contains(&status) {
            let why = format!("item {i}: status {status}");
            out.push(if status >= 500 || matches!(status, 408 | 429) {
                Item::Transient(why)
            } else {
                Item::Rejected(why)
            });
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
