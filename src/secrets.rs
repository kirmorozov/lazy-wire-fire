//! Credential values in a target's `vars` and `endpoints`: a literal, or a reference that is a
//! URL — `env://NAME` or `file:///absolute/path` — naming where the real value lives.
//!
//! Whoever can write the target table chooses both a target's endpoint and its credentials, so
//! references are confined: `env://` cannot name lazywf's own settings (`LAZYWF_*`, which hold
//! its database password), and `file://` must resolve inside a directory of `LAZYWF_SECRET_DIRS`
//! (`:`-separated, default `/run/secrets:/var/run/secrets`).
//!
//! Both forms are URLs. `env://` carries the variable's name in its authority; `file://` is
//! RFC 8089's, whose authority is empty — hence the three slashes of `file:///path`, with
//! `file://localhost/path` meaning the same thing and no other authority accepted. Nothing is
//! percent-decoded: a `%`, a `?` or a `#` after the authority is a byte of the file's name,
//! exactly as it was in the old form, so no escape language enters the table.
//!
//! The old `env:NAME` and `file:/path` forms are REMOVED, with no compatibility: an owner's
//! ruling of 2026-11-30 moved the secrets and the endpoints of the setup onto one expandable URL
//! structure, pre-GA ("break things, ok"). A value in either is a load error naming the field and
//! the spelling to write instead ([`removed_form`], refused by [`crate::model::TargetDef::from_row`]).
//! A value that names no scheme of the registry stays the literal it has always been — and a
//! credential field still refuses a literal (owner's ruling of 2026-11-29).

use std::path::PathBuf;

use anyhow::{anyhow, bail, Context, Result};

pub const DEFAULT_SECRET_DIRS: &str = "/run/secrets:/var/run/secrets";

/// Where the value of a credential, or of a secret http endpoint, lives.
///
/// It is parsed once, where the target loads, and kept by the object that uses it
/// ([`crate::target::Transport::HttpSecret`], [`crate::sign::Spec`], [`crate::oauth::Provider`],
/// [`crate::aws::Refs`]): sending reads the value and nothing else, so the cost of the parse
/// never sits on the hot path. A `file://` is read and an `env://` is looked up again on every
/// use, so a rotation applies without a reload.
///
/// A new backend — AWS Secrets Manager, encrypted-in-the-table — is one variant here, one arm in
/// [`registry_scheme`], one in [`parse`] and one in [`Reference::read`]: the load checks, the
/// kinds and the confinement never learn its name.
#[derive(Clone, PartialEq, Eq)]
pub enum Reference {
    /// `env://NAME`: a process environment variable, never one of lazywf's own (`LAZYWF_*`).
    Env { name: String },
    /// `file:///absolute/path`: a file that resolves inside one of `LAZYWF_SECRET_DIRS`.
    /// `file://localhost/absolute/path` names the same file (RFC 8089).
    File { path: String },
}

impl std::fmt::Display for Reference {
    /// The URL that names it, as it is written in the table.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Reference::Env { name } => write!(f, "env://{name}"),
            Reference::File { path } => write!(f, "file://{path}"),
        }
    }
}

impl std::fmt::Debug for Reference {
    /// A `Debug` prints the URL, the way the value is written in the table: a reference is not
    /// the secret (it is a variable's name or a path), and a log line reading `env://HUB_TOKEN`
    /// says more than one reading `Env { name: "HUB_TOKEN" }`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}

impl std::str::FromStr for Reference {
    type Err = anyhow::Error;

    /// The reference a text names, refused when it names none: [`parse`] plus the rule that the
    /// caller's field takes a reference and not a literal. A caller that only asks what a value
    /// is uses [`parse`], which answers `None` for a literal.
    fn from_str(s: &str) -> Result<Reference> {
        parse(s)?.ok_or_else(|| not_reference("the value", s))
    }
}

/// The schemes of the registry. A backend's name is written in [`registry_scheme`] and nowhere
/// else: anything else that looks like `scheme://rest` is a literal, as `http://host`,
/// `redis://h:6379` and a bare word have always been.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Scheme {
    Env,
    File,
}

/// The scheme registry: the one list of the schemes that name a reference.
fn registry_scheme(scheme: &str) -> Option<Scheme> {
    match scheme {
        "env" => Some(Scheme::Env),
        "file" => Some(Scheme::File),
        _ => None,
    }
}

/// The one parser: what the text in the table designates, or `None` when it is a literal.
/// Everything that decides "reference or literal" — the load checks, the kinds' checks, the
/// reads — comes through here, so there is exactly one grammar.
///
/// A value of a known scheme that does not hold what that scheme takes is an error naming what to
/// write: an empty or path-shaped variable name, an authority other than `localhost`, a path that
/// is not absolute. A value of an unknown scheme is a literal whatever it looks like (`envx://x`
/// is refused by the field's own check, which takes no literal, with [`not_reference`]).
pub fn parse(v: &str) -> Result<Option<Reference>> {
    if let Some(new) = removed_form(v) {
        bail!("`{v}` is the old form; write `{new}`");
    }
    match v
        .split_once("://")
        .and_then(|(s, rest)| registry_scheme(s).map(|scheme| (scheme, rest)))
    {
        Some((Scheme::Env, rest)) => Ok(Some(Reference::Env {
            name: env_name(rest)?,
        })),
        Some((Scheme::File, rest)) => Ok(Some(Reference::File {
            path: file_path(rest)?,
        })),
        None => Ok(None),
    }
}

/// Whether `v` is a reference: a value of a reference scheme, well-formed or not — a
/// `file://host/x` must reach [`parse`] and be reported as the broken reference it is, not read
/// as an address or as a literal — or one of the removed forms, which every check refuses by name.
pub fn is_reference(v: &str) -> bool {
    v.starts_with("env:") || v.starts_with("file:")
}

/// `v`, when it is written in a removed form, and the URL to write instead: `env:NAME` becomes
/// `env://NAME` and `file:/path` becomes `file:///path`. The caller that knows the field names
/// it: the load check of a target renders
/// `` `vars.token`: `env:HUB_TOKEN` is the old form; write `env://HUB_TOKEN` ``.
pub fn removed_form(v: &str) -> Option<String> {
    if let Some(name) = v.strip_prefix("env:") {
        return (!name.starts_with("//")).then(|| match name.is_empty() {
            true => "env://NAME".to_string(),
            false => format!("env://{name}"),
        });
    }
    let path = v.strip_prefix("file:")?;
    (!path.starts_with("//")).then(|| match path.starts_with('/') {
        true => format!("file://{path}"),
        false => format!("file:///{path}"),
    })
}

/// The reference `v` must be: parsed, with a literal refused by [`not_reference`]. The per-target
/// objects that read a credential on every use call this once, when the target is built, and keep
/// what it gives: the hot path reads a value and never parses one.
pub fn parse_reference(field: &str, v: &str) -> Result<Reference> {
    parse(v)?.ok_or_else(|| not_reference(&format!("`{field}`"), v))
}

/// The error of a field that takes a reference only and was handed something else. `field` is the
/// field as the message should read it (`` `vars.token` ``, or `` `vars.password` of kind kafka ``).
/// A value that at least looks like a URL names the scheme it got wrong, because that is the
/// mistake.
pub fn not_reference(field: &str, v: &str) -> anyhow::Error {
    match v.split_once("://") {
        Some((scheme, _)) if !is_reference(v) => anyhow!(
            "{field}: `{v}` is not a reference: no scheme `{scheme}://` is one. Write \
             `env://NAME` or `file:///absolute/path`; a credential is never a literal"
        ),
        _ => anyhow!(
            "{field} must be a reference (`env://NAME` or `file:///absolute/path`), never a \
             literal: it is the target's credential"
        ),
    }
}

/// The variable name of `env://{rest}`: one name, so no path, no query, no fragment, no userinfo,
/// no port — and not nothing.
fn env_name(rest: &str) -> Result<String> {
    if rest.is_empty() {
        bail!("`env://` names no variable: write `env://NAME`");
    }
    let (bad, why) = match rest {
        r if r.contains('/') => ('/', "path"),
        r if r.contains('?') => ('?', "query"),
        r if r.contains('#') => ('#', "fragment"),
        r if r.contains('@') => ('@', "userinfo"),
        r if r.contains(':') => (':', "port"),
        _ => return Ok(rest.to_string()),
    };
    bail!(
        "`env://{rest}`: a variable name holds no {why} (nothing after the first `{bad}`); \
         write `env://NAME`"
    )
}

/// The path of `file://{rest}` (RFC 8089): an empty authority, or `localhost`, and after it an
/// absolute path taken as written.
fn file_path(rest: &str) -> Result<String> {
    // RFC 8089 wants an absolute path, so the authority ends at the first slash and that slash
    // belongs to the path: `file:///etc/x` has an empty authority and the path `/etc/x`.
    let (authority, path) = match rest.split_once('/') {
        Some((authority, path)) => (authority, format!("/{path}")),
        None => (rest, String::new()),
    };
    // What the value should have said, spelled out: three slashes and an absolute path.
    let wants = format!(
        "file://{}",
        if path.is_empty() {
            "/absolute/path"
        } else {
            &path
        }
    );
    if !(authority.is_empty() || authority.eq_ignore_ascii_case("localhost")) {
        bail!(
            "`file://{rest}`: a file reference names no host (only an empty authority, or \
             `localhost`): write `{}` for a file on this host",
            wants
        );
    }
    if path.is_empty() {
        bail!("`file://{rest}` names no file: write `file:///absolute/path`");
    }
    Ok(path)
}

impl Reference {
    /// The value it names, read now: a file's trailing newline is dropped, and a variable is
    /// looked up again on every use, so rotation applies without a reload.
    pub fn read(&self) -> Result<String> {
        match self {
            Reference::Env { name } => {
                if name.to_ascii_uppercase().starts_with("LAZYWF_") {
                    bail!("`env://{name}`: lazywf's own settings cannot be target credentials");
                }
                std::env::var(name).map_err(|_| anyhow!("environment variable `{name}` is not set"))
            }
            Reference::File { path } => {
                let real = allowed_file(path)?;
                let s = std::fs::read_to_string(&real)
                    .with_context(|| format!("reading secret file `{path}`"))?;
                Ok(s.trim_end_matches(['\n', '\r']).to_string())
            }
        }
    }

    /// The bytes of a `file://` reference (a value that is not text: the descriptor set of a
    /// `grpc` target). Only `file://` carries bytes: `env://` holds what a shell can hold.
    pub fn read_bytes(&self) -> Result<Vec<u8>> {
        match self {
            Reference::File { path } => {
                let real = allowed_file(path)?;
                std::fs::read(&real).with_context(|| format!("reading file `{path}`"))
            }
            Reference::Env { name } => Err(anyhow!(
                "`env://{name}` holds what a shell can hold: the bytes must come from a \
                 `file://` reference"
            )),
        }
    }
}

/// The value `v` designates, or `v` itself when it is a literal.
pub fn resolve(v: &str) -> Result<String> {
    match parse(v)? {
        Some(r) => r.read(),
        None => Ok(v.to_string()),
    }
}

/// Like [`resolve`], but the value must be a reference: the fields that hold a credential take no
/// literal (owner's ruling of 2026-11-29).
pub fn resolve_reference(field: &str, v: &str) -> Result<String> {
    match parse(v)? {
        Some(r) => r.read(),
        None => Err(not_reference(&format!("`{field}`"), v)),
    }
}

/// The bytes of a `file://` reference (see [`Reference::read_bytes`]).
pub fn read_bytes(field: &str, v: &str) -> Result<Vec<u8>> {
    match parse(v)? {
        Some(r @ Reference::File { .. }) => r.read_bytes(),
        Some(Reference::Env { name }) => Err(anyhow!(
            "`{field}`: `env://{name}` holds what a shell can hold; the bytes must come from a \
             `file://` reference"
        )),
        None => Err(not_reference(&format!("`{field}`"), v)),
    }
}

/// The path of a `file://` URL, when `v` is one: for a path in the setup that is a path and not a
/// secret, so nothing is confined (the `ca` of `tls`, which names a certificate the operator
/// chose). The spelling is the registry's, so the setup says a file one way. `Ok(None)`: `v` is
/// not a `file:` value at all and is taken as written; an `env://` or a broken `file://` is the
/// error that says so.
pub fn file_url_path(v: &str) -> Result<Option<String>> {
    match v.strip_prefix("file:") {
        None => Ok(None),
        Some(_) => match parse(v)? {
            Some(Reference::File { path }) => Ok(Some(path)),
            Some(Reference::Env { .. }) | None => Err(anyhow!(
                "`{v}` is not a file: write `file:///absolute/path`"
            )),
        },
    }
}

fn secret_dirs() -> Vec<PathBuf> {
    let dirs = std::env::var("LAZYWF_SECRET_DIRS").unwrap_or_else(|_| DEFAULT_SECRET_DIRS.into());
    dirs.split(':')
        .filter(|d| !d.trim().is_empty())
        .filter_map(|d| std::fs::canonicalize(d.trim()).ok())
        .collect()
}

fn allowed_file(path: &str) -> Result<PathBuf> {
    let real = std::fs::canonicalize(path).with_context(|| format!("secret file `{path}`"))?;
    let dirs = secret_dirs();
    if !dirs.iter().any(|d| real.starts_with(d)) {
        bail!(
            "secret file `{path}` is outside the secret directories ({}); add its directory to LAZYWF_SECRET_DIRS",
            std::env::var("LAZYWF_SECRET_DIRS").unwrap_or_else(|_| DEFAULT_SECRET_DIRS.into())
        );
    }
    Ok(real)
}

/// Serialises the tests that set environment variables (`LAZYWF_SECRET_DIRS`, `AWS_*`, `HOME`).
#[cfg(test)]
pub(crate) static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn forms() {
        let _env = ENV_LOCK.blocking_lock();
        assert_eq!(resolve("plain").unwrap(), "plain");
        std::env::set_var("LWF_UNIT_SECRET_X", "s3cret");
        assert_eq!(resolve("env://LWF_UNIT_SECRET_X").unwrap(), "s3cret");
        assert!(resolve("env://LWF_UNIT_SECRET_MISSING").is_err());
        std::env::set_var("LAZYWF_PASSWORD_UNIT", "db");
        assert!(resolve("env://LAZYWF_PASSWORD_UNIT").is_err());
        assert!(resolve("env://lazywf_password_unit").is_err());
        assert!(resolve_reference("secret_key_ref", "literal").is_err());

        let base = std::env::temp_dir().join(format!("lazywf-secrets-{}", std::process::id()));
        let allowed = base.join("allowed");
        std::fs::create_dir_all(&allowed).unwrap();
        std::fs::write(allowed.join("pw"), "abc\n").unwrap();
        std::fs::write(base.join("outside"), "no").unwrap();
        std::env::set_var("LAZYWF_SECRET_DIRS", allowed.display().to_string());
        assert_eq!(
            resolve(&format!("file://{}/pw", allowed.display())).unwrap(),
            "abc"
        );
        // The same file through the authority RFC 8089 allows.
        assert_eq!(
            resolve(&format!("file://localhost{}/pw", allowed.display())).unwrap(),
            "abc"
        );
        // Outside, through `..`, or through a symlink out of the directory: refused.
        assert!(resolve(&format!("file://{}/outside", base.display())).is_err());
        assert!(resolve(&format!("file://{}/../outside", allowed.display())).is_err());
        std::os::unix::fs::symlink(base.join("outside"), allowed.join("link")).ok();
        assert!(resolve(&format!("file://{}/link", allowed.display())).is_err());
        assert!(resolve("file:///proc/self/environ").is_err());
        std::fs::remove_dir_all(&base).ok();
    }
}

/// The grammar of the two URL forms: what the registry parses, what it refuses, and what each
/// refusal says.
#[cfg(test)]
#[path = "tests/secrets_url_tests.rs"]
mod url_tests;

/// Whether two strings are equal, taken equally long for strings of equal length: every
/// byte of both is examined, so neither a prefix nor a first-difference position leaks
/// through the clock. For the `/status` token ([`crate::health`]); a secret is never
/// compared with `==`.
pub fn ct_eq(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    let n = a.len().max(b.len());
    let mut diff = a.len() ^ b.len();
    for i in 0..n {
        let x = *a.get(i).unwrap_or(&0);
        let y = *b.get(i).unwrap_or(&0);
        diff |= (x ^ y) as usize;
    }
    diff == 0
}

/// `s` for a message: a URL's userinfo (`scheme://user:password@host`) is masked as `***`.
/// Endpoint strings are echoed in refusals, and a refused credential must not reach the log.
pub fn redact_url(s: &str) -> String {
    let (head, rest) = match s.find("://") {
        Some(i) => (&s[..i + 3], &s[i + 3..]),
        None => ("", s),
    };
    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    match rest[..end].rfind('@') {
        Some(at) => format!("{head}***@{}", &rest[at + 1..]),
        None => s.to_string(),
    }
}

#[cfg(test)]
mod redact_tests {
    use super::redact_url;

    #[test]
    fn userinfo_is_masked_everywhere_else_kept() {
        assert_eq!(redact_url("http://u:pw@h:1/x"), "http://***@h:1/x");
        assert_eq!(redact_url("redis://:pw@h:6379/5"), "redis://***@h:6379/5");
        assert_eq!(redact_url("u:pw@h:3306/db"), "***@h:3306/db");
        assert_eq!(redact_url("http://h:1/a@b"), "http://h:1/a@b");
        assert_eq!(redact_url("host:3306/db"), "host:3306/db");
    }
}

#[cfg(test)]
mod ct_tests {
    use super::ct_eq;

    #[test]
    fn equal_strings_match_and_others_do_not() {
        assert!(ct_eq("", ""));
        assert!(ct_eq("t0ken", "t0ken"));
        assert!(!ct_eq("t0ken", "t0ke"));
        assert!(!ct_eq("t0ke", "t0ken"));
        assert!(!ct_eq("t0ken", "t0kem"));
        assert!(!ct_eq("t0ken", ""));
        assert!(!ct_eq("", "x"));
        // NULs inside: the padding of the shorter side must not equal a real byte.
        assert!(!ct_eq("ab\0", "ab"));
        assert!(!ct_eq("ab", "ab\0"));
        assert!(ct_eq(
            "a longer token with spaces  ",
            "a longer token with spaces  "
        ));
    }
}
