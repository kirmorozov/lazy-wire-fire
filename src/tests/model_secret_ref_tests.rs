//! The credential fields of `vars` (password, token, key) are references only: the target
//! rows are SQL, so a literal sitting in one of them is a credential readable by anyone with
//! a SELECT grant, and one is refused while the row is read.

use std::path::PathBuf;

use super::*;

fn raw(kind: &str, endpoints: &str, vars: &str) -> RawTarget {
    RawTarget {
        name: "t".into(),
        kind: Some(kind.into()),
        endpoints: Some(endpoints.into()),
        vars: Some(vars.into()),
        ..Default::default()
    }
}

/// `base` with the field `field` set to the string `value`.
fn with(base: &str, field: &str, value: &str) -> String {
    let mut v: Map<String, Value> = serde_json::from_str(base).unwrap();
    v.insert(field.into(), Value::String(value.into()));
    serde_json::to_string(&v).unwrap()
}

/// (kind, an endpoint of it, the `vars` a target of that kind loads with) — the kinds whose
/// credential fields 0.3.0 added to the guard. The base carries the field as a reference, so
/// the target loads; the test replaces it with a literal.
const CASES: &[(&str, &str, &str)] = &[
    (
        "http.basic",
        "https://api.example.test:8443/hook",
        r#"{"username":"u","password":"env://LWF_TEST_PW"}"#,
    ),
    (
        "http.bearer",
        "https://api.example.test:8443/hook",
        r#"{"token":"env://LWF_TEST_PW"}"#,
    ),
    (
        "http.header",
        "https://api.example.test:8443/hook",
        r#"{"header":"X-Api-Key","value":"env://LWF_TEST_PW"}"#,
    ),
    (
        "redis",
        "redis://cache.example.test:6380/0",
        r#"{"password":"env://LWF_TEST_PW"}"#,
    ),
    (
        "mysql",
        "mysql://db.example.test:3306/app",
        r#"{"username":"u","password":"env://LWF_TEST_PW"}"#,
    ),
    (
        "pgsql",
        "postgres://pg.example.test:5432/app",
        r#"{"username":"u","password":"env://LWF_TEST_PW"}"#,
    ),
    (
        "amqp",
        "amqp://mq.example.test:5672/",
        r#"{"username":"u","password":"env://LWF_TEST_PW"}"#,
    ),
    (
        "smtp",
        "smtp://mail.example.test:587",
        r#"{"username":"u","password":"env://LWF_TEST_PW"}"#,
    ),
];

/// Every field of the table is checked, per kind: a literal is refused, a reference loads.
#[test]
fn a_literal_credential_is_refused_field_by_field() {
    for (kind, endpoint, base) in CASES {
        let k = Kind::parse(kind).unwrap();
        assert_eq!(k.secret_ref_fields().len(), 1, "{kind}");
        let field = k.secret_ref_fields()[0];
        assert!(
            TargetDef::from_row(&raw(kind, endpoint, base)).is_ok(),
            "{kind}: {base}"
        );
        for literal in ["hunter2", "s3cret with spaces", "env", "file", "Env:X", " "] {
            let e = format!(
                "{:#}",
                TargetDef::from_row(&raw(kind, endpoint, &with(base, field, literal)))
                    .err()
                    .unwrap_or_else(|| panic!("{kind}: `{literal}` in `{field}` loaded"))
            );
            assert!(
                e.contains(&format!("`vars.{field}`")),
                "{kind} {literal}: {e}"
            );
            assert!(e.contains("must be a reference"), "{kind} {literal}: {e}");
            assert!(e.contains("env://NAME"), "{kind} {literal}: {e}");
            // The refusal names the field, never the secret it refuses.
            if !matches!(literal, "env" | "file" | " ") {
                assert!(!e.contains(literal), "{kind} {literal}: {e}");
            }
        }
        // The documented flows load: an environment variable and a file.
        for reference in ["env://LWF_TEST_PW", "file:///etc/lwf/secrets/pw"] {
            assert!(
                TargetDef::from_row(&raw(kind, endpoint, &with(base, field, reference))).is_ok(),
                "{kind}: {reference}"
            );
        }
    }
}

/// The URL forms a credential may take, per family: `env://NAME` and `file:///absolute/path`.
///
/// (kind, an endpoint of it, `vars` with `{REF}` where the family's credential is, the field the
/// refusal must name, which forms the field takes). `{REF}` may stand in more than one field:
/// the AWS references go in as a set, because a target gives all three or none.
const FAMILIES: &[(&str, &str, &str, &str, Forms)] = &[
    (
        "http.basic",
        "https://api.example.test:8443/hook",
        r#"{"username":"u","password":"{REF}"}"#,
        "password",
        Forms::Both,
    ),
    (
        "http.bearer",
        "https://api.example.test:8443/hook",
        r#"{"token":"{REF}"}"#,
        "token",
        Forms::Both,
    ),
    (
        "http.header",
        "https://api.example.test:8443/hook",
        r#"{"header":"X-Api-Key","value":"{REF}"}"#,
        "value",
        Forms::Both,
    ),
    (
        "redis",
        "redis://cache.example.test:6380/0",
        r#"{"password":"{REF}"}"#,
        "password",
        Forms::Both,
    ),
    (
        "mysql",
        "mysql://db.example.test:3306/app",
        r#"{"username":"u","password":"{REF}"}"#,
        "password",
        Forms::Both,
    ),
    (
        "pgsql",
        "postgres://pg.example.test:5432/app",
        r#"{"username":"u","password":"{REF}"}"#,
        "password",
        Forms::Both,
    ),
    (
        "amqp",
        "amqp://mq.example.test:5672/",
        r#"{"username":"u","password":"{REF}"}"#,
        "password",
        Forms::Both,
    ),
    (
        "smtp",
        "smtp://mail.example.test:587",
        r#"{"username":"u","password":"{REF}"}"#,
        "password",
        Forms::Both,
    ),
    (
        "kafka",
        "kafka://mq.example.test:9094/orders",
        r#"{"username":"u","sasl":"plain","password":"{REF}"}"#,
        "password",
        Forms::Both,
    ),
    (
        "rabbitmq-stream",
        "rabbitmq-stream://mq.example.test:5552/orders",
        r#"{"username":"lwf","password":"{REF}"}"#,
        "password",
        Forms::Both,
    ),
    (
        "servicebus",
        "sb://contoso.servicebus.windows.net/orders",
        r#"{"key_name":"lwf-listen","key":"{REF}"}"#,
        "key",
        Forms::Both,
    ),
    (
        "servicebus",
        "sb://broker.internal:5671/orders",
        r#"{"username":"lwf","password":"{REF}"}"#,
        "password",
        Forms::Both,
    ),
    (
        "sqs",
        "aws-sqs://eu-west-1/123456789012/orders",
        r#"{"access_key_ref":"{REF}","secret_key_ref":"{REF}","session_token_ref":"{REF}"}"#,
        "secret_key_ref",
        Forms::Both,
    ),
    (
        "pubsub",
        "gc-pubsub://lwf-test/orders",
        r#"{"credentials_ref":"{REF}"}"#,
        "credentials_ref",
        Forms::Both,
    ),
    (
        "grpc",
        "grpc://ingest.example.test:9000/catalog.v1.Ingest/Push",
        r#"{"descriptor_set":"file:///etc/lwf/catalog.pb","item_type":"catalog.v1.Item","token":"{REF}"}"#,
        "token",
        Forms::Both,
    ),
    // The descriptor set is bytes, so only a file can hold it (see `only_a_file_carries_bytes`).
    (
        "grpc",
        "grpc://ingest.example.test:9000/catalog.v1.Ingest/Push",
        r#"{"descriptor_set":"{REF}","item_type":"catalog.v1.Item"}"#,
        "descriptor_set",
        Forms::FileOnly,
    ),
    (
        "http",
        "https://api.example.test/hook",
        r#"{"sign":"hmac","sign_secret_ref":"{REF}"}"#,
        "sign_secret_ref",
        Forms::Both,
    ),
    (
        "http",
        "https://api.example.test/hook",
        r#"{"oauth":"client_credentials","token_url":"https://id.test/token","client_id":"c","client_secret_ref":"{REF}"}"#,
        "client_secret_ref",
        Forms::Both,
    ),
    (
        "http",
        "https://api.example.test/hook",
        r#"{"oauth":"jwt_bearer","token_url":"https://id.test/token","client_id":"c","subject":"u@corp.test","audience":"https://id.test","signing_key_ref":"{REF}"}"#,
        "signing_key_ref",
        Forms::Both,
    ),
];

/// Whether a field takes both reference schemes or only the file one (bytes live in a file).
#[derive(Clone, Copy, PartialEq, Eq)]
enum Forms {
    Both,
    FileOnly,
}

/// The name of the variable and the two files the tests put behind a reference, and the value
/// each holds. The URL is what a secret http endpoint's reference must name: a full http(s) URL.
const ENV_NAME: &str = "LWF_UNIT_URL_FORM_PW";
const ENV_VALUE: &str = "s3cret-from-the-environment";
const WEBHOOK_NAME: &str = "LWF_UNIT_URL_FORM_URL";
const WEBHOOK_VALUE: &str = "https://hooks.example.test/incoming/aBcD1234";

/// The scratch secret directory, listed in `LAZYWF_SECRET_DIRS` and holding `pw` and `url`; the
/// variable holds `ENV_VALUE` too. The caller holds [`crate::secrets::ENV_LOCK`] around it and
/// the run, and removes the directory after.
fn secrets_dir() -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "lazywf-url-forms-{}-{}",
        std::process::id(),
        std::thread::current()
            .name()
            .unwrap_or("t")
            .chars()
            .filter(char::is_ascii_alphanumeric)
            .collect::<String>()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("pw"), format!("{ENV_VALUE}\n")).unwrap();
    std::fs::write(dir.join("url"), format!("{WEBHOOK_VALUE}\n")).unwrap();
    std::env::set_var("LAZYWF_SECRET_DIRS", dir.display().to_string());
    std::env::set_var(ENV_NAME, ENV_VALUE);
    std::env::set_var(WEBHOOK_NAME, WEBHOOK_VALUE);
    dir
}

/// `{REF}` in `base` becomes `value`.
fn refs(base: &str, value: &str) -> String {
    base.replace("{REF}", value)
}

/// Every family of the setup loads with both URL forms, and the form it holds reads the value
/// it names — the credential is read on every use, so a rotation applies without a reload.
#[test]
fn every_credential_field_takes_both_url_forms() {
    let _env = crate::secrets::ENV_LOCK.blocking_lock();
    let dir = secrets_dir();
    for (kind, endpoint, base, field, forms) in FAMILIES {
        let value = |form: &str, file: &str| match form {
            "env" => format!(
                "env://{}",
                if file == "url" {
                    WEBHOOK_NAME
                } else {
                    ENV_NAME
                }
            ),
            _ => format!("file://{}/{}", dir.display(), file),
        };
        let want: &[&str] = match forms {
            Forms::Both => &["env", "file"],
            Forms::FileOnly => &["file"],
        };
        for form in want {
            let v = value(form, "pw");
            let d = TargetDef::from_row(&raw(kind, endpoint, &refs(base, &v)))
                .unwrap_or_else(|e| panic!("{kind} `{field}` as `{v}` did not load: {e:#}"));
            assert_eq!(d.kind.name(), *kind);
            assert_eq!(
                crate::secrets::resolve(&v).unwrap(),
                ENV_VALUE,
                "{kind} `{field}`: `{v}` did not read its value"
            );
        }
    }
    // A secret http endpoint: the URL itself is behind the reference, both forms.
    for form in ["env", "file"] {
        let v = match form {
            "env" => format!("env://{WEBHOOK_NAME}"),
            _ => format!("file://{}/url", dir.display()),
        };
        let d = TargetDef::from_row(&raw("http", &v, "{}"))
            .unwrap_or_else(|e| panic!("an http endpoint `{v}` did not load: {e:#}"));
        assert_eq!(d.endpoints, vec![v.clone()]);
        assert_eq!(
            crate::secrets::resolve(&v).unwrap(),
            WEBHOOK_VALUE,
            "`{v}` did not read its URL"
        );
    }
    std::fs::remove_dir_all(&dir).ok();
    std::env::remove_var(ENV_NAME);
    std::env::remove_var(WEBHOOK_NAME);
}

/// The two removed spellings are load errors, and each names the field and the URL to write:
/// `` `vars.token`: `env:HUB_TOKEN` is the old form; write `env://HUB_TOKEN` ``.
#[test]
fn a_removed_form_is_refused_naming_the_field_and_the_new_spelling() {
    let _env = crate::secrets::ENV_LOCK.blocking_lock();
    let dir = secrets_dir();
    let dir = dir.display().to_string();
    for (kind, endpoint, base, field, forms) in FAMILIES {
        let env_old = format!("env:{ENV_NAME}");
        let env_new = format!("env://{ENV_NAME}");
        let file_old = format!("file:{dir}/pw");
        let file_new = format!("file://{dir}/pw");
        let want: &[(&str, &str)] = match forms {
            Forms::Both => &[
                (env_old.as_str(), env_new.as_str()),
                (file_old.as_str(), file_new.as_str()),
            ],
            Forms::FileOnly => &[(file_old.as_str(), file_new.as_str())],
        };
        // Which fields of the base hold `{REF}`: the AWS family gives all three references the
        // same value, and the refusal names the one it came to first.
        let parsed: Map<String, Value> = serde_json::from_str(base).unwrap();
        let holders: Vec<&str> = parsed
            .iter()
            .filter(|(_, v)| v.as_str() == Some("{REF}"))
            .map(|(k, _)| k.as_str())
            .collect();
        assert!(
            holders.contains(field),
            "{kind}: `{field}` holds no reference"
        );
        for (old, new) in want {
            let e = format!(
                "{:#}",
                TargetDef::from_row(&raw(kind, endpoint, &refs(base, old)))
                    .err()
                    .unwrap_or_else(|| panic!("{kind} `{field}` as `{old}` loaded"))
            );
            assert!(
                holders.iter().any(|f| e.contains(&format!(
                    "`vars.{f}`: `{old}` is the old form; write `{new}`"
                ))),
                "{kind} `{old}`: {e} does not name the field and the spelling to write"
            );
        }
    }
    // The endpoint column is named by its position, the same way.
    for (old, new) in [
        (
            format!("env:{WEBHOOK_NAME}"),
            format!("env://{WEBHOOK_NAME}"),
        ),
        (format!("file:{dir}/url"), format!("file://{dir}/url")),
    ] {
        let e = format!(
            "{:#}",
            TargetDef::from_row(&raw("http", &old, "{}"))
                .err()
                .unwrap_or_else(|| panic!("an http endpoint `{old}` loaded"))
        );
        assert!(e.contains("`endpoints[0]`"), "{old}: {e}");
        assert!(
            e.contains(&format!("is the old form; write `{new}`")),
            "{old}: {e}"
        );
    }
    // A removed form anywhere else in `vars` is refused too: an `env:` value that reads as a
    // literal today would only read as one tomorrow, and no one wants to find out on the wire.
    let e = format!(
        "{:#}",
        TargetDef::from_row(&raw(
            "http.bearer",
            "https://api.example.test/hook",
            r#"{"token":"env://LWF_UNIT_URL_FORM_PW","realm":"file:/etc/krb5.conf"}"#
        ))
        .err()
        .unwrap_or_else(|| panic!("a removed form in another field loaded"))
    );
    assert!(
        e.contains("`vars.realm`") && e.contains("is the old form; write `file:///etc/krb5.conf`"),
        "{e}"
    );
    std::fs::remove_dir_all(&dir).ok();
    std::env::remove_var(ENV_NAME);
    std::env::remove_var(WEBHOOK_NAME);
}

/// A value of a scheme no backend serves is not a reference and never silently becomes one: the
/// field that takes a credential only refuses it by name, and a field that takes a literal keeps
/// it a literal.
#[test]
fn a_scheme_no_backend_serves_is_refused_naming_the_two() {
    let e = format!(
        "{:#}",
        TargetDef::from_row(&raw(
            "http.bearer",
            "https://api.example.test/hook",
            r#"{"token":"envx://NAME"}"#
        ))
        .err()
        .unwrap_or_else(|| panic!("`envx://NAME` loaded as a bearer token"))
    );
    assert!(e.contains("scheme `envx://` is not a reference"), "{e}");
    assert!(
        e.contains("env://NAME") && e.contains("file:///absolute/path"),
        "{e} does not name the schemes"
    );
    // A `file://` with a host: RFC 8089 has none, and a host here would read a file on a
    // different machine than the one the confinement guards.
    let e = format!(
        "{:#}",
        TargetDef::from_row(&raw(
            "http.bearer",
            "https://api.example.test/hook",
            r#"{"token":"file://vault.internal/secrets/pw"}"#
        ))
        .err()
        .unwrap_or_else(|| panic!("`file://vault.internal/secrets/pw` loaded"))
    );
    assert!(e.contains("names no host"), "{e}");
    assert!(e.contains("`vars.token`"), "{e}");
    // An empty authority and an empty name are said the same way.
    for (v, why) in [
        ("env://", "names no variable"),
        ("file://", "names no file"),
    ] {
        let e = format!(
            "{:#}",
            TargetDef::from_row(&raw(
                "http.bearer",
                "https://api.example.test/hook",
                &format!(r#"{{"token":"{v}"}}"#)
            ))
            .err()
            .unwrap_or_else(|| panic!("`{v}` loaded"))
        );
        assert!(e.contains(why), "`{v}`: {e}");
    }
    // A literal that merely looks like a URL, in a field that takes literals, is untouched.
    let d = TargetDef::from_row(&raw(
        "http.bearer",
        "https://api.example.test/hook",
        r#"{"token":"env://LWF_UNIT_URL_FORM_PW","realm":"envx://x"}"#,
    ))
    .unwrap_or_else(|e| panic!("a literal `envx://x` in a non-credential field: {e:#}"));
    assert_eq!(
        d.vars.get("realm").and_then(Value::as_str),
        Some("envx://x"),
        "the literal must stay the bytes it was written as"
    );
}

/// The confinement of both schemes, which is what lets anyone write the target table: an
/// `env://` never names one of lazywf's own settings, and a `file://` never leaves the
/// directories it was pointed at. Both are decided where the value is read, so a row that names
/// one loads and fails at the request that would have sent it.
#[test]
fn both_schemes_stay_confined() {
    let _env = crate::secrets::ENV_LOCK.blocking_lock();
    let dir = secrets_dir();
    std::env::set_var("LAZYWF_DB_PASSWORD", "the-database-password");
    // A file that exists, in a directory `LAZYWF_SECRET_DIRS` does not name: reaching it takes
    // either walking out with `..` or naming it directly, and both are refused on the bytes the
    // path resolves to, not on the bytes it was written with.
    let outside = std::env::temp_dir().join(format!(
        "lazywf-url-forms-outside-{}-pw",
        std::process::id()
    ));
    std::fs::write(&outside, "not-a-secret-anyone-may-read").unwrap();
    for name in ["LAZYWF_DB_PASSWORD", "lazywf_db_password"] {
        let v = format!("env://{name}");
        assert!(
            TargetDef::from_row(&raw(
                "http.bearer",
                "https://api.example.test/hook",
                &format!(r#"{{"token":"{v}"}}"#)
            ))
            .is_ok(),
            "`{v}` should load and fail at the use"
        );
        let e = format!(
            "{:#}",
            crate::secrets::resolve(&v)
                .err()
                .unwrap_or_else(|| panic!("`{v}` read"))
        );
        assert!(e.contains("cannot be target credentials"), "{v}: {e}");
    }
    for path in [
        outside.display().to_string(),
        format!(
            "{}/../{}",
            dir.display(),
            outside.file_name().unwrap().to_string_lossy()
        ),
    ] {
        let v = format!("file://{path}");
        let e = format!(
            "{:#}",
            crate::secrets::resolve(&v)
                .err()
                .unwrap_or_else(|| panic!("`{v}` read"))
        );
        assert!(e.contains("outside the secret directories"), "{v}: {e}");
    }
    // And the same bytes through the `localhost` authority RFC 8089 allows read the same.
    assert_eq!(
        crate::secrets::resolve(&format!("file://localhost{}/pw", dir.display())).unwrap(),
        ENV_VALUE
    );
    std::fs::remove_dir_all(&dir).ok();
    std::fs::remove_file(&outside).ok();
    std::env::remove_var(ENV_NAME);
    std::env::remove_var(WEBHOOK_NAME);
    std::env::remove_var("LAZYWF_DB_PASSWORD");
}

/// The audit, as a table: which field of which kind is a credential. A new kind with a
/// password has to appear here, or this test says so.
#[test]
fn the_table_names_exactly_the_audited_fields() {
    for (kind, fields) in [
        (Kind::Http, &[][..]),
        (Kind::HttpBasic, &["password"][..]),
        (Kind::HttpBearer, &["token"][..]),
        (Kind::HttpHeader, &["value"][..]),
        (
            Kind::HttpS3,
            &["access_key_ref", "secret_key_ref", "session_token_ref"][..],
        ),
        (
            Kind::Sqs,
            &["access_key_ref", "secret_key_ref", "session_token_ref"][..],
        ),
        (
            Kind::Kinesis,
            &["access_key_ref", "secret_key_ref", "session_token_ref"][..],
        ),
        (
            Kind::Lambda,
            &["access_key_ref", "secret_key_ref", "session_token_ref"][..],
        ),
        (
            Kind::EventBridge,
            &["access_key_ref", "secret_key_ref", "session_token_ref"][..],
        ),
        (
            Kind::Sns,
            &["access_key_ref", "secret_key_ref", "session_token_ref"][..],
        ),
        (Kind::PubSub, &["credentials_ref"][..]),
        (Kind::Amqp, &["password"][..]),
        (Kind::Smtp, &["password"][..]),
        (Kind::Redis, &["password"][..]),
        (Kind::MySql, &["password"][..]),
        (Kind::PgSql, &["password"][..]),
        (Kind::Kafka, &["password"][..]),
        (Kind::RabbitMqStream, &["password"][..]),
        (Kind::Grpc, &["token"][..]),
        (Kind::ServiceBus, &["key", "password"][..]),
    ] {
        assert_eq!(kind.secret_ref_fields(), fields, "{}", kind.name());
    }
}

/// The kinds that already refused a literal credential keep refusing it, with their own
/// wording and ahead of the table's (the kind knows best what its credential means).
#[test]
fn the_kinds_that_checked_their_own_credentials_still_do() {
    for (kind, endpoint, field, base) in [
        (
            "kafka",
            "kafka://mq.example.test:9094/orders",
            "password",
            r#"{"username":"u","sasl":"plain"}"#,
        ),
        (
            "rabbitmq-stream",
            "rabbitmq-stream://mq.example.test:5552/orders",
            "password",
            r#"{"username":"lwf"}"#,
        ),
        (
            "servicebus",
            "sb://contoso.servicebus.windows.net/orders",
            "key",
            r#"{"key_name":"lwf-listen"}"#,
        ),
        (
            "grpc",
            "grpc://ingest.example.test:9000/catalog.v1.Ingest/Push",
            "token",
            r#"{"descriptor_set":"file:///etc/lwf/catalog.pb","item_type":"catalog.v1.Item"}"#,
        ),
        (
            "sqs",
            "aws-sqs://eu-west-1/123456789012/orders",
            "secret_key_ref",
            r#"{"access_key_ref":"env://LWF_AK"}"#,
        ),
        (
            "pubsub",
            "gc-pubsub://lwf-test/orders",
            "credentials_ref",
            "{}",
        ),
    ] {
        let e = format!(
            "{:#}",
            TargetDef::from_row(&raw(kind, endpoint, &with(base, field, "hunter2")))
                .err()
                .unwrap_or_else(|| panic!("{kind}: a literal `{field}` loaded"))
        );
        assert!(e.contains("must be a reference"), "{kind} {field}: {e}");
        assert!(e.contains(field), "{kind} {field}: {e}");
    }
}

/// A username, a header name, a SAS key name: these identify the credential, they are not
/// it, so they stay literals (a reference works there too, but nothing demands one).
#[test]
fn what_identifies_a_credential_is_not_one() {
    for (kind, endpoint, vars) in [
        (
            "http.basic",
            "https://api.example.test:8443/hook",
            r#"{"username":"u","password":"env://LWF_TEST_PW"}"#,
        ),
        (
            "http.header",
            "https://api.example.test:8443/hook",
            r#"{"header":"X-Api-Key","value":"env://LWF_TEST_PW"}"#,
        ),
        (
            "amqp",
            "amqp://mq.example.test:5672/",
            r#"{"username":"guest","password":"env://LWF_TEST_PW"}"#,
        ),
        (
            "smtp",
            "smtp://mail.example.test:587",
            r#"{"username":"lwf","password":"env://LWF_TEST_PW"}"#,
        ),
        (
            "pgsql",
            "postgres://pg.example.test:5432/app",
            r#"{"username":"lwf","password":"env://LWF_TEST_PW"}"#,
        ),
    ] {
        assert!(
            TargetDef::from_row(&raw(kind, endpoint, vars)).is_ok(),
            "{kind}: {vars}"
        );
    }
    // The plain http kind has no credential of its own. When it signs, the secret is a
    // reference by `crate::sign`'s own rule, which this table does not repeat.
    assert!(Kind::Http.secret_ref_fields().is_empty());
    assert!(TargetDef::from_row(&raw("http", "https://api.example.test:8443/hook", "{}")).is_ok());
    let e = format!(
        "{:#}",
        TargetDef::from_row(&raw(
            "http",
            "https://api.example.test:8443/hook",
            r#"{"sign":"hmac","sign_secret_ref":"shared-key"}"#
        ))
        .err()
        .unwrap()
    );
    assert!(
        e.contains("sign_secret_ref") && e.contains("must be a reference"),
        "{e}"
    );
}

/// An empty credential carries no secret, so — unlike every other literal — it is not refused:
/// basic auth with an empty password (and an empty bearer token or header value) loads. A
/// whitespace value is a real (whitespace) secret and is still refused as a literal, with the
/// same message as any other literal.
///
/// PROVISIONAL (the owner's ruling of 2026-11-18): this pins the behaviour as it is today, it does
/// not argue for it. Allowing the empty literal may be rejected later; if it is, the three `is_ok`
/// asserts become refusal asserts with the whitespace message and `need` in `TargetDef::from_row`
/// goes back to `var(&vars, k).is_some()`.
#[test]
fn an_empty_credential_literal_is_accepted() {
    for (kind, endpoint, base, field) in [
        (
            "http.basic",
            "https://api.example.test:8443/hook",
            r#"{"username":"u","password":"env://LWF_TEST_PW"}"#,
            "password",
        ),
        (
            "http.bearer",
            "https://api.example.test:8443/hook",
            r#"{"token":"env://LWF_TEST_PW"}"#,
            "token",
        ),
        (
            "http.header",
            "https://api.example.test:8443/hook",
            r#"{"header":"X-Api-Key","value":"env://LWF_TEST_PW"}"#,
            "value",
        ),
    ] {
        assert!(
            TargetDef::from_row(&raw(kind, endpoint, &with(base, field, ""))).is_ok(),
            "{kind}: an empty `{field}` was refused"
        );
        // Whitespace is a secret value, not an empty one: still refused as a literal.
        let e = format!(
            "{:#}",
            TargetDef::from_row(&raw(kind, endpoint, &with(base, field, " ")))
                .err()
                .unwrap_or_else(|| panic!("{kind}: a whitespace `{field}` was accepted"))
        );
        assert!(
            e.contains(&format!("`vars.{field}`"))
                && e.contains("must be a reference")
                && e.contains("env://NAME"),
            "{kind} whitespace {field}: {e}"
        );
    }
    // How far that acceptance reaches: the kinds whose load check asks through `need` —
    // `http.basic`, `http.bearer`, `http.header`. A queue kind with the same field name, whose own
    // check requires the credential as text, still refuses an empty one; the refusal is
    // `crate::targets::amqp::check`'s own wording and not `need`'s, which is the proof that the
    // change never reached it.
    let e = format!(
        "{:#}",
        TargetDef::from_row(&raw(
            "amqp",
            "amqp://mq.example.test:5672/",
            r#"{"username":"guest","password":""}"#
        ))
        .err()
        .unwrap_or_else(|| panic!("amqp: an empty `password` was accepted"))
    );
    assert!(
        e.contains("kind amqp needs `vars.password`"),
        "amqp empty password: {e}"
    );
}
