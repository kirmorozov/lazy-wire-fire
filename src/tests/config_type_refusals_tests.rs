use super::*;
use serde_json::json;

fn row(kind: &str, endpoint: &str, vars: Value) -> RawTarget {
    RawTarget {
        name: "orders".into(),
        kind: Some(kind.into()),
        endpoints: Some(endpoint.into()),
        vars: Some(vars.to_string()),
        ..Default::default()
    }
}

fn load(kind: &str, endpoint: &str, vars: Value) -> Result<TargetDef> {
    TargetDef::from_row(&row(kind, endpoint, vars))
}

fn load_tls(tls: Value) -> Result<TargetDef> {
    let mut row = row("http", "https://example.test/hook", json!({}));
    row.tls = Some(tls.to_string());
    TargetDef::from_row(&row)
}

fn with(object: Value, key: &str, value: Value) -> Value {
    let mut object = object.as_object().unwrap().clone();
    object.insert(key.into(), value);
    Value::Object(object)
}

fn assert_cause(result: Result<TargetDef>, cause: &str) {
    let error = result
        .err()
        .unwrap_or_else(|| panic!("accepted configuration"));
    let text = format!("{error:#}");
    assert!(text.contains(cause), "expected `{cause}` in {text}");
}

fn wrong_types() -> [(Value, &'static str); 4] {
    [
        (json!(1), "number"),
        (json!(true), "boolean"),
        (json!([]), "array"),
        (json!({}), "object"),
    ]
}

#[test]
fn kafka_string_settings_refuse_wrong_json_types() {
    for setting in ["sasl", "compression"] {
        for (value, type_name) in wrong_types() {
            let vars = with(json!({}), setting, value);
            assert_cause(
                load("kafka", "kafka://broker:9092/orders", vars),
                &format!("vars.{setting} must be a string, found a {type_name}"),
            );
        }
    }
}

#[test]
fn kafka_string_settings_keep_aliases_and_null() {
    for mechanism in [
        "plain",
        "scram-sha-256",
        "scram-sha-512",
        "scram_sha_256",
        "scram_sha_512",
        " Scram-SHA-256 ",
    ] {
        let vars = json!({
            "sasl": mechanism,
            "username": "env://LWF_TEST_KAFKA_USER",
            "password": "env://LWF_TEST_KAFKA_PW"
        });
        assert!(
            load("kafka", "kafka://broker:9092/orders", vars).is_ok(),
            "SASL mechanism {mechanism}"
        );
    }
    for compression in ["none", "gzip", "lz4", "zstd", " GZIP "] {
        assert!(
            load(
                "kafka",
                "kafka://broker:9092/orders",
                json!({"compression": compression})
            )
            .is_ok(),
            "compression {compression}"
        );
    }
    for vars in [
        json!({"sasl": null}),
        json!({"sasl": ""}),
        json!({"compression": null}),
    ] {
        assert!(load("kafka", "kafka://broker:9092/orders", vars).is_ok());
    }
}

#[test]
fn grpc_compression_refuses_wrong_json_types_and_keeps_accepted_forms() {
    let base = || {
        json!({
            "descriptor_set": "file:///tmp/orders.desc",
            "item_type": "orders.v1.Item"
        })
    };
    for (value, type_name) in wrong_types() {
        assert_cause(
            load(
                "grpc",
                "grpc://h:9000/p.S/M",
                with(base(), "compression", value),
            ),
            &format!("vars.compression must be a string, found a {type_name}"),
        );
    }
    for compression in [
        Value::Null,
        json!(""),
        json!("auto"),
        json!("none"),
        json!("identity"),
        json!("gzip"),
        json!("zstd"),
        json!(" GZIP "),
    ] {
        assert!(load(
            "grpc",
            "grpc://h:9000/p.S/M",
            with(base(), "compression", compression)
        )
        .is_ok());
    }
}

#[test]
fn oauth_refuses_wrong_json_types_and_keeps_grants_and_unset_forms() {
    for (value, type_name) in wrong_types() {
        assert_cause(
            load(
                "http",
                "https://example.test/hook",
                with(json!({}), "oauth", value),
            ),
            &format!("vars.oauth must be a string, found a {type_name}"),
        );
    }
    for oauth in [Value::Null, json!("")] {
        assert!(load(
            "http",
            "https://example.test/hook",
            with(json!({}), "oauth", oauth)
        )
        .is_ok());
    }
    for vars in [
        json!({"oauth": "google"}),
        json!({
            "oauth": "client_credentials",
            "token_url": "https://auth.test/token",
            "client_id": "cid",
            "client_secret_ref": "env://LWF_OAUTH_TEST_SECRET"
        }),
        json!({
            "oauth": "jwt_bearer",
            "token_url": "https://auth.test/token",
            "client_id": "cid",
            "subject": "user@example.test",
            "audience": "https://example.test",
            "signing_key_ref": "env://LWF_OAUTH_TEST_KEY"
        }),
    ] {
        assert!(load("http", "https://example.test/hook", vars).is_ok());
    }
}

#[test]
fn signing_options_refuse_wrong_json_types_and_keep_accepted_forms() {
    let base = || json!({"sign": "hmac", "sign_secret_ref": "env://LWF_SIGN_TEST_SECRET"});
    for setting in ["sign_header", "sign_encoding"] {
        for (value, type_name) in wrong_types() {
            assert_cause(
                load(
                    "http",
                    "https://example.test/hook",
                    with(base(), setting, value),
                ),
                &format!("vars.{setting} must be a string, found a {type_name}"),
            );
        }
        let def = load(
            "http",
            "https://example.test/hook",
            with(base(), setting, Value::Null),
        )
        .unwrap();
        assert!(crate::sign::spec(&def.vars).unwrap().is_some());
    }
    for (header, encoding) in [
        ("X-Signature", "hex"),
        ("X-Other-Signature", "base64"),
        ("X-Case-Signature", " BASE64 "),
    ] {
        let vars = with(
            with(base(), "sign_header", json!(header)),
            "sign_encoding",
            json!(encoding),
        );
        let def = load("http", "https://example.test/hook", vars).unwrap();
        let spec = crate::sign::spec(&def.vars).unwrap().unwrap();
        assert_eq!(spec.header, header);
    }
}

#[test]
fn tls_object_fields_refuse_wrong_json_types() {
    for (field, value, type_name) in [
        ("mode", json!(1), "number"),
        ("server_name", json!(true), "boolean"),
    ] {
        assert_cause(
            load_tls(with(json!({}), field, value)),
            &format!("tls.{field} must be a string, found a {type_name}"),
        );
    }
    for (entry, type_name) in [
        (json!(1), "number"),
        (json!(false), "boolean"),
        (json!([]), "array"),
        (json!({}), "object"),
    ] {
        assert_cause(
            load_tls(json!({"ca": ["/tmp/orders-ca.pem", entry]})),
            &format!("tls.ca[1] must be a string, found a {type_name}"),
        );
    }
}

#[test]
fn tls_object_fields_keep_null_and_accepted_forms() {
    let def = load_tls(json!({
        "mode": null,
        "server_name": null,
        "ca": null
    }))
    .unwrap();
    assert_eq!(def.tls.mode, crate::tls::Mode::Auto);
    assert!(def.tls.ca.is_empty());
    assert_eq!(def.tls.server_name, None);

    for mode in [
        "",
        "auto",
        "disabled",
        "off",
        "false",
        "0",
        "required",
        "insecure",
        "verify-ca",
        "verify_ca",
        "verify-full",
        "verify_full",
        "verify",
        "on",
        "true",
        "1",
    ] {
        assert!(
            load_tls(with(json!({}), "mode", json!(mode))).is_ok(),
            "TLS mode {mode}"
        );
    }
    let def = load_tls(json!({
        "ca": ["/tmp/orders-ca.pem", "file:///tmp/other-ca.pem"],
        "server_name": "orders.internal"
    }))
    .unwrap();
    assert_eq!(
        def.tls.ca,
        vec![
            "/tmp/orders-ca.pem".to_string(),
            "/tmp/other-ca.pem".to_string()
        ]
    );
    assert_eq!(def.tls.server_name.as_deref(), Some("orders.internal"));
}
