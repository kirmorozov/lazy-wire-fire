use super::*;
use crate::model::{RawTarget, TargetDef};

fn target(kind: &str, endpoint: &str, vars: &str) -> Arc<Target> {
    let def = TargetDef::from_row(&RawTarget {
        name: "scrub-test".into(),
        kind: Some(kind.into()),
        endpoints: Some(endpoint.into()),
        vars: Some(vars.into()),
        ..Default::default()
    })
    .unwrap();
    Target::new(
        def,
        mysql_async::Pool::new("mysql://u:p@127.0.0.1:1/x"),
        None,
    )
    .unwrap()
}

#[tokio::test]
async fn the_scrub_covers_credentials_endpoints_and_normal_text() {
    let _env = crate::secrets::ENV_LOCK.lock().await;
    std::env::set_var("LWF_SCRUB_CREDENTIAL", "credential-marker-7f3a");
    let credential = target(
        "http.bearer",
        "http://127.0.0.1:1",
        r#"{"token":"env://LWF_SCRUB_CREDENTIAL"}"#,
    );
    let normal = "status 400: ordinary cause";
    assert_eq!(credential.scrub(normal), normal);

    let masked = credential.scrub("status 400: credential-marker-7f3a; ordinary cause");
    assert!(!masked.contains("credential-marker-7f3a"), "{masked}");
    assert!(masked.contains("***"), "{masked}");
    assert!(masked.contains("ordinary cause"), "{masked}");

    // A short value is not a useful redaction key: it must not shred an ordinary message.
    std::env::set_var("LWF_SCRUB_CREDENTIAL", "abc");
    assert_eq!(credential.scrub("ordinary abc cause"), "ordinary abc cause");

    std::env::set_var(
        "LWF_SCRUB_ENDPOINT",
        "http://127.0.0.1:1/hooks/path-marker-91c?token=query-marker-42d&other=xyz",
    );
    let endpoint = target("http", "env://LWF_SCRUB_ENDPOINT", "{}");
    let masked = endpoint.scrub(
        "status 400: http://127.0.0.1:1/hooks/path-marker-91c?token=query-marker-42d&other=xyz; path-marker-91c query-marker-42d; ordinary cause",
    );
    for marker in ["path-marker-91c", "query-marker-42d"] {
        assert!(!masked.contains(marker), "{marker} escaped: {masked}");
    }
    assert!(masked.contains("ordinary cause"), "{masked}");
    assert!(masked.contains("***"), "{masked}");
    assert_eq!(endpoint.scrub(normal), normal);
}

#[tokio::test]
async fn grpc_status_reasons_cross_the_same_scrub() {
    let _env = crate::secrets::ENV_LOCK.lock().await;
    let marker = "grpc-credential-marker-96af";
    std::env::set_var("LWF_SCRUB_GRPC_CREDENTIAL", marker);
    let t = target(
        "http.bearer",
        "http://127.0.0.1:1",
        r#"{"token":"env://LWF_SCRUB_GRPC_CREDENTIAL"}"#,
    );
    let status = tonic::Status::new(
        tonic::Code::InvalidArgument,
        format!("grpc reason: {marker}; ordinary cause"),
    );
    let e = t.scrub_error(anyhow!(status));
    let msg = format!("{e:#}");
    assert!(!msg.contains(marker), "{msg}");
    assert!(msg.contains("grpc reason"), "{msg}");
    assert!(msg.contains("ordinary cause"), "{msg}");
}

#[tokio::test]
async fn the_error_and_item_boundaries_keep_their_outcomes() {
    let _env = crate::secrets::ENV_LOCK.lock().await;
    std::env::set_var("LWF_SCRUB_CREDENTIAL", "credential-marker-7f3a");
    let t = target(
        "http.bearer",
        "http://127.0.0.1:1",
        r#"{"token":"env://LWF_SCRUB_CREDENTIAL"}"#,
    );
    let refused = t.scrub_error(rejected(
        "bad credential-marker-7f3a; ordinary cause".into(),
    ));
    assert!(is_rejected(&refused));
    assert!(!format!("{refused:#}").contains("credential-marker-7f3a"));
    assert!(format!("{refused:#}").contains("ordinary cause"));

    let transient = t.scrub_error(anyhow!("unwell credential-marker-7f3a"));
    assert!(!is_rejected(&transient));
    assert!(!format!("{transient:#}").contains("credential-marker-7f3a"));

    let items = t.scrub_items(vec![
        Item::Rejected("bad credential-marker-7f3a".into()),
        Item::Transient("try credential-marker-7f3a later".into()),
        Item::Ok,
    ]);
    assert!(matches!(&items[0], Item::Rejected(text) if !text.contains("credential-marker-7f3a")));
    assert!(matches!(&items[1], Item::Transient(text) if !text.contains("credential-marker-7f3a")));
    assert!(matches!(items[2], Item::Ok));
}
