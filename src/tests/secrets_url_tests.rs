//! The grammar of a setup reference: the two URL forms the scheme registry serves, what it
//! refuses and what each refusal says. `secrets::parse` is the one place that reads a reference,
//! so this is where a new backend's spelling would have to be added to.

use super::*;
use crate::log_capture::{self, LogBuffer};

/// The grammar, in both directions: what parses to what, and what is refused.
#[test]
fn the_registry_parses_the_url_forms_and_refuses_the_rest() {
    let dir = "/run/secrets";
    assert_eq!(
        parse("env://HUB_TOKEN").unwrap(),
        Some(Reference::Env {
            name: "HUB_TOKEN".into()
        })
    );
    assert_eq!(
        parse(&format!("file://{dir}/pw")).unwrap(),
        Some(Reference::File {
            path: format!("{dir}/pw")
        })
    );
    // RFC 8089: the authority is empty, or `localhost`; the two name the same file.
    assert_eq!(
        parse(&format!("file://localhost{dir}/pw")).unwrap(),
        parse(&format!("file://{dir}/pw")).unwrap()
    );
    assert_eq!(
        parse("file://LOCALHOST/a/b").unwrap(),
        Some(Reference::File {
            path: "/a/b".into()
        })
    );
    // The three slashes of the empty authority: the path keeps every slash it was given,
    // including an empty first segment beyond the root.
    assert_eq!(
        parse("file:///a//b").unwrap(),
        Some(Reference::File {
            path: "/a//b".into()
        })
    );
    // A name or a path may hold almost any other byte: there is no escape to decode.
    assert_eq!(
        parse("file:///a b/c%d#e").unwrap(),
        Some(Reference::File {
            path: "/a b/c%d#e".into()
        })
    );
    // A literal is a literal, whatever it looks like.
    for literal in [
        "",
        "plain",
        "https://hooks.example/x",
        "redis://h:6379/5",
        "envx://NAME",
        "ENV://NAME",
        "FILE:///a",
        "env",
        "file",
        "://x",
        "a://b://c",
        "mysql-bin.000003:4",
    ] {
        assert_eq!(parse(literal).unwrap(), None, "{literal}");
        assert!(!is_reference(literal), "{literal}");
    }
}

#[test]
fn a_malformed_reference_is_refused_naming_the_spelling_to_write() {
    let cases: &[(&str, &str)] = &[
        ("env://", "names no variable"),
        ("env://A/B", "holds no path"),
        ("env://a:b", "holds no port"),
        ("env://u@a", "holds no userinfo"),
        ("env://a?x", "holds no query"),
        ("env://a#x", "holds no fragment"),
        ("file://", "names no file"),
        ("file://host/x", "names no host"),
        ("file://./x", "names no host"),
        ("file://127.0.0.1/x", "names no host"),
        ("file://localhost", "names no file"),
        ("file://localhostrel/x", "names no host"),
    ];
    for (v, why) in cases {
        let e = parse(v)
            .err()
            .unwrap_or_else(|| panic!("`{v}` parsed: it must not"));
        assert!(
            e.to_string().contains(why),
            "`{v}`: {e} does not say {why:?}"
        );
    }
    // A broken reference is still a reference: a check that takes only a reference must send
    // it here to be reported, not read it as an address.
    assert!(is_reference("file://host/x"));
    assert!(is_reference("env://"));
}

#[test]
fn the_removed_forms_are_refused_naming_the_new_spelling() {
    for (old, new) in [
        ("env:HUB_TOKEN", "env://HUB_TOKEN"),
        ("env:/weird name", "env:///weird name"),
        ("file:/run/secrets/pw", "file:///run/secrets/pw"),
        ("file:relative/pw", "file:///relative/pw"),
        ("file:", "file:///"),
        ("env:", "env://NAME"),
    ] {
        assert_eq!(removed_form(old).as_deref(), Some(new), "{old}");
        assert!(is_reference(old), "{old}");
        let e = parse(old).err().unwrap_or_else(|| panic!("`{old}` parsed"));
        assert_eq!(
            e.to_string(),
            format!("`{old}` is the old form; write `{new}`"),
            "{old}"
        );
    }
    // The forms that stay, and are not reported as removed.
    for v in ["env://A", "file:///a", "envx://a", "https://a", "plain"] {
        assert_eq!(removed_form(v), None, "{v}");
    }
}

#[test]
fn a_literal_in_a_reference_field_is_refused_naming_the_schemes() {
    let e = not_reference("`vars.token`", "hunter2").to_string();
    assert!(
        e.contains("vars.token") && e.contains("never a literal"),
        "{e}"
    );
    assert!(!e.contains("no scheme"), "{e}");
    // A typo of a scheme says the scheme, which is the mistake.
    let e = not_reference("`vars.token`", "envx://NAME").to_string();
    assert!(e.contains("envx") && e.contains("env://NAME"), "{e}");
    let e = resolve_reference("vars.password", "hunter2")
        .err()
        .unwrap()
        .to_string();
    assert!(e.contains("vars.password"), "{e}");
}

#[test]
fn url_literal_errors_and_load_warns_do_not_echo_credentials() {
    let cases = [
        (
            "https://LWF-URL-USER-8a1:LWF-URL-PASSWORD-8b2@example.test/",
            &["LWF-URL-USER-8a1", "LWF-URL-PASSWORD-8b2"][..],
        ),
        (
            "https://user%3ALWF-URL-ENCODED-8c3%3Apw@example.test/",
            &["LWF-URL-ENCODED-8c3"][..],
        ),
        (
            "https://example.test/?password=LWF-URL-QUERY-8d4",
            &["LWF-URL-QUERY-8d4"][..],
        ),
    ];
    for (value, markers) in cases {
        let out = LogBuffer::default();
        let sub = tracing_subscriber::fmt()
            .with_writer(out.clone())
            .with_ansi(false)
            .with_max_level(tracing::Level::WARN)
            .finish();
        let error = log_capture::with_default(sub, || {
            let error = not_reference("`vars.token`", value).to_string();
            tracing::warn!(target = "orders", "invalid target: {error}");
            error
        });
        let logged = out.text();
        for text in [&error, &logged] {
            for &marker in markers {
                assert!(!text.contains(marker), "credential in {text:?}");
            }
            assert!(text.contains("vars.token"), "field missing from {text:?}");
            assert!(text.contains("https"), "scheme missing from {text:?}");
        }
        assert!(logged.contains("invalid target"), "{logged}");
    }
}

#[test]
fn only_a_file_reference_carries_bytes() {
    let e = read_bytes("vars.descriptor_set", "env://DS")
        .err()
        .unwrap()
        .to_string();
    assert!(
        e.contains("vars.descriptor_set") && e.contains("file://"),
        "{e}"
    );
    let e = read_bytes("vars.descriptor_set", "desc.set")
        .err()
        .unwrap()
        .to_string();
    assert!(e.contains("vars.descriptor_set"), "{e}");
}
