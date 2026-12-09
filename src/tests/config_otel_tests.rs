//! The host's side of the telemetry seam: `OTEL_CONFIG_FILE` is the switch *and* the config
//! source, and the host stores only what lazyview's `gate` says yes to.

use super::tests::cfg;

/// The same test lazyview's `config.rs` has for its own host. Unset, empty or whitespace-only is
/// off and off quietly; an existing readable regular file is on; anything else — a missing path, a
/// directory — is off with the one `WARN` naming the variable and the path, and never an error,
/// because telemetry must not be able to stop a start.
#[test]
fn otel_config_file_gates_telemetry_and_never_fails_a_start() {
    let dsn = "mysql://app@127.0.0.1:3306/shop";
    let manifest = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    // The declarative-config file this repo carries as its example is the fixture for "on": it
    // exists, it is regular and readable, and lazyview's reader (the `otel-otlp` feature) accepts
    // it, so the gate says yes and `init` is handed it. The example documents what this tool's
    // `OTEL_CONFIG_FILE` accepts, so it lives with the host's tests.
    let real = manifest.join("src/tests/testdata/otel-config.example.json");
    let with = |v: &str| cfg(&[("LAZYWF_DSN", dsn), ("OTEL_CONFIG_FILE", v)]);

    assert_eq!(
        cfg(&[("LAZYWF_DSN", dsn)]).unwrap().otel_config_file,
        None,
        "no file, no telemetry: an ambient collector changes nothing"
    );
    for v in ["", "   "] {
        assert_eq!(
            with(v).unwrap().otel_config_file,
            None,
            "{v:?} names no file, so it is off"
        );
    }
    assert_eq!(
        with(&real.display().to_string()).unwrap().otel_config_file,
        Some(real.clone()),
        "the file the operator named is the one telemetry is built from"
    );
    for (v, why) in [
        ("/definitely/not/here/lazywf-otel.json", "a missing path"),
        (manifest.to_str().unwrap(), "a directory"),
    ] {
        let c = with(v).expect("a telemetry path never fails the start");
        assert_eq!(c.otel_config_file, None, "{why} is off, not an error");
    }
}
