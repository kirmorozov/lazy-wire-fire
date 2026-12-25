use super::*;
use crate::log_capture;

/// A `MakeWriter` into a shared buffer, for reading back what a subscriber wrote.
#[derive(Clone, Default)]
struct Captured(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Captured {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Captured {
    type Writer = Captured;
    fn make_writer(&'a self) -> Captured {
        self.clone()
    }
}

/// The lines `config_region` wrote under a WARN-only subscriber while answering for `profile`.
fn warned(text: &str, profile: &str) -> String {
    let out = Captured::default();
    let sub = tracing_subscriber::fmt()
        .with_writer(out.clone())
        .with_max_level(tracing::Level::WARN)
        .with_ansi(false)
        .finish();
    log_capture::with_default(sub, || config_region(text, profile));
    let logged = String::from_utf8(out.0.lock().unwrap().clone()).unwrap();
    logged
}

#[test]
fn a_first_registration_on_another_thread_does_not_hide_the_capture() {
    use std::sync::{Arc, Barrier};

    let text = "[default]\nregion = us-east-1\n\n[profile default]\nregion = us-east-2\n";
    let installed = Arc::new(Barrier::new(2));
    let registered = Arc::new(Barrier::new(2));
    let other_installed = Arc::clone(&installed);
    let other_registered = Arc::clone(&registered);
    let other_text = text.to_string();
    let other = std::thread::spawn(move || {
        other_installed.wait();
        config_region(&other_text, "default");
        other_registered.wait();
    });

    let out = Captured::default();
    let sub = tracing_subscriber::fmt()
        .with_writer(out.clone())
        .with_max_level(tracing::Level::WARN)
        .with_ansi(false)
        .finish();
    log_capture::with_default(sub, || {
        installed.wait();
        registered.wait();
        config_region(text, "default");
    });
    other.join().unwrap();
    let logged = String::from_utf8(out.0.lock().unwrap().clone()).unwrap();
    assert_eq!(
        logged.matches("profile `[default]` ignored").count(),
        1,
        "{logged}"
    );
}

/// The acceptance case for the bug: the one spelling of the default profile this parser used to
/// refuse, which the user's other AWS tooling reads while `resolve_region` answered "no AWS
/// region" over it. The environment-guarded provider suite runs the same assertion in
/// `the_bracketed_profile_default_spelling_of_the_default_profile_is_read_too` at
/// `src/tests/aws_provider_tests.rs`, un-ignored by this fix.
#[test]
fn the_prefixed_spelling_of_the_default_profile_is_read() {
    assert_eq!(
        config_region("[profile default]\nregion = us-east-2\n", "default"),
        Some("us-east-2".into()),
        "`[profile default]` is the profile `default` to aws-config, so it has to be one to us too"
    );
}

#[test]
fn the_plain_default_section_still_answers_its_region() {
    assert_eq!(
        config_region("[default]\nregion = us-east-1\n", "default"),
        Some("us-east-1".into())
    );
    // And nothing else in the file is asked for on its behalf.
    assert_eq!(
        config_region("[profile other]\nregion = eu-west-1\n", "default"),
        None
    );
}

/// Both spellings in one file is the case Q-11 rules on. The SDK drops `[default]` once
/// `[profile default]` exists (`normalize.rs:126-138`), so the prefixed region wins whichever of
/// the two the file prints first: priority, not first-wins.
#[test]
fn the_prefixed_default_beats_a_plain_default_written_before_it() {
    let text = "[default]\nregion = us-east-1\n\n[profile default]\nregion = us-east-2\n";
    assert_eq!(
        config_region(text, "default"),
        Some("us-east-2".into()),
        "the unprefixed section loses to the prefixed one, not to whoever is read first"
    );
}

#[test]
fn the_prefixed_default_beats_a_plain_default_written_after_it() {
    let text = "[profile default]\nregion = us-east-2\n\n[default]\nregion = us-east-1\n";
    assert_eq!(
        config_region(text, "default"),
        Some("us-east-2".into()),
        "the order of the two sections does not decide which one wins"
    );
}

/// The prefixed section replaces the plain one, it does not complete it: a `region` left under
/// `[default]` is not read once the file also opens `[profile default]`, because the SDK drops
/// the unprefixed section as a whole rather than merging the two.
#[test]
fn a_plain_default_region_is_not_read_once_the_prefixed_section_exists() {
    let text = "[default]\nregion = us-east-1\n\n[profile default]\noutput = json\n";
    assert_eq!(config_region(text, "default"), None);
}

/// The other half of the change: everything that is not `default` is exactly as it was. A named
/// profile is still only its prefixed spelling, so a header in the old default style stays inert.
#[test]
fn a_named_profile_still_needs_its_prefix() {
    assert_eq!(
        config_region("[work]\nregion = eu-central-1\n", "work"),
        None
    );
    assert_eq!(
        config_region("[profile work]\nregion = eu-central-1\n", "work"),
        Some("eu-central-1".into())
    );
    // Accepting `[default]` and `[profile default]` for one name did not make a plain
    // `[default]` answer for a named profile.
    assert_eq!(
        config_region("[default]\nregion = us-east-1\n", "work"),
        None,
        "the two accepted spellings belong to `default` alone"
    );
}

/// A blank or commented-out `region` under the prefixed default is nothing to give, exactly as
/// it already was under `[default]`.
#[test]
fn an_empty_region_under_the_prefixed_default_is_not_a_region() {
    assert_eq!(
        config_region("[profile default]\nregion =\n", "default"),
        None
    );
    assert_eq!(
        config_region(
            "[profile default]\n# region = eu-west-1\nregion =   \n",
            "default"
        ),
        None
    );
}

/// A commented-out section header is not a section. `has_section` drops `#` lines for the same
/// reason `region_of` skips them, so a commented `[profile default]` cannot become the prefixed
/// section that suppresses the live `[default]` sitting under it. The two helpers are separate
/// walks of the same text, which is exactly where an asymmetry would live: this is the witness
/// that they agree, rather than a reading of them.
#[test]
fn a_hash_commented_profile_default_header_does_not_suppress_the_plain_default() {
    let text = "# [profile default]\nregion = us-east-2\n\n[default]\nregion = us-east-1\n";
    assert_eq!(
        config_region(text, "default"),
        Some("us-east-1".into()),
        "a `#` comment is not a section header, so nothing suppresses `[default]`"
    );
}

/// The `;` comment character is the other spelling of the same rule, and the other one `has_section`
/// has to filter.
#[test]
fn a_semicolon_commented_profile_default_header_does_not_suppress_the_plain_default() {
    let text = "; [profile default]\nregion = us-east-2\n\n[default]\nregion = us-east-1\n";
    assert_eq!(
        config_region(text, "default"),
        Some("us-east-1".into()),
        "a `;` comment is not a section header either"
    );
}

/// One `profile` word is stripped and not two (`normalize.rs:33-40` splits the header once on
/// whitespace), so `[profile profile default]` is the profile `profile default`: it is neither
/// read for `default` nor does it count as the prefixed section that suppresses `[default]`.
#[test]
fn a_profile_named_like_a_prefix_does_not_become_the_default() {
    let text = "[profile profile default]\nregion = sa-east-1\n";
    assert_eq!(config_region(text, "default"), None);
    assert_eq!(
        config_region(text, "profile default"),
        Some("sa-east-1".into()),
        "it is a profile of its own, under the name the file gives it"
    );
}

#[test]
fn a_profile_named_like_a_prefix_does_not_hide_the_plain_default() {
    let text = "[profile profile default]\nregion = sa-east-1\n\n[default]\nregion = us-east-1\n";
    assert_eq!(config_region(text, "default"), Some("us-east-1".into()));
}

/// A file carrying both spellings says so once, in the sentence
/// `aws-runtime-1.10.4/src/env_config/normalize.rs:136` writes when it drops `[default]` for
/// the prefixed section that beats it — the user whose region then comes only from
/// `[profile default]` is reading a file two AWS tools would have warned about. One line per
/// file read (`resolve_region` parses the text once), not one per line of the section.
#[test]
fn a_file_with_both_default_spellings_warns_once() {
    let text = "[default]\nregion = us-east-1\n\n[profile default]\nregion = us-east-2\n";
    let logged = warned(text, "default");
    assert_eq!(
        logged
            .matches(
                "profile `[default]` ignored because `[profile default]` was found which takes priority; remove `[default]` or move its settings into `[profile default]`"
            )
            .count(),
        1,
        "exactly one warn for the ambiguity: {logged}"
    );
}

/// The warn belongs to the file, not to the profile being asked about: asking for `work` over a
/// file whose two default sections collide still says so, as the SDK's whole-file normalize does.
#[test]
fn the_warn_names_the_file_even_when_another_profile_is_asked() {
    let text = "[default]\nregion = us-east-1\n\n[profile default]\nregion = us-east-2\n\n[profile work]\nregion = eu-central-1\n";
    let logged = warned(text, "work");
    assert_eq!(
        logged
            .matches(
                "profile `[default]` ignored because `[profile default]` was found which takes priority; remove `[default]` or move its settings into `[profile default]`"
            )
            .count(),
        1,
        "the ambiguity is in the file, whichever profile is being read: {logged}"
    );
}

/// Nothing to warn about when one spelling or none: a plain `[default]`, a prefixed one, or a
/// file with neither stays silent — the warn fires on the collision, not on either spelling.
#[test]
fn a_file_with_one_default_spelling_warns_nothing() {
    for text in [
        "[default]\nregion = us-east-1\n",
        "[profile default]\nregion = us-east-2\n",
        "[profile work]\nregion = eu-central-1\n",
        "",
    ] {
        let logged = warned(text, "default");
        assert!(
            logged.is_empty(),
            "no collision to warn about in {text:?}: {logged}"
        );
    }
}
