//! The instance's ONE consumed GTID set: what may join it, and what the saved cursor may carry.
//!
//! The set is what lets a resume survive the source's identity changing (a promoted replica, a
//! restored backup), and a set that claims a transaction the instance never read is a **silent
//! wrong resume** — the one outcome the resume bar forbids. So every rule below is a refusal
//! dressed as a test: a number joins only at a commit, an XA body's number only at its
//! resolution, a seeded set only once the stream has proved it read the seed, and a save carries
//! the set only when it is the set of the very position it writes.
//!
//! Pure functions only (`Consumed`, [`adopt_decision`], [`Engine::consumed_status`]): no server,
//! no connection. The e2e pair in `tests/e2e.rs` is what asks the live servers the same questions.

use super::*;

/// A source id of the shape MySQL writes in a GTID.
const A: &str = "aaaaaaaa-1111-2222-3333-444444444444";
/// A second source id: the set is the instance's, so it carries both.
const B: &str = "bbbbbbbb-1111-2222-3333-444444444444";

fn pos_at(file: &str, pos: u64) -> Position {
    Position {
        file: file.to_string(),
        pos,
    }
}

/// What a server answers about itself (`binlog::gtid_state`). Field-by-field, because a resume
/// must be able to refuse on one answer alone.
fn state(
    mode: Option<&str>,
    executed: Option<&str>,
    purged: Option<&str>,
    binlog: Option<&str>,
) -> source::GtidState {
    source::GtidState {
        mode: mode.map(str::to_string),
        executed: executed.map(str::to_string),
        purged: purged.map(str::to_string),
        binlog_state: binlog.map(str::to_string),
    }
}

/// The MySQL answer of a server that has run GTIDs all its life and holds everything it wrote.
fn mysql_on(executed: &str) -> source::GtidState {
    state(Some("ON"), Some(executed), Some(""), None)
}

fn consumed(flavor: Flavor) -> Consumed {
    let mut c = Consumed::new(flavor);
    // A cursor that brought a set: proven by the run that saved it, so the seed gate is out of
    // the way of the tests about what may JOIN the set.
    c.seed(
        None,
        None,
        pos_at("binlog.000001", 4),
        &pos_at("binlog.000001", 4),
    );
    c
}

// ---- what joins the set ---------------------------------------------------------------------

/// The set is the instance's, not a rule's and not a target's: transactions of two source ids,
/// interleaved with repeats, come out as the flavor's canonical disjoint intervals. A per-rule
/// set could not say that — it would be a position, wearing a set's clothes.
#[test]
fn the_set_is_the_whole_instances_transactions() {
    let mut c = consumed(Flavor::MySql);
    c.commit_txn(&Some(format!("{A}:1")));
    c.commit_txn(&Some(format!("{A}:2")));
    c.commit_txn(&Some(format!("{A}:2"))); // a re-read of the same number adds nothing
    c.commit_txn(&Some(format!("{B}:5")));
    c.commit_txn(&Some(format!("{A}:3")));
    assert_eq!(
        c.text().unwrap(),
        format!("{A}:1-3,{B}:5"),
        "one set for the instance, rendered in the flavor's own grammar"
    );
}

/// A transaction with no number — a source with GTIDs off, or an event outside any GTID group —
/// leaves the set exactly as it was, so the cursor keeps the position it had and the file/pos and
/// identity rules answer alone.
#[test]
fn a_transaction_with_no_number_adds_nothing() {
    let mut c = consumed(Flavor::MySql);
    c.commit_txn(&Some(format!("{A}:1")));
    let before = c.text();
    c.commit_txn(&None);
    assert_eq!(c.text(), before, "a numberless transaction claims nothing");
}

/// MariaDB spells its numbers `domain-server-seq` and its set is the same shape underneath: the
/// engine's merge, comparison and save need no flavor branch of their own.
#[test]
fn mariadb_numbers_join_the_same_set() {
    let mut c = consumed(Flavor::MariaDb);
    c.commit_txn(&Some("0-42-1".to_string()));
    c.commit_txn(&Some("0-42-2".to_string()));
    c.commit_txn(&Some("1-42-7".to_string()));
    c.commit_txn(&Some("nonsense".to_string()));
    assert_eq!(c.text().unwrap(), "0-42-1-2,1-42-7-7");
}

// ---- XA: the body's number joins at the resolution, both ways --------------------------------

/// An `XA PREPARE` leaves the body's number HELD, not consumed: until the transaction is
/// resolved the instance does not know whether that number will exist at all, and a set that
/// claimed it would let a resume skip a transaction the rules never saw.
#[test]
fn a_prepared_body_holds_its_number_out_of_the_set() {
    let mut c = consumed(Flavor::MySql);
    let mut held = None;
    c.prepare_body(Some(format!("{A}:9")), &mut held);
    assert_eq!(held, Some(format!("{A}:9")));
    assert_eq!(c.text(), None, "the body is prepared, not committed");
}

/// The owner ruling and lazyview's `a0823f3`: an `XA COMMIT`'s own number AND the prepared body's
/// number both join the set. The commit arrives as an ordinary transaction of its own, so the two
/// come in by different doors — `end_txn` for the commit, [`Consumed::resolve_body`] for the body.
#[test]
fn an_xa_commit_claims_its_body_and_itself() {
    let mut c = consumed(Flavor::MySql);
    let mut held = None;
    c.prepare_body(Some(format!("{A}:9")), &mut held);
    c.commit_txn(&Some(format!("{A}:10"))); // the XA COMMIT's own number
    c.resolve_body(held.take());
    assert_eq!(
        c.text().unwrap(),
        format!("{A}:9-10"),
        "both numbers: the body's and the resolving commit's"
    );
}

/// An `XA ROLLBACK` claims the body's number too (lazyview a0823f3). Dropping it would leave the
/// set under-claiming a transaction the server binned, and a re-read prepare would then hold every
/// later save back as an open XA transaction forever.
#[test]
fn an_xa_rollback_claims_its_body_too() {
    let mut c = consumed(Flavor::MySql);
    let mut held = None;
    c.prepare_body(Some(format!("{A}:4")), &mut held);
    c.resolve_body(held.take());
    assert_eq!(
        c.text().unwrap(),
        format!("{A}:4"),
        "a rolled-back body was still a transaction the stream read"
    );
}

/// A second `prepare_body` for a body already held (a re-read prepare, a duplicated event) keeps
/// the first number: the parked value is the body the instance is waiting on, not the last thing
/// that arrived.
#[test]
fn a_second_prepare_does_not_replace_the_held_number() {
    let mut c = consumed(Flavor::MySql);
    let mut held = None;
    c.prepare_body(Some(format!("{A}:1")), &mut held);
    c.prepare_body(Some(format!("{A}:2")), &mut held);
    assert_eq!(held, Some(format!("{A}:1")));
}

/// An `XA COMMIT` of a transaction prepared before the start position: the body's number is one
/// the instance can never name, so the set is not a set another server's state could be matched
/// against — and it stays unusable for the WHOLE run, not only until the next commit. The node
/// still works, and every later resume is the file/pos one it always was.
#[test]
fn an_unread_xa_commit_refuses_the_set_for_the_run() {
    let mut c = consumed(Flavor::MySql);
    c.commit_txn(&Some(format!("{A}:1")));
    assert!(c.text().is_some());
    c.xa_gap = true;
    assert_eq!(c.text(), None, "the set is not fully known: save no set");
    // And a later transaction, and a save that reached the seed's mark, do not undo it.
    c.commit_txn(&Some(format!("{A}:2")));
    c.note_saved(&pos_at("binlog.000001", 900));
    assert_eq!(c.text(), None, "the refusal stands for the run");
    assert_eq!(c.text_for_save(&pos_at("binlog.000001", 900), true), None);
}

// ---- the seed discipline ---------------------------------------------------------------------

/// A run that seeds from the server's own state may not claim that state until its stream has
/// READ it: the set is held back until a save reaches the position read with it. Before that the
/// cursor is NULL, which is exactly what these builds did before the set existed.
#[test]
fn a_seeded_set_is_held_until_the_stream_has_read_it() {
    let mut c = Consumed::new(Flavor::MySql);
    c.seed(
        None,
        Some(format!("{A}:1-5")),
        pos_at("binlog.000001", 500),
        &pos_at("binlog.000001", 100),
    );
    assert_eq!(c.text(), None, "the stream has not read the seed yet");
    c.note_saved(&pos_at("binlog.000001", 400));
    assert_eq!(c.text(), None, "400 < 500: still not proven");
    c.note_saved(&pos_at("binlog.000001", 500));
    assert_eq!(
        c.text().unwrap(),
        format!("{A}:1-5"),
        "the stream consumed through the mark: the seed is the instance's now"
    );
}

/// A start ABOVE the seed point is a start this server never wrote: the run began above
/// transactions it never read, and no later answer says where it began. The set is refused for the
/// WHOLE run — a set that under-claims is worse than no set, because a dump anchored on it skips
/// work. Only the next restart can resume by GTID.
#[test]
fn a_start_above_the_seed_point_carries_no_set_for_its_whole_run() {
    let mut c = Consumed::new(Flavor::MySql);
    c.seed(
        None,
        Some(format!("{A}:1-5")),
        pos_at("binlog.000001", 500),
        &pos_at("binlog.000002", 100),
    );
    assert_eq!(c.text(), None);
    // Past the mark, with new transactions of its own: still nothing.
    c.note_saved(&pos_at("binlog.000002", 900));
    c.commit_txn(&Some(format!("{A}:6")));
    assert_eq!(c.text(), None, "unproven stands for the run");
    assert_eq!(c.text_for_save(&pos_at("binlog.000002", 900), true), None);
}

/// A source that runs no GTIDs at all (the empty state) seeds nothing and says nothing: the set
/// stays empty, the cursor stays NULL, and no gate ever fires.
#[test]
fn a_source_with_no_gtids_seeds_nothing() {
    for empty in [None, Some("".to_string()), Some("   ".to_string())] {
        let mut c = Consumed::new(Flavor::MySql);
        c.seed(
            None,
            empty,
            pos_at("binlog.000001", 500),
            &pos_at("binlog.000001", 100),
        );
        assert_eq!(c.text(), None, "no state, no set");
        c.note_saved(&pos_at("binlog.000001", 900));
        assert_eq!(c.text(), None, "and no mark to wait for either");
    }
}

/// A set a saved cursor brought is already proven — the run that wrote it proved it — so it is
/// carried from the first save, and a new commit joins it rather than replacing it.
#[test]
fn a_cursor_brought_set_is_carried_from_the_first_save() {
    let mut c = Consumed::new(Flavor::MySql);
    c.seed(
        Some(format!("{A}:1-3")),
        Some(format!("{A}:1-9")),
        pos_at("binlog.000001", 500),
        &pos_at("binlog.000001", 100),
    );
    assert_eq!(
        c.text().unwrap(),
        format!("{A}:1-3"),
        "the saved set, not the server's larger one"
    );
    c.commit_txn(&Some(format!("{A}:4")));
    assert_eq!(c.text().unwrap(), format!("{A}:1-4"), "and it grows");
}

/// The gate a save passes on its way to the row: the set is the set of THIS position or it is
/// worth nothing, so `exact` — the caller's `resume position == settled and no transaction half
/// read` — decides. The seed's mark still advances when the save is refused: the save was attempted.
#[test]
fn a_save_carries_the_set_only_for_its_own_position() {
    let mut c = consumed(Flavor::MySql);
    c.commit_txn(&Some(format!("{A}:1")));
    let at = pos_at("binlog.000001", 77);
    assert_eq!(c.text_for_save(&at, false), None, "something is behind it");
    assert_eq!(c.text_for_save(&at, true), Some(format!("{A}:1")));
}

/// The stored form is the flavor's cursor text with the set in its bracket, so the row carries
/// position and set together and a later boot reads both back through the flavor's own parser:
/// `resume_by_gtid` asks `parse_cursor` and nothing else.
#[test]
fn the_stored_form_round_trips_through_the_flavors_parser() {
    let mut c = consumed(Flavor::MySql);
    // A stream GTID is one number (`uuid:gno`): three transactions, and the set renders them as
    // the one interval the flavor's own text uses.
    for n in 1..=3 {
        c.commit_txn(&Some(format!("{A}:{n}")));
    }
    let set = c
        .text_for_save(&pos_at("binlog.000007", 4_000), true)
        .unwrap();
    let text = source::Cursor::from_parts(Flavor::MySql, "binlog.000007".into(), 4_000)
        .with_gtid(Some(set))
        .to_string();
    let back = Flavor::MySql
        .parse_cursor(&text)
        .expect("the text parses back");
    assert_eq!(back.to_position(), pos_at("binlog.000007", 4_000));
    assert_eq!(back.gtid(), Some(format!("{A}:1-3").as_str()));

    let mset = {
        let mut m = consumed(Flavor::MariaDb);
        m.commit_txn(&Some("0-42-9".to_string()));
        m.text_for_save(&pos_at("mariadb-bin.000003", 210), true)
            .unwrap()
    };
    let mtext = source::Cursor::from_parts(Flavor::MariaDb, "mariadb-bin.000003".into(), 210)
        .with_gtid(Some(mset))
        .to_string();
    let mback = Flavor::MariaDb
        .parse_cursor(&mtext)
        .expect("the MariaDB text parses back");
    assert_eq!(mback.gtid(), Some("0-42-9-9"));
}

// ---- the resume decision ----------------------------------------------------------------------

/// The number 0 — what `SET @@GTID_NEXT = 'uuid:0'` assigns — names no transaction, so a set of
/// nothing but that is no set: a cursor carrying `uuid:0` anchors no dump, and
/// [`lazyview::source::mysql::dump_sids`] refuses to put it on the wire. The save refuses it too, so
/// the row never holds a set the next boot could only fail to open a dump with.
#[test]
fn a_number_that_is_not_a_transaction_makes_no_set() {
    let mut c = consumed(Flavor::MySql);
    c.commit_txn(&Some(format!("{A}:0")));
    assert_eq!(c.text(), None, "uuid:0 names no transaction");
    assert_eq!(c.text_for_save(&pos_at("binlog.000001", 9), true), None);
}

/// The whole point, stated as the one case that resumes: another server's own words say it holds
/// every transaction the instance consumed, it has purged nothing the instance never consumed, and
/// GTIDs were on while it did it.
#[test]
fn a_covered_server_resumes_and_the_set_comes_back_unchanged() {
    let set = format!("{A}:1-5");
    match adopt_decision(Flavor::MySql, &set, &mysql_on(&format!("{A}:1-9"))) {
        Adopt::Resume(s) => assert_eq!(s, set, "the dump opens on exactly the saved set"),
        Adopt::Rebuild(why) => panic!("a covered server must resume, not rebuild: {why}"),
    }
}

/// A server that has NOT executed one of the consumed transactions cannot answer for it: today's
/// rebuild, with the reason in the line the operator reads.
#[test]
fn a_server_missing_a_consumed_transaction_rebuilds() {
    let d = adopt_decision(
        Flavor::MySql,
        &format!("{A}:1-9"),
        &mysql_on(&format!("{A}:1-5")),
    );
    match d {
        Adopt::Rebuild(why) => assert!(
            why.contains(&format!("{A}:6-9")),
            "the reason must name what is missing: {why}"
        ),
        Adopt::Resume(s) => panic!("resumed on a server missing {A}:6-9 ({s})"),
    }
}

/// A whole source id the set names and this server has never heard of — a promoted replica whose
/// writer had a different uuid and a history this node never replicated — is the same refusal.
#[test]
fn a_server_missing_a_whole_source_id_rebuilds() {
    let d = adopt_decision(
        Flavor::MySql,
        &format!("{B}:1-3"),
        &mysql_on(&format!("{A}:1-9")),
    );
    match d {
        Adopt::Rebuild(why) => assert!(why.contains(B), "the reason names the source id: {why}"),
        Adopt::Resume(_) => panic!("resumed on a server that never had {B}"),
    }
}

/// `gtid_mode` is what makes `@@GLOBAL.gtid_executed` mean anything: an `OFF` server reports an
/// empty executed set, an empty set covers every saved set, and the resume would be accepted on
/// evidence the server never gave. `ON_PERMISSIVE` and `OFF_PERMISSIVE` are mid-transition and say
/// nothing about what will be there next boot either.
#[test]
fn a_server_whose_gtids_are_not_on_rebuilds() {
    for mode in ["OFF", "OFF_PERMISSIVE", "ON_PERMISSIVE", "", "on "] {
        let st = state(Some(mode), Some(&format!("{A}:1-9")), Some(""), None);
        match adopt_decision(Flavor::MySql, &format!("{A}:1-5"), &st) {
            Adopt::Rebuild(why) => assert!(
                why.contains("gtid_mode"),
                "the reason names gtid_mode for {mode:?}: {why}"
            ),
            Adopt::Resume(s) => panic!("resumed with gtid_mode={mode:?} on set {s}"),
        }
    }
    // `ON` is the only answer that means the executed set is the server's own history.
    assert!(matches!(
        adopt_decision(
            Flavor::MySql,
            &format!("{A}:1-5"),
            &state(Some("ON"), Some(&format!("{A}:1-5")), Some(""), None)
        ),
        Adopt::Resume(_)
    ));
}

/// A server that reports no executed GTIDs at all cannot be the one that ran this instance's
/// transactions — regardless of what the saved set claims. (An empty `gtid_executed` is also what
/// a `gtid_mode=ON` server that has never written says; then the saved set names transactions it
/// never had, so the answer is the same refusal.)
#[test]
fn a_server_that_reports_no_executed_gtids_rebuilds() {
    for empty in [None, Some("")] {
        let st = state(Some("ON"), empty, Some(""), None);
        match adopt_decision(Flavor::MySql, &format!("{A}:1-5"), &st) {
            Adopt::Rebuild(why) => assert!(!why.is_empty()),
            Adopt::Resume(s) => panic!("resumed on an empty executed set ({s})"),
        }
    }
}

/// Purged-ahead: the server holds everything consumed AND has thrown away older transactions the
/// instance never consumed. The dump would die mid-stream asking for them, so the start is refused
/// where the answer is a rebuild with a WARN instead of a reconnect loop.
#[test]
fn a_server_purged_behind_the_consumed_set_rebuilds() {
    let st = state(
        Some("ON"),
        Some(&format!("{A}:1-9")),
        Some(&format!("{A}:1-2")),
        None,
    );
    match adopt_decision(Flavor::MySql, &format!("{A}:3-9"), &st) {
        Adopt::Rebuild(why) => assert!(
            why.contains(&format!("{A}:1-2")),
            "the reason names the purged transactions: {why}"
        ),
        Adopt::Resume(s) => panic!("opened a dump on a binlog that begins after the set ({s})"),
    }
    // Purged ⊆ consumed is the normal history of a long-running source: everything purged was
    // consumed, so nothing is missing and the resume stands.
    let ok = state(
        Some("ON"),
        Some(&format!("{A}:1-9")),
        Some(&format!("{A}:1-3")),
        None,
    );
    assert!(matches!(
        adopt_decision(Flavor::MySql, &format!("{A}:1-9"), &ok),
        Adopt::Resume(_)
    ));
}

/// A set that names no transaction cannot anchor a dump on any server: `connect_gtid` refuses to
/// send an empty GTID dump (to the server that means "from my oldest binlog"), so the decision
/// refuses it too rather than letting the request reach the wire.
#[test]
fn a_set_that_names_no_transaction_rebuilds() {
    for junk in ["", "   ", "not-a-set", &format!("{A}:")] {
        match adopt_decision(Flavor::MySql, junk, &mysql_on(&format!("{A}:1-9"))) {
            Adopt::Rebuild(why) => assert!(!why.is_empty(), "a reason for {junk:?}"),
            Adopt::Resume(s) => panic!("resumed on the meaningless set {s:?}"),
        }
    }
}

/// Percona is the MySQL server's code: the same questions, the same answers.
#[test]
fn percona_answers_as_mysql_does() {
    assert!(matches!(
        adopt_decision(
            Flavor::Percona,
            &format!("{A}:1-5"),
            &mysql_on(&format!("{A}:1-5"))
        ),
        Adopt::Resume(_)
    ));
    assert!(matches!(
        adopt_decision(
            Flavor::Percona,
            &format!("{A}:1-9"),
            &mysql_on(&format!("{A}:1-5"))
        ),
        Adopt::Rebuild(_)
    ));
}

/// MariaDB compares `@@GLOBAL.gtid_binlog_state` — the list a `FROM` sequence point is checked
/// against, and a superset of `gtid_binlog_pos` — and needs a `domain-server` pair for every
/// domain the set names.
#[test]
fn mariadb_resumes_on_a_state_that_covers_the_list() {
    let st = state(None, None, None, Some("0-42-1-5,1-42-3-3"));
    match adopt_decision(Flavor::MariaDb, "0-42-1-3,1-42-3-3", &st) {
        Adopt::Resume(s) => assert_eq!(s, "0-42-1-3,1-42-3-3"),
        Adopt::Rebuild(why) => panic!("a covering state must resume: {why}"),
    }
}

/// The domain this node has written and the set never named: `SET @slave_connect_state` is not a
/// filter, it is the state the dump starts AFTER, and a pair the node wrote that the state does
/// not name makes the server search for a binlog that begins that domain. Its failure is a dump
/// error, so the start is refused here — where the fallback is a file/pos resume rather than a
/// stream that dies.
#[test]
fn mariadb_refuses_a_domain_the_set_never_named() {
    let st = state(None, None, None, Some("0-42-1-5,1-99-1-2"));
    match adopt_decision(Flavor::MariaDb, "0-42-1-5", &st) {
        Adopt::Rebuild(why) => assert!(
            why.contains("1-99"),
            "the reason names the unnamed pair: {why}"
        ),
        Adopt::Resume(s) => panic!("anchored a dump on a state that cannot locate it ({s})"),
    }
}

/// The list ahead of the state (a set from a server this one never had) and an empty state are the
/// two other ways MariaDB cannot answer for the set.
#[test]
fn mariadb_refuses_a_list_its_state_does_not_include() {
    let ahead = state(None, None, None, Some("0-42-1-5"));
    assert!(matches!(
        adopt_decision(Flavor::MariaDb, "0-42-1-9", &ahead),
        Adopt::Rebuild(_)
    ));
    for empty in [None, Some("")] {
        let st = state(None, None, None, empty);
        match adopt_decision(Flavor::MariaDb, "0-42-1-5", &st) {
            Adopt::Rebuild(why) => assert!(
                why.contains("gtid_binlog_state"),
                "the reason names the variable: {why}"
            ),
            Adopt::Resume(s) => panic!("a node with no state resumed on {s}"),
        }
    }
}

// ---- /status ----------------------------------------------------------------------------------

/// `/status` shows the set the instance has consumed: whole when an operator can read it in one
/// line, and its size when a long-lived writer has fragmented it into thousands of intervals —
/// the whole text belongs in the status table's cursor column, not in a status line.
#[test]
fn status_shows_the_set_whole_when_it_is_short() {
    let set = source::parse_set(Flavor::MySql, &format!("{A}:1-3,{B}:7"));
    let text = source::render_set(Flavor::MySql, &set);
    let v = Engine::consumed_status(&set, &text);
    assert_eq!(v, json!(text), "the set itself, not a count of it");
}

#[test]
fn status_shows_the_size_when_the_set_is_too_long_to_read() {
    // A writer that has fragmented its history: many sources, many intervals each.
    let mut set = source::mysql::GtidSet::new();
    for i in 0..200u32 {
        let sid = format!("{i:08}-1111-2222-3333-444444444444");
        set.insert(sid, (1..=50).map(|n| (2 * n - 1, 2 * n - 1)).collect());
    }
    let text = source::render_set(Flavor::MySql, &set);
    assert!(
        text.len() > 2048,
        "the fixture must be past the shown bound"
    );
    let v = Engine::consumed_status(&set, &text);
    assert_eq!(v["sources"], 200);
    assert_eq!(v["intervals"], 200 * 50);
    assert_eq!(v["bytes"], text.len());
    assert!(
        v.as_str().is_none(),
        "the whole text never goes on the status line: {v}"
    );
}

/// No set yet — GTIDs off, a run above its seed point, an unread XA COMMIT: the key is present and
/// null rather than absent, so a dashboard's query does not change shape.
#[test]
fn status_shows_nothing_as_null_not_an_absent_key() {
    let v = Engine::consumed_status(&source::mysql::GtidSet::new(), "");
    // The caller decides the null (an empty set renders as nothing); what the helper must never do
    // is invent a set out of an empty one.
    assert!(v.is_null(), "nothing to show is null, never a guess: {v}");
}

// ---- no `binlog_cursor` column ----------------------------------------------------------------

/// An install whose status table has no cursor column (`model::ensure` was refused the `ALTER`,
/// which is what `docs/server-setup.md`'s grants mean) tracks and stores NOTHING: no merge, no
/// seed, no cursor offered, and `/status` shows no set. A set that cannot be saved is not a resume
/// — it is a claim that dies with the process — so the feature is off as a whole rather than
/// half-on: the one thing this must never do is let a run that stores no set still reach the GTID
/// resume, whose whole safety rests on the saved set being the set of the saved position.
#[test]
fn a_run_without_the_column_tracks_no_set_and_offers_no_cursor() {
    let mut c = Consumed::new(Flavor::MySql).with_column(false);
    // Everything that would fill the set on a normal run, including a saved cursor to seed from.
    c.seed(
        Some(format!("{A}:1-5")),
        None,
        pos_at("binlog.000001", 4),
        &pos_at("binlog.000001", 4),
    );
    c.merge(&format!("{A}:6"));
    c.commit_txn(&Some(format!("{A}:7")));
    let mut held = None;
    c.prepare_body(Some(format!("{A}:8")), &mut held);
    c.resolve_body(held);
    assert!(
        !c.seeded,
        "a run with nowhere to store a set was seeded anyway"
    );
    assert!(c.set.is_empty(), "a number joined a set nobody can save");
    assert_eq!(c.text(), None, "an unstorable set was offered for a save");
    assert_eq!(
        c.text_for_save(&pos_at("binlog.000001", 9), true),
        None,
        "an exact save offered a cursor this install has no column for"
    );
    assert_eq!(c.columns(), crate::status::Columns::Absent);
}

/// The flag cannot be undone by the order things happen in: a set tracked before the column was
/// found missing still saves and shows nothing, and an ordinary run (`ensure` found the column, the
/// common case) is unaffected by the flag existing at all.
#[test]
fn the_column_decides_whenever_it_is_asked() {
    let mut late = Consumed::new(Flavor::MySql);
    // ONE transaction: `merge` takes a committed transaction's number (`uuid:7`), not a set.
    late.merge(&format!("{A}:7"));
    assert_eq!(
        late.columns(),
        crate::status::Columns::Present,
        "the shape a normal install runs as"
    );
    let set = late.text();
    assert!(set.is_some(), "the fixture: an ordinary run keeps a set");
    let mut late = late.with_column(false);
    assert_eq!(
        late.text(),
        None,
        "a set tracked before the column was found missing still saves nothing"
    );
    assert_eq!(late.columns(), crate::status::Columns::Absent);
}
