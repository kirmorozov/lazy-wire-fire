//! The flavor-neutral side of a replication source: where it is (`Position`), what it is
//! (`Flavor`, `SourceCaps`, `ServerInfo`), what its stream yielded (`Item`, `RowsKind`) and what
//! an error from it means (`MissingBinlog`, `is_missing_binlog`, `is_access_denied`,
//! `is_duplicate_server_id`).
//!
//! These types name the source, not the wire protocol, so they live here rather than in
//! [`crate::binlog`]: the reader, the engine and the catalog all speak them, and only `binlog`
//! talks `mysql_async`. Flavor-specific code joins them in this module as it leaves `binlog`.
//!
//! Copy set: `std` + `anyhow` + `mysql_async` only, no `crate::` beyond the copy set, no
//! environment variables (a knob is a parameter the caller passes), no logging.
//!
//! Host code stays out of this directory entirely (decision D5): nothing under `src/source/` may
//! use the host's own modules (`target`, `mv`, `engine`, `meta`, `supervisor`), nor *declare* a
//! module that does — a `mod` declaration is an import too, and an embedder copying these files
//! verbatim would not compile. Host-side PostgreSQL source code lives in `pgsrc`, declared from
//! `src/lib.rs`.

/// The MySQL-family side (MySQL and Percona run the same server): preflight, the status
/// statement spelling, GTID text, transaction payloads, the QUERY/XA classifications and the
/// rows decode twin. MariaDB reaches what it shares through it, never by copy, and
/// Percona reaches all of it through `percona.rs`.
pub mod mysql;

use std::cmp::Ordering;

use mysql_async::binlog::events::{BinlogEventHeader, Event};
use mysql_async::binlog::row::BinlogRow;

pub(crate) mod maria;
pub(crate) mod percona;

/// The MariaDB anchor rule, public because it is the product's own: a run whose saved set does not
/// name every pair the node's state carries anchors on file and position, not on the set (see
/// [`maria::dump_state_covers`]). A test that has to say which anchor it expects asks here instead
/// of keeping a second copy of what `sql/sql_repl.cc`'s `contains_all_slave_gtid` does.
pub use maria::{dump_state_covers, dump_state_unnamed};

/// The binlog coordinate a stream read hands back: `pos` is the offset of the next event to read.
/// It is the *wire* shape, known inside the source layer and to whoever opens the stream; what
/// the engine and the metadata tables hold is [`Cursor`], which says nothing about files.
///
/// Embedder seam: the fields, `Ord` and `Display` are read from outside this crate.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Position {
    pub file: String,
    pub pos: u64,
}

/// `clone_from` reuses the file name's buffer: the boundaries a reader and the dedup core move
/// forward once per transaction then allocate nothing (a derived `Clone` would allocate a new
/// `String` every time).
impl Clone for Position {
    fn clone(&self) -> Self {
        Position {
            file: self.file.clone(),
            pos: self.pos,
        }
    }

    fn clone_from(&mut self, source: &Self) {
        self.file.clone_from(&source.file);
        self.pos = source.pos;
    }
}

impl PartialOrd for Position {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Position {
    fn cmp(&self, other: &Self) -> Ordering {
        // Embedder seam: the binlog-side ordering, by the MySQL-family file-sequence rule that
        // [`mysql::position_key`] owns. The generic side orders [`Cursor`]s, whose rule is the
        // flavor's.
        mysql::position_key(self).cmp(&mysql::position_key(other))
    }
}

impl std::fmt::Display for Position {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", self.file, self.pos)
    }
}

/// Where the source has got to, as everything outside the flavor modules knows it: an **opaque,
/// ordered piece of text**. The engine compares, logs and persists this; the metadata tables
/// store the [`Display`] text. What is behind it — a binlog file and offset for the MySQL family,
/// the same pair for MariaDB too (its offset restarts at every file, so its rule orders by the
/// file's place in the index as well), later an LSN or xid for PostgreSQL — is the flavor's
/// business: [`mysql::cursor_key`] and [`maria::cursor_key`] hold the ordering rules,
/// [`mysql::parse`] the spelling, and the 4-byte file-header floor that made a raw offset of a
/// fresh file meaningless (`pos.max(4)`) is [`mysql::floor_offset`]. The generic side gets
/// ordering, equality, `Display` and a parse — never a file name or an offset.
///
/// A cursor can also carry the GTID state of the source it came from ([`Cursor::gtid`]): the
/// canonical set text the flavor module has consumed, appended to the text as `[g=…]` (§ the
/// resume-by-GTID plan). It is *carried*, never ordered or compared — the ordering coordinate
/// stays `file:pos` — so the `[g=…]` part is what lets a resume request be answered on another
/// server whose `file:pos` means nothing here. It is `None` on every cursor a non-GTID source
/// produces, so the text is byte-for-byte the pre-GTID `file:pos`.
#[derive(Debug, Clone)]
pub struct Cursor {
    flavor: Flavor,
    at: Position,
    gtid: Option<String>,
}

impl Cursor {
    /// The cursor of a binlog coordinate, under `flavor`'s rules (a real file never starts
    /// before its 4-byte header).
    pub fn from_position(flavor: Flavor, at: &Position) -> Cursor {
        Cursor {
            flavor,
            at: match flavor {
                Flavor::MySql | Flavor::Percona => mysql::normalize(at),
                Flavor::MariaDb => maria::normalize(at),
            },
            gtid: None,
        }
    }

    /// The cursor of a file and offset read from the source's own words (a status variable, a
    /// row of the metadata tables).
    pub fn from_parts(flavor: Flavor, file: String, pos: u64) -> Cursor {
        Cursor::from_position(flavor, &Position { file, pos })
    }

    /// No position yet: the source was never read (an empty file is the one spelling of it).
    pub fn none(flavor: Flavor) -> Cursor {
        Cursor::from_parts(flavor, String::new(), 0)
    }

    /// Whether this is a position at all — the shape `!file.is_empty()` had before the cursor.
    pub fn is_some(&self) -> bool {
        !self.at.file.is_empty()
    }

    /// The binlog coordinate to open a stream from / to answer the server's own questions with.
    pub fn to_position(&self) -> Position {
        self.at.clone()
    }

    /// The flavor whose rules spell this cursor's text — what `binlog_cursor` is stored and read
    /// under.
    pub fn flavor(&self) -> Flavor {
        self.flavor
    }

    /// The GTID state this cursor carries, as the flavor's canonical set text (MySQL/Percona:
    /// `uuid:interval,…`; MariaDB: a `domain-server-seq` list) — the transactions the reader has
    /// consumed, which is what a resume on another server is checked against. `None` on a cursor
    /// from a source that reports no GTIDs, and on every cursor built before a GTID source put
    /// one here. Ordering and equality ignore it (see [`Cursor`]).
    pub fn gtid(&self) -> Option<&str> {
        self.gtid.as_deref()
    }

    /// The same cursor now carrying `gtid` — the set a GTID dump request starts from. Additive
    /// copy-set API (PR A); the set is the flavor's to canonicalize and the engine's to keep
    /// merged (it never reaches the per-event path, only the cursor a stream is opened from and
    /// the status row it is saved to).
    pub fn with_gtid(mut self, gtid: Option<String>) -> Cursor {
        self.gtid = gtid;
        self
    }
}

impl PartialOrd for Cursor {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Cursor {
    fn cmp(&self, other: &Self) -> Ordering {
        // One engine has one source, so the flavors match in practice; the flavor first and the
        // pair last keep `Ord` total and consistent with `Eq` when they do not.
        let key = |c: &Cursor| match c.flavor {
            Flavor::MySql | Flavor::Percona => mysql::cursor_key(&c.at),
            Flavor::MariaDb => maria::cursor_key(&c.at),
        };
        (self.flavor as u8, key(self), &self.at.file, self.at.pos).cmp(&(
            other.flavor as u8,
            key(other),
            &other.at.file,
            other.at.pos,
        ))
    }
}

impl PartialEq for Cursor {
    fn eq(&self, other: &Self) -> bool {
        self.flavor == other.flavor && self.at == other.at
    }
}

impl Eq for Cursor {}

impl std::hash::Hash for Cursor {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        (self.flavor as u8, &self.at.file, self.at.pos).hash(state);
    }
}

impl std::fmt::Display for Cursor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The text the metadata tables hold; identical in shape to the position it replaces, so
        // logs and the saved position read the same across the format bump. The optional `[g=…]`
        // part carries the GTID state where the source has it (flavor-owned grammar, parsed back
        // by the flavor's `parse`); its absence is byte-for-byte the pre-GTID text.
        match self.gtid.as_deref().filter(|g| !g.is_empty()) {
            Some(g) => write!(f, "{}:{}[g={}]", self.at.file, self.at.pos, g),
            None => write!(f, "{}:{}", self.at.file, self.at.pos),
        }
    }
}

/// Whether the source still serves `cursor` — the question `binlog_exists(file)` asked when the
/// policy was keyed on a file name. Per flavor: the MySQL family asks its own log index, MariaDB
/// reaches the same code through `mysql.rs` (never a copy). A cursor the source no longer serves
/// is a lost slot: the caller's `on_missing_binlog` policy applies to it, and
/// [`SourceCaps::cursor_purgeable`] says whether losing one this way is something the source does
/// on its own. A failed question is an error, never a `false`.
pub async fn can_resume(conn: &mut mysql_async::Conn, cursor: &Cursor) -> anyhow::Result<bool> {
    let at = cursor.to_position();
    match cursor.flavor {
        Flavor::MySql | Flavor::Percona => mysql::can_resume(conn, &at).await,
        Flavor::MariaDb => maria::can_resume(conn, &at).await,
    }
}

/// Whether the source on `conn` has executed **every** transaction named by `saved`'s GTID set —
/// the subset question a resume on another server asks before it trusts a cursor whose `file:pos`
/// is meaningless there (`saved ⊆ source.gtid_executed`, the safety bar of the resume-by-GTID
/// plan). A saved cursor with no GTID set is the upgrade case and covers trivially: there is
/// nothing to check, so the file/pos and identity rules answer for it. Per flavor the read is the
/// server's own words and the grammar is the flavor's: MySQL/Percona compare against
/// `@@GLOBAL.gtid_executed`, MariaDB against `@@GLOBAL.gtid_binlog_state`; the interval math is
/// shared (MariaDB reaches it through `mysql.rs`, never a copy). A failed question is an error,
/// never a silent `false`.
pub async fn gtid_covers(conn: &mut mysql_async::Conn, saved: &Cursor) -> anyhow::Result<bool> {
    match saved.flavor {
        Flavor::MySql | Flavor::Percona => mysql::gtid_covers(conn, saved.gtid.as_deref()).await,
        Flavor::MariaDb => maria::gtid_covers(conn, saved.gtid.as_deref()).await,
    }
}

/// One flavor's set text into the shared interval shape ([`mysql::GtidSet`]): the grammar is
/// the flavor's (`mysql.rs` and `maria.rs` each own their `parse_gtid_set`), the shape is
/// shared so the engine's comparisons need no branch.
pub(crate) fn parse_set(flavor: Flavor, text: &str) -> mysql::GtidSet {
    match flavor {
        Flavor::MySql | Flavor::Percona => mysql::parse_gtid_set(text),
        Flavor::MariaDb => maria::parse_gtid_set(text),
    }
}

/// Merge one stream GTID (`uuid:gno` / `uuid:tag:gno`, or `domain-server-seq`) into the
/// consumed set — the engine's per-committed-transaction call. The grammar is the flavor's;
/// the cost note lives with each merge (in-place interval merge, allocation only for a
/// first-time source id). `false` = not this flavor's grammar: the set is left untouched.
pub(crate) fn merge_gtid(flavor: Flavor, set: &mut mysql::GtidSet, gtid: &str) -> bool {
    match flavor {
        Flavor::MySql | Flavor::Percona => mysql::merge_gtid(set, gtid),
        Flavor::MariaDb => maria::merge_gtid(set, gtid),
    }
}

/// The consumed set in the flavor's own set grammar — the `[g=…]` text a cursor carries.
pub(crate) fn render_set(flavor: Flavor, set: &mysql::GtidSet) -> String {
    match flavor {
        Flavor::MySql | Flavor::Percona => mysql::render_set(set),
        Flavor::MariaDb => maria::render_list(set),
    }
}

/// The GTID state a source reports about itself, read once at connect (the network edge, in
/// [`crate::binlog`]) and interpreted by the flavor modules. `None` means the server has no such
/// variable, not that it is empty: MariaDB has no `gtid_mode`, MySQL/Percona no
/// `gtid_binlog_state`; `gtid_purged` exists on both. `executed` (MySQL) and `binlog_state`
/// (MariaDB) are what a resume's [`gtid_covers`] compares against; `purged` is the pre-check that
/// a server has not thrown away the transactions the saved cursor still wants, and `mode` says
/// whether GTIDs are on at all (`gtid_covers` on a `gtid_mode=OFF` MySQL sees an empty
/// `executed` and answers `false`, the clean stop).
#[derive(Debug, Clone, Default)]
pub struct GtidState {
    /// `@@GLOBAL.gtid_mode` (MySQL/Percona): `ON` / `OFF` / `ON_PERMISSIVE` …; `None` on MariaDB.
    pub mode: Option<String>,
    /// `@@GLOBAL.gtid_executed` (MySQL/Percona): the canonical `uuid:interval,…` set consumed.
    pub executed: Option<String>,
    /// `@@GLOBAL.gtid_purged`: the set the server no longer has in its binlog (both flavors).
    pub purged: Option<String>,
    /// `@@GLOBAL.gtid_binlog_state` (MariaDB): the `domain-server-seq` list written to the binlog.
    pub binlog_state: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Flavor {
    MySql,
    MariaDb,
    /// Percona Server: the MySQL server's code, so every answer here is MySQL's and
    /// `percona.rs` only forwards to [`mysql`]. It is its own flavor so that the product name and
    /// whatever Percona starts doing differently have a file of their own (D1 row 1).
    Percona,
}

/// The read-endpoint pre-flight (read-endpoint plan PR G §6), on the read connection, asked
/// only when `LAZYVIEW_READ_DSN` is set. Refuses (never warns) a reader that cannot be fenced
/// exactly: GTIDs plus the flavor's own timed GTID wait, the Galera extras where the node runs
/// Galera, the group membership where it runs Group Replication. The rules are the flavor's;
/// the engine asks this once at connect, never on the event path.
pub(crate) async fn read_preflight(
    conn: &mut mysql_async::Conn,
    flavor: Flavor,
    ceil_s: u64,
) -> anyhow::Result<()> {
    match flavor {
        Flavor::MySql => mysql::read_preflight(conn, ceil_s).await,
        Flavor::Percona => percona::read_preflight(conn, ceil_s).await,
        Flavor::MariaDb => maria::read_preflight(conn, ceil_s).await,
    }
}

/// Prepares a read connection (PR G §3): the flavor's session guard for its topology (GR's
/// `group_replication_consistency='BEFORE'`, Galera's `wsrep_sync_wait=1`), asked once per
/// connection. The read connection carries read-only statements; the writes (the probe view,
/// the fence row) stay on the writer connection.
pub(crate) async fn init_read_session(
    conn: &mut mysql_async::Conn,
    flavor: Flavor,
    ceil_s: u64,
) -> anyhow::Result<()> {
    match flavor {
        Flavor::MySql => mysql::init_read_session(conn, ceil_s).await,
        Flavor::Percona => percona::init_read_session(conn, ceil_s).await,
        Flavor::MariaDb => maria::init_read_session(conn, ceil_s).await,
    }
}

impl Flavor {
    /// Flavor from a `VERSION()` string (`10.11.14-MariaDB-log` → MariaDB). Percona's
    /// `VERSION()` is indistinguishable from MySQL's, so it takes [`from_version_comment`].
    ///
    /// [`from_version_comment`]: Flavor::from_version_comment
    pub fn from_version(version: &str) -> Flavor {
        if version.to_ascii_lowercase().contains("mariadb") {
            Flavor::MariaDb
        } else {
            Flavor::MySql
        }
    }

    /// Flavor from `VERSION()` plus `@@GLOBAL.version_comment`: the same answer as
    /// [`from_version`], except that a MySQL-looking server whose comment names Percona
    /// (`Percona Server (GPL), Release …`) is [`Flavor::Percona`] — read by that flavor itself
    /// (`percona::is_this`). A caller that has no comment passes `""`.
    ///
    /// [`from_version`]: Flavor::from_version
    pub fn from_version_comment(version: &str, version_comment: &str) -> Flavor {
        let flavor = Self::from_version(version);
        if flavor == Flavor::MySql && percona::is_this(version_comment) {
            Flavor::Percona
        } else {
            flavor
        }
    }

    /// Whether this flavor runs the MySQL server's code, so the MySQL-family answers in
    /// [`mysql`] (and `crate::fence`, which only it calls) are its answers too.
    pub fn is_mysql_family(self) -> bool {
        matches!(self, Flavor::MySql | Flavor::Percona)
    }

    /// Whether the binlog position this flavor reports for a consistent snapshot
    /// (`maria::snapshot_position`) is a watermark of *committed* transactions: waiting for it to
    /// reach the position the engine read from the binlog then proves every transaction up to
    /// there is visible to a new reader. The flavor answers, because that is what its server code
    /// does with the position; the engine asks it instead of branching on product names.
    ///
    /// MariaDB's pair is a watermark. The MySQL family's is not: what its `binlog_snapshot_%`
    /// status variables report is the raw binlog write position, which has already passed
    /// transactions still in flight, and the snapshot taken in the same moment cannot read them
    /// (measured on Percona Server 8.4: `Binlog_snapshot_position` had advanced past an in-flight
    /// update whose row that snapshot still showed as the old value). Waiting on such a position
    /// approves the read of stale rows, so a flavor that answers `false` is fenced by the GTID
    /// wait when it has GTIDs and otherwise by the commit-order row (`mysql::commit_order`).
    /// Oracle Community answers `false` and reports no pair at all, which rules the snapshot read
    /// out by itself.
    pub fn snapshot_position_is_watermark(self) -> bool {
        match self {
            Flavor::MariaDb => maria::snapshot_position_is_watermark(),
            Flavor::MySql => mysql::snapshot_position_is_watermark(),
            Flavor::Percona => percona::snapshot_position_is_watermark(),
        }
    }

    /// The capabilities of this flavor, detected once at connect: callers read a flag here
    /// instead of matching on the flavor or threading a `mariadb` bool through the call chain.
    /// Each flavor states its own answers in its own module ([`mysql::caps`], [`maria::caps`],
    /// [`percona::caps`]), which is where who-does-what belongs and what keeps a server name out
    /// of a behaviour branch (issue #57); `source_caps_are_the_only_behaviour_switch` audits it.
    pub fn detect(self) -> SourceCaps {
        let mut caps = match self {
            Flavor::MariaDb => maria::caps(),
            Flavor::MySql => mysql::caps(),
            Flavor::Percona => percona::caps(),
        };
        // Never assumed from the flavor: a source has GTIDs only once the connect probe
        // (`crate::binlog::gtid_state`) reports the server runs with them, at which point the
        // caller sets this to `true`. Default `false` is the safe reading — nothing resumes by
        // GTID on evidence the server never gave (the plan's safety bar), and no flavor answers
        // it for the server.
        caps.gtid = false;
        caps
    }

    /// The cursor of the text the metadata tables hold (`file:pos`), or `None` when it is not a
    /// cursor of this flavor. The one way back from text: a cursor that does not parse is an
    /// error the caller raises, not a position to try.
    pub fn parse_cursor(self, text: &str) -> Option<Cursor> {
        let (at, gtid) = match self {
            Flavor::MySql | Flavor::Percona => mysql::parse(text)?,
            Flavor::MariaDb => maria::parse(text)?,
        };
        Some(Cursor::from_position(self, &at).with_gtid(gtid))
    }
}

/// What this source can do, chosen from its [`Flavor`] once at connect. A `Copy` value the
/// engine holds beside the flavor, so no per-call flavor compare reaches the hot path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceCaps {
    /// Source reads must be prepared for this execution instead of reused from the
    /// prepared-statement cache: MariaDB's cache keeps answering from the old plan after a DDL.
    pub fresh_snapshot: bool,
    /// The server accepts `CAST(? AS JSON)` as a parameter cast (MariaDB has no JSON cast type).
    pub json_cast: bool,
    /// `GENERATION_EXPRESSION` comes back as plain SQL (MariaDB) rather than string-escaped
    /// the way MySQL / Percona print it.
    pub sql_generation_expressions: bool,
    /// The source can drop a resume point on its own (the MySQL family purges binlog files, a
    /// PostgreSQL slot loses WAL past its retain window), so a cursor [`can_resume`] no longer
    /// answers for is an expected event, not a broken cursor: `Config::on_missing_binlog` is
    /// what decides what a lost slot costs.
    pub cursor_purgeable: bool,
    /// The source runs with GTIDs, so [`gtid_covers`] is the resume question and a cursor may
    /// carry a `[g=…]` set. Set from the connect probe ([`crate::binlog::gtid_state`], which
    /// reads `gtid_mode` on the MySQL family and `gtid_binlog_state` on MariaDB), not from the
    /// flavor: `gtid_mode=OFF` keeps the single-server file/pos mode (the plan's Q-O2 default).
    pub gtid: bool,
    /// The source logs the whole old row of an UPDATE and a DELETE, so a rows event's
    /// before-image carries every column the event names (`binlog_row_image=FULL`, which
    /// [`mysql::preflight`] demands). Where this is `false` no route of a table reads an
    /// `Alias` feed's unit keys from an image: the engine leaves the table's per-route unit
    /// columns empty and answers such a change with the whole-view refresh instead. The
    /// PostgreSQL answer arrives with the PR that checks the source table at connect, which
    /// refuses anything below a `REPLICA IDENTITY FULL` table rather than degrade.
    pub old_image: bool,
    /// A foreign-key cascade reaches a child table as rows of its own in the stream, so nothing
    /// has to know the parent's layout to follow the change. The MySQL family answers `false`:
    /// InnoDB applies a cascade inside the storage engine and logs no rows for the parent, so
    /// the engine pre-loads every cascade parent's catalog entry and traces the cascade itself.
    pub cascades_logged: bool,
    /// `TRUNCATE TABLE` reaches this source's stream as a statement the reader hands over, so
    /// the emptying of a view's table is found where the statement is read. `false` means a
    /// statement never says it — a source that reports an emptied table as a message of its own
    /// is never asked, and routing that message is the only way the engine learns of it.
    pub truncate_logged: bool,
    /// DDL reaches this source's stream as statements, so a layout reconciled against the old
    /// catalog is dropped at the statement that changed it (the engine's statement arm: its
    /// image maps and its plan re-check hang on this flag). `false` means the only place a
    /// change of shape is noticed is a re-read of the catalog, which is what the per-flush DDL
    /// re-check of such a source is for.
    pub ddl_in_stream: bool,
    /// The source logs a transaction as prepared before it logs its commit, so a prepared body
    /// the run is holding in memory holds the saved position back until it resolves (the
    /// engine's save floor waits on it, for as long as its pin lasts). A source that logs no
    /// transaction as prepared answers `false`: no prepared transaction can be open there, so the
    /// saved position waits for nothing of the kind. Every MySQL-family flavor logs one (MariaDB's
    /// GTID event carries the prepared-XA flag and it writes `XA_PREPARE_LOG_EVENT` too); a
    /// PostgreSQL slot created without `two_phase` does not, which is its answer (D2.9).
    pub two_phase: bool,
    /// Generated columns come back inside the row image, so the full-catalog layout is the only
    /// one a rows event of this source can arrive in: the reader's image map, the per-table
    /// omittable mask and the refused-layout guard have nothing to reconcile. `false` is the
    /// MySQL family, whose images leave generated columns out on the releases
    /// [`MEASURED_BASE_ONLY`] measures.
    pub generated_in_image: bool,
}

impl From<bool> for SourceCaps {
    /// The legacy `mariadb: bool` spelling (`true`: MariaDB), kept so callers built before
    /// [`SourceCaps`] still compile; new callers pass the caps chosen at connect.
    fn from(mariadb: bool) -> SourceCaps {
        (if mariadb {
            Flavor::MariaDb
        } else {
            Flavor::MySql
        })
        .detect()
    }
}

/// What one event whose header carries `log_pos = 0` does to the tracked file offset: the
/// value [`crate::binlog::stream`]'s `Tracker::advance` gets from [`position_rule`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Step {
    /// The event is not part of the file layout: the position does not move.
    Keep,
    /// The event is contiguous in the file: add `size` to the position; `exact` = false means
    /// the offset stops being trustworthy as a resume point inside a transaction from here on
    /// (an event with a real `log_pos` trusts it again).
    Advance { size: u64, exact: bool },
}

/// Where a server's row-event images put each catalog column, as the binlog
/// reader's [`crate::binlog::ImageMap`] needs it (issue #7 / C-01).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Skip {
    /// Identity: every catalog column is in the image.
    None,
    /// Columns with `generated.is_some() && !stored` are missing.
    NonVirtual,
    /// Every generated column is missing, stored included.
    Base,
}

impl Skip {
    /// Whether this layout leaves catalog column `c` out of a row image.
    pub(crate) fn omits(self, c: &crate::catalog::Column) -> bool {
        match self {
            Skip::None => false,
            Skip::NonVirtual => c.generated.as_ref().is_some_and(|g| !g.stored),
            Skip::Base => c.generated.is_some(),
        }
    }
}

/// C-01 (#7), a known server quirk, MEASURED per release: whether a MariaDB release writes its
/// FULL UPDATE and DELETE row images base-only — every generated column left out, STORED
/// included, and the present-bits of those columns cleared (INSERT images keep the full
/// catalog). One row per measured release: `(major, minor, patch)`, base-only. Measured with
/// the repository's `tests/generated_facts.rs` on the pinned images (`binlog_row_image=FULL`):
/// - 11.4.13: `tmp/out/lvs-virtual/pr1/facts.md` (PR-1, `facts-mariadb114/`), 2026-11-20;
/// - 11.4.14: `tmp/out/lv-worker-virtual-image-map/r3b/facts114/`, 2026-12-01;
/// - 11.8.10, 12.3.4, 13.0.2, 13.1.2: `tmp/out/lv-worker-virtual-image-map/r3b/facts-more/`;
/// - 13.2.1 (release candidate): `tmp/out/lv-worker-virtual-image-map/r3b/facts-pre/`.
///
/// Under MINIMAL, every measured release from 11.4 on writes its INSERT images without the
/// VIRTUAL columns only; main's short-image guards answer those, as before #7. The MySQL family
/// writes the full catalog in every FULL image (PR-1, `facts-mysql84/`): it has no row here.
/// A release that is not here is treated as not base-only; one that sends a base-only image
/// anyway is refused at the event ([`refused_layout`]), never read by position.
const MEASURED_BASE_ONLY: [((u32, u32, u32), bool); 7] = [
    ((11, 4, 13), true),
    ((11, 4, 14), false),
    ((11, 8, 10), false),
    ((12, 3, 4), false),
    ((13, 0, 2), true),
    ((13, 1, 2), false),
    ((13, 2, 1), false),
];

/// Whether `version` (`VERSION()`, e.g. `13.0.2-MariaDB-ubu2604-log`; the `5.5.5-` replication
/// prefix is skipped) is a release [`MEASURED_BASE_ONLY`] measured to write base-only images.
fn measured_base_only(version: &str) -> bool {
    let v = version.strip_prefix("5.5.5-").unwrap_or(version);
    let mut parts = v
        .split(|c: char| !c.is_ascii_digit())
        .filter(|s| !s.is_empty())
        .map(|s| s.parse::<u32>().unwrap_or(0));
    let release = (
        parts.next().unwrap_or(0),
        parts.next().unwrap_or(0),
        parts.next().unwrap_or(0),
    );
    MEASURED_BASE_ONLY
        .iter()
        .any(|&(r, base_only)| base_only && r == release)
}

/// The releases [`MEASURED_BASE_ONLY`] measured to write base-only images, in table order, as
/// `"11.4.13"`: so the setup refusal of a STORED generated column names them without a second
/// copy of the versions in its text (accumulate's `derive_refusal`, the known limitation of
/// issue #462). std only (the copy-set rule).
pub(crate) fn measured_base_only_releases() -> Vec<String> {
    MEASURED_BASE_ONLY
        .iter()
        .filter(|&&(_, base_only)| base_only)
        .map(|&(r, _)| format!("{}.{}.{}", r.0, r.1, r.2))
        .collect()
}

/// The layouts this server puts a row image into — one entry per layout a TABLE_MAP-reconciled
/// candidate may take — from the measured table above: the base-only layout (and with it the
/// non-virtual one, which those releases write too) only for a MariaDB release measured to
/// write it; the full catalog for every other server, so nothing about a view changes there
/// (no reconciliation, no setup refusal). The MySQL family never leaves generated columns out of
/// a FULL image, whatever a stale `binlog_row_virtual_table_info` claim on the connection says.
pub(crate) fn image_layouts(flavor: Flavor, version: &str) -> &'static [Skip] {
    match flavor {
        Flavor::MariaDb if measured_base_only(version) => {
            &[Skip::None, Skip::NonVirtual, Skip::Base]
        }
        Flavor::MySql | Flavor::Percona | Flavor::MariaDb => &[Skip::None],
    }
}

/// The layout a server of this family can write but this release is not measured to: the
/// base-only one on every MariaDB release outside the measured set (`None` elsewhere). An image
/// side in it — its absent columns exactly the generated ones, a STORED one among them — is
/// refused when it arrives (the engine's image-refusal latch: one ERROR per table and shape, the
/// readers re-read once), never read by position and never answered per event.
pub(crate) fn refused_layout(flavor: Flavor, version: &str) -> Option<Skip> {
    match flavor {
        Flavor::MariaDb if !measured_base_only(version) => Some(Skip::Base),
        Flavor::MySql | Flavor::Percona | Flavor::MariaDb => None,
    }
}

/// The one place the per-flavor `log_pos = 0` position rule lives: `Tracker::advance` calls
/// this for such an event, after excluding the FORMAT_DESCRIPTION re-send and ROTATE (whose
/// zero `log_pos` never means "inside a transaction"). The MySQL family's arm is trivial — its
/// `log_pos = 0` events are the decompressed inner events of a `TRANSACTION_PAYLOAD`, which
/// `advance` consumes before the hook. MariaDB's rule lives in
/// [`maria::position_rule`](maria::position_rule).
pub(crate) fn position_rule(flavor: Flavor, header: BinlogEventHeader) -> Step {
    match flavor {
        Flavor::MySql | Flavor::Percona => Step::Keep,
        Flavor::MariaDb => maria::position_rule(header),
    }
}

/// The verdict of a visibility-fence wait (the engine's `fence`, per flavor). Binlog events ship before the
/// committing transaction ends, so the engine must not read the sources until the transactions
/// it read from the binlog are visible.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum FenceVerdict {
    /// Every transaction read up to the boundary is visible: read the sources now.
    Exact,
    /// The wait timed out: the last transaction is not visible yet, read the binlog again.
    NotYet,
    /// No fence is available on this server: the caller waits its fallback delay, which is
    /// not exact under load.
    #[default]
    Unknown,
}

/// The caches the commit-order seam reads and updates. The engine owns them (they lived there before the
/// source seam); the source only asks the server what a cache has not settled yet.
#[derive(Debug, Clone, Default)]
pub(crate) struct FenceState {
    /// `Some(true)`: the server reports the binlog position of a consistent snapshot;
    /// `Some(false)`: it does not (the wait is skipped); `None`: not tried on this connection.
    pub(crate) snapshot: Option<bool>,
    /// `Some(true)`: the server commits in binlog order and the fence table exists;
    /// `Some(false)`: the commit-order fence is ruled out; `None`: not probed on this connection.
    pub(crate) commit_order: Option<bool>,
    /// The boundary the last successful commit-order fence write covered: no new event since,
    /// no new write.
    pub(crate) committed: Option<Position>,
}

/// What the commit-order seam ([`mysql::commit_order`]) reports for the engine to log (the
/// copy set does not log) once per process.
#[derive(Debug, Default)]
pub(crate) struct FenceReport {
    /// A WARN to log once per process (the fence ruled out; the engine's `warn_fence`).
    pub(crate) fence_warn: Option<String>,
}

/// Transient: this connection, or the server, is going away — repeat an idempotent call.
/// Classification is by server error code and `io::ErrorKind` only. The one documented exception
/// is the TLS pre-handshake case, which has no code and stays in `engine::is_tls_error`.
pub fn is_transient(e: &anyhow::Error) -> bool {
    const TRANSIENT_CODES: [u16; 14] = [
        1040, 1053, 1203, 1205, 1213, 1290, 1317, 1927, 1969, 2006, 2013, 3024, 3169, 4031,
    ];
    fn transient_io(io: &std::io::Error) -> bool {
        matches!(
            io.kind(),
            std::io::ErrorKind::ConnectionRefused
                | std::io::ErrorKind::ConnectionReset
                | std::io::ErrorKind::BrokenPipe
                | std::io::ErrorKind::TimedOut
                | std::io::ErrorKind::UnexpectedEof
        )
    }
    server_errors(e).any(|se| TRANSIENT_CODES.contains(&se.code))
        || e.chain().any(|c| {
            (match c.downcast_ref::<mysql_async::Error>() {
                Some(mysql_async::Error::Io(mysql_async::IoError::Io(io))) => transient_io(io),
                Some(mysql_async::Error::Driver(mysql_async::DriverError::ConnectionClosed)) => {
                    true
                }
                _ => false,
            }) || c.downcast_ref::<std::io::Error>().is_some_and(transient_io)
        })
}

/// A binlog event this build cannot map (review A-02): the bytes arrived and the decoder refused
/// them, so reading again from the saved position fails on the same bytes until a fixed build
/// runs. That is the difference from a source that is unreachable or has lost the file
/// ([`MissingBinlog`]) — one waits for the source, the other waits for a deploy, and only the
/// first is a network fault. The owner's ruling (2026-11-16) keeps a decode failure that exits
/// the process fatal, so the fields below are what the one ERROR line has to name: kind, table,
/// position.
#[derive(Debug)]
pub struct Undecodable {
    /// The event kind with its raw code, e.g. `rows(UPDATE_ROWS_V1)(31)` or `TABLE_MAP(19)`.
    pub kind: String,
    /// The table the event names when one is known: `schema.table` when a TABLE_MAP was seen for
    /// the id, `table id <n>` when it was not — the second is the commonest reason a rows event
    /// cannot be decoded. `None` for a failure to map the event itself, where no table is named
    /// by the bytes at all.
    pub table: Option<String>,
    /// Where the event sits in the binlog file: the position the reader keeps coming back to.
    pub position: Position,
    /// What the decoder said.
    detail: String,
}

impl Undecodable {
    /// Tags an error of the mapper with what the event was. Called only where an event failed,
    /// never on the hot path; the message of `e` is kept whole in [`Undecodable::detail`].
    pub(crate) fn tag(
        e: anyhow::Error,
        kind: String,
        table: Option<String>,
        at: &Position,
    ) -> anyhow::Error {
        anyhow::Error::new(Self {
            kind,
            table,
            position: at.clone(),
            detail: format!("{e:#}"),
        })
    }
}

impl std::fmt::Display for Undecodable {
    /// The one line an operator of a crashing instance gets (the owner's ruling of 2026-11-16
    /// keeps a decode failure fatal): kind, position, table when the bytes name one, and what the
    /// decoder said. The engine logs it as it is, so no prefix of its own repeats these words.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.table {
            Some(t) => write!(
                f,
                "cannot decode {} at {}: table {}, {}",
                self.kind, self.position, t, self.detail
            ),
            None => write!(
                f,
                "cannot decode {} at {}: {}",
                self.kind, self.position, self.detail
            ),
        }
    }
}

impl std::error::Error for Undecodable {}

/// True when the stream failed because an event cannot be decoded rather than because the source
/// went away (A-02), so the caller backs off instead of reconnecting on the network schedule.
/// Two sources, both the decoder's own: an error the mapper tagged with [`Undecodable`], and a
/// dump packet that is not a readable event at all — the reader reports those as an `io::Error`
/// of the invalid-data class. A truncated read arrives as `UnexpectedEof`, which [`is_transient`]
/// owns: a cut connection is not a decoder bug.
pub fn is_undecodable(e: &anyhow::Error) -> bool {
    fn undecodable_io(io: &std::io::Error) -> bool {
        matches!(
            io.kind(),
            std::io::ErrorKind::InvalidData
                | std::io::ErrorKind::InvalidInput
                | std::io::ErrorKind::Unsupported
        )
    }
    e.chain().any(|c| {
        c.downcast_ref::<Undecodable>().is_some()
            || match c.downcast_ref::<mysql_async::Error>() {
                Some(mysql_async::Error::Io(mysql_async::IoError::Io(io))) => undecodable_io(io),
                _ => false,
            }
            || c.downcast_ref::<std::io::Error>()
                .is_some_and(undecodable_io)
    })
}

#[derive(Debug, Clone)]
pub struct ServerInfo {
    pub flavor: Flavor,
    pub version: String,
}

/// One decoded stream item. Row data stays undecoded until
/// [`BinlogReader::rows`](crate::binlog::BinlogReader::rows) is called, so
/// events for unwatched tables cost nothing beyond framing.
#[derive(Debug, Clone)]
pub enum Item {
    TableMap {
        table_id: u64,
        schema: String,
        table: String,
        columns: u64,
    },
    Rows {
        table_id: u64,
        kind: RowsKind,
        event: Event,
    },
    /// Transaction committed (XID or COMMIT query). `pos` is where to resume after it.
    ///
    /// Also ends a one-phase XA transaction (`XA COMMIT … ONE PHASE`); on MySQL/Percona that
    /// transaction starts with [`Item::XaStart`], on MariaDB it is logged as a plain one.
    Commit {
        pos: Position,
    },
    /// An XA transaction begins; its rows follow, and it ends with [`Item::XaPrepare`] (or
    /// `Commit` for one-phase commits). MySQL: `XA START` query; MariaDB: GTID event flagged
    /// as prepared XA (emitted right after its [`Item::Gtid`]).
    XaStart {
        xid: String,
    },
    /// `XA PREPARE`: the XA transaction's rows are durable but **not visible** until the
    /// matching [`Item::XaEnd`], which may come much later (other transactions in between).
    /// A resumable boundary like `Commit`.
    XaPrepare {
        xid: String,
        pos: Position,
    },
    /// `XA COMMIT xid` (`commit = true`) or `XA ROLLBACK xid` of a prepared XA transaction. A
    /// resumable boundary; carries no rows.
    XaEnd {
        xid: String,
        commit: bool,
        pos: Position,
    },
    /// Any non-transactional statement (DDL etc.), already committed. `pos` as above.
    ///
    /// Exception: `CREATE TABLE … SELECT` is logged as this statement followed by the new
    /// table's row events and a `Commit` in the same transaction; `pos` (right after the
    /// statement) then lies inside that transaction, and resuming there yields those rows and
    /// the `Commit`. When the exact end of a statement inside a transaction is unknown
    /// (MariaDB 11.4+, after a TABLE_MAP), `pos` is the previous boundary instead (`Commit`
    /// likewise), so resuming replays that transaction.
    Statement {
        schema: String,
        query: String,
        pos: Position,
    },
    /// GTID of the transaction (or statement) whose items follow. MySQL/Percona:
    /// `uuid:gno` (`uuid:tag:gno` for tagged GTIDs); MariaDB: `domain-server-seq`.
    Gtid {
        gtid: String,
    },
    /// The source reports possibly lost changes (an `INCIDENT` event: it could not log the rows
    /// of a statement, e.g. an unsafe statement written in row format). The copy set only reads
    /// it; the caller logs it. `pos` is the position right after the event, not a boundary: the
    /// transaction continues.
    Incident {
        pos: Position,
    },
    Heartbeat,
    Other,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowsKind {
    Insert,
    Update,
    Delete,
}

/// Which arm of [`Reader`] a stream runs on: the `Copy` tag of the choice [`Reader::connect`]
/// made once, so the choice is assertable without holding a reader.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReaderArm {
    /// A MySQL-family stream, read by [`crate::binlog::BinlogReader`].
    Mysql,
}

/// The reader of one stream: one arm per source family, opened once by [`Reader::connect`] and
/// never re-chosen while the stream lives. The PostgreSQL arm arrives with the pgoutput reader
/// (`S2g`), which is what this shape exists for.
///
/// No trait object, on purpose: every method below matches, so adding a family makes the
/// compiler name every question its reader must answer, and an item costs one tag read. The
/// engine holds a `Reader` and a [`SourceItem`] and never the driver's pair, so a reader and an
/// item of another family cannot be handed to each other.
///
/// Copy set: it forwards to [`crate::binlog::BinlogReader`] (another copy-set file) and names no
/// host type. The binlog reader's telemetry parents are that reader's own spans, so the caller
/// that stamps them takes the arm through [`Reader::mysql`] rather than this enum naming them.
pub enum Reader {
    /// A MySQL-family stream (MySQL, MariaDB, Percona).
    Mysql(crate::binlog::BinlogReader),
}

/// One item of a stream, from the reader chosen at connect: the same rule as [`Reader`], one arm
/// per family, matched once per item.
#[derive(Debug, Clone)]
pub enum SourceItem {
    /// An [`Item`] the MySQL-family reader yielded.
    Mysql(Item),
}

/// The stream loop's `Send` requirement: an embedder spawns the loop that holds a `Reader`, so
/// the enum is pinned to the auto traits its arm already has (the twin of the assertion beside
/// `Tracker` in `binlog/stream.rs`).
const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Reader>();
};

impl Reader {
    /// The arm this reader was built with — the tag of the choice [`Self::arm_of`] made.
    pub fn arm(&self) -> ReaderArm {
        match self {
            Self::Mysql(_) => ReaderArm::Mysql,
        }
    }

    /// The arm [`Self::connect`] opens for `family`: the one place a stream's reader is chosen,
    /// once and from the family alone. A family with no reader yet is refused by name, never
    /// served by another family's arm (the rule `dialect`'s parse profile keeps too).
    fn arm_of(family: crate::dialect::Family) -> anyhow::Result<ReaderArm> {
        match family {
            crate::dialect::Family::Mysql => Ok(ReaderArm::Mysql),
            crate::dialect::Family::Postgres => {
                Err(anyhow::anyhow!("PostgreSQL sources are not supported yet"))
            }
        }
    }

    /// Opens a stream from `from` as replica `server_id`, on the reader of `family`: the same
    /// call the arm's own reader makes ([`crate::binlog::BinlogReader::connect_gtid`] for the
    /// MySQL family, with its GTID start and its heartbeat), so this adds no request, no
    /// allocation and no cost — only the choice, made here and nowhere else.
    pub async fn connect(
        family: crate::dialect::Family,
        opts: mysql_async::Opts,
        server_id: u32,
        flavor: Flavor,
        from: &Position,
        gtid: Option<&str>,
        heartbeat: std::time::Duration,
    ) -> anyhow::Result<Reader> {
        match Self::arm_of(family)? {
            ReaderArm::Mysql => Ok(Reader::Mysql(
                crate::binlog::BinlogReader::connect_gtid(
                    opts, server_id, flavor, from, gtid, heartbeat,
                )
                .await?,
            )),
        }
    }

    /// The stream's single poll point: the next item, as the neutral [`SourceItem`] of the reader
    /// this stream opened with; `Ok(None)` when the server closed the stream. Cancel-safe, as the
    /// arm's own `next` is. Cost: one tag read, no allocation (the item is moved, not copied).
    pub async fn next(&mut self) -> anyhow::Result<Option<SourceItem>> {
        match self {
            Self::Mysql(r) => r.next().await.map(|i| i.map(SourceItem::Mysql)),
        }
    }

    /// Decodes the rows of a `Rows` item: the arm's own `(before, after)` images. The caller
    /// holds the item, so a rows event that is routed nowhere decodes nothing (the laziness the
    /// stream loop relies on). The core's own [`crate::datum::RowImage`] wrap stays where S1b put
    /// it, at the places that read a value, so this adds no per-row work.
    pub fn rows(
        &self,
        table_id: u64,
        event: &Event,
    ) -> anyhow::Result<Vec<(Option<BinlogRow>, Option<BinlogRow>)>> {
        match self {
            Self::Mysql(r) => r.rows(table_id, event),
        }
    }

    /// Decodes the rows of a `Rows` item as [`Self::rows`] does, plus the table ordinal of every
    /// image value and the rows' own column map, and without column names (the arm's
    /// [`crate::binlog::BinlogReader::decoded_rows`]). This is the path the engine reads;
    /// [`Self::rows`] stays the name-carrying path for embedders. Cost: one tag read on top of
    /// the arm's call. A family added later answers this on its own arm.
    pub fn decoded_rows(
        &self,
        table_id: u64,
        event: &Event,
    ) -> anyhow::Result<crate::binlog::DecodedRows> {
        match self {
            Self::Mysql(r) => r.decoded_rows(table_id, event),
        }
    }

    /// The event after the last one read: the position a flush persists as its resume point.
    pub fn position(&self) -> &Position {
        match self {
            Self::Mysql(r) => r.position(),
        }
    }

    /// Ends the read batch; the consumer calls it when it flushes (the batch is the unit a flush
    /// applies), exactly as it calls the arm's own reader today.
    pub fn end_read_batch(&mut self) {
        match self {
            Self::Mysql(r) => r.end_read_batch(),
        }
    }

    /// Closes the stream. Consumes the reader, as the arm's `close` does.
    pub async fn close(self) -> anyhow::Result<()> {
        match self {
            Self::Mysql(r) => r.close().await,
        }
    }

    // The image-map memo hooks (C-01, #7): the engine reads and reconciles the arm's memo at the
    // TABLE_MAP and DDL boundaries and reads it per rows event. Delegated, not re-implemented:
    // the memo lives in the reader that decodes the rows, and one match per call keeps it there.

    /// See [`crate::binlog::BinlogReader::image_map`].
    pub(crate) fn image_map(
        &self,
        table: &crate::catalog::TableRef,
        width: usize,
    ) -> crate::binlog::ImageRead {
        match self {
            Self::Mysql(r) => r.image_map(table, width),
        }
    }

    /// See [`crate::binlog::BinlogReader::set_image_maps`].
    pub(crate) fn set_image_maps(
        &mut self,
        table: crate::catalog::TableRef,
        info: &crate::catalog::TableInfo,
        table_map_columns: u64,
        cands: &[Skip],
    ) -> Result<(), String> {
        match self {
            Self::Mysql(r) => r.set_image_maps(table, info, table_map_columns, cands),
        }
    }

    /// See [`crate::binlog::BinlogReader::poison_image_maps`].
    pub(crate) fn poison_image_maps(&mut self, table: crate::catalog::TableRef) {
        match self {
            Self::Mysql(r) => r.poison_image_maps(table),
        }
    }

    /// See [`crate::binlog::BinlogReader::forget_image_maps`].
    pub(crate) fn forget_image_maps(&mut self, table: &crate::catalog::TableRef) {
        match self {
            Self::Mysql(r) => r.forget_image_maps(table),
        }
    }

    /// See [`crate::binlog::BinlogReader::forget_all_image_maps`].
    pub(crate) fn forget_all_image_maps(&mut self) {
        match self {
            Self::Mysql(r) => r.forget_all_image_maps(),
        }
    }

    /// See [`crate::binlog::BinlogReader::image_maps_reconciled`].
    pub(crate) fn image_maps_reconciled(
        &self,
        table: &crate::catalog::TableRef,
        columns: u64,
    ) -> bool {
        match self {
            Self::Mysql(r) => r.image_maps_reconciled(table, columns),
        }
    }

    /// See [`crate::binlog::BinlogReader::image_map_shape`].
    pub(crate) fn image_map_shape(&self, table: &crate::catalog::TableRef) -> (u64, u64) {
        match self {
            Self::Mysql(r) => r.image_map_shape(table),
        }
    }

    /// The MySQL arm's own reader: for the two places that stamp a span with the batch's and the
    /// transaction's telemetry parent, which are the binlog reader's own ([`Reader`]'s doc says
    /// why the copy-set enum does not name them). It takes no event and holds nothing across an
    /// `await`, so the loop's `Send` shape is unchanged.
    pub fn mysql(&self) -> &crate::binlog::BinlogReader {
        match self {
            Self::Mysql(r) => r,
        }
    }
}

/// The requested binlog file/position is not (or no longer) available on the server
/// (typically purged by `binlog_expire_logs_seconds` / `PURGE BINARY LOGS`).
#[derive(Debug, thiserror::Error)]
#[error("binlog {from} is not available on the server (purged?): {message}")]
pub struct MissingBinlog {
    pub from: Position,
    pub message: String,
}

/// ER_MASTER_FATAL_ERROR_READING_BINLOG; also used for unrelated fatal dump errors, hence the
/// message check in [`missing_binlog_message`].
const ER_SOURCE_FATAL_ERROR_READING_BINLOG: u16 = 1236;

pub(crate) fn missing_binlog_message(e: &mysql_async::ServerError) -> bool {
    if e.code != ER_SOURCE_FATAL_ERROR_READING_BINLOG {
        return false;
    }
    let m = e.message.to_ascii_lowercase();
    // MySQL / Percona / MariaDB wordings for "file not in the index" / "file gone from disk" /
    // "GTIDs purged".
    [
        "could not find first log file",
        "could not open log file",
        "not found (errcode",
        "no such file",
        "purged",
    ]
    .iter()
    .any(|p| m.contains(p))
}

/// Whether `err` (anywhere in its chain) means the requested binlog was purged / does not exist.
pub fn is_missing_binlog(err: &anyhow::Error) -> bool {
    err.chain().any(|e| {
        e.downcast_ref::<MissingBinlog>().is_some()
            || matches!(e.downcast_ref::<mysql_async::Error>(), Some(mysql_async::Error::Server(se)) if missing_binlog_message(se))
            || e.downcast_ref::<mysql_async::ServerError>().is_some_and(missing_binlog_message)
    })
}

/// Server error codes meaning "not allowed": ER_DBACCESS_DENIED_ERROR (1044),
/// ER_ACCESS_DENIED_ERROR (1045; also what COM_REGISTER_SLAVE answers without REPLICATION SLAVE),
/// ER_TABLEACCESS_DENIED_ERROR (1142), ER_SPECIFIC_ACCESS_DENIED_ERROR (1227),
/// ER_PROCACCESS_DENIED_ERROR (1370).
pub(crate) const ACCESS_DENIED_CODES: [u16; 5] = [1044, 1045, 1142, 1227, 1370];

pub(crate) fn server_errors(
    err: &anyhow::Error,
) -> impl Iterator<Item = &mysql_async::ServerError> {
    err.chain()
        .filter_map(|e| match e.downcast_ref::<mysql_async::Error>() {
            Some(mysql_async::Error::Server(se)) => Some(se),
            _ => e.downcast_ref::<mysql_async::ServerError>(),
        })
}

/// Whether `err` is a privilege problem (wrong credentials, or a missing grant such as
/// REPLICATION SLAVE / REPLICATION CLIENT / BINLOG MONITOR).
pub fn is_access_denied(err: &anyhow::Error) -> bool {
    server_errors(err).any(|se| ACCESS_DENIED_CODES.contains(&se.code))
        || err
            .chain()
            .any(|e| e.to_string().contains("REPLICATION SLAVE privilege"))
}

/// Whether `err` means another replica connected with the same server_id (the server then drops
/// the older connection): MySQL/Percona 1236 "A replica with the same server_uuid/server_id …",
/// MariaDB 4052 (ER_SLAVE_SAME_ID) "A slave with the same server_uuid/server_id …".
pub fn is_duplicate_server_id(err: &anyhow::Error) -> bool {
    server_errors(err).any(is_duplicate_server_id_error)
}

pub(crate) fn is_duplicate_server_id_error(se: &mysql_async::ServerError) -> bool {
    // MariaDB's ER_SLAVE_SAME_ID (4052) is unambiguous by code; 1236 is also used for unrelated
    // fatal dump errors, so only there the message has to say "same server_id" (and
    // `missing_binlog_message` owns the other half of 1236).
    if se.code == 4052 {
        return true;
    }
    let m = se.message.to_ascii_lowercase();
    se.code == ER_SOURCE_FATAL_ERROR_READING_BINLOG
        && (m.contains("same server_uuid/server_id") || m.contains("same server_id"))
}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;

    use super::{maria, mysql, Cursor, Flavor, Reader, ReaderArm};

    /// parse → cursor → `Display`: the text the metadata tables would hold again.
    fn round_trip(flavor: Flavor, text: &str) -> String {
        flavor.parse_cursor(text).expect("parses").to_string()
    }

    /// What a server may be called, lower-cased: the check runs against lower-cased text.
    const SERVER_NAMES: [&str; 4] = ["mariadb", "mysql", "percona", "oracle"];

    /// What makes a line decide behaviour rather than describe: a comparison or a name test
    /// against something the server said.
    const DECISIONS: [&str; 5] = ["==", "!=", ".contains(", "starts_with(", "ends_with("];

    /// The one job allowed to read a server's own name: the detection that turns `VERSION()` and
    /// `@@GLOBAL.version_comment` into a [`Flavor`]. The network edge hands it the server's words.
    const NAME_READERS: [&str; 3] = ["fn from_version", "fn from_version_comment", "fn is_this"];

    /// The six flags of #57, and the two flavor modules that must state them (Percona forwards
    /// MySQL's answers, which is what `percona.rs` is for).
    const CAP_FLAGS: [&str; 6] = [
        "old_image",
        "cascades_logged",
        "truncate_logged",
        "ddl_in_stream",
        "two_phase",
        "generated_in_image",
    ];

    /// The line with its `//` comment removed — prose, doc comments included, is not a behaviour
    /// branch. A `//` inside a string literal is not a comment.
    fn code_of(line: &str) -> String {
        let b: Vec<char> = line.chars().collect();
        let mut out = String::new();
        let (mut in_str, mut esc, mut i) = (false, false, 0);
        while i < b.len() {
            let c = b[i];
            if in_str {
                out.push(c);
                if esc {
                    esc = false;
                } else if c == '\\' {
                    esc = true;
                } else if c == '"' {
                    in_str = false;
                }
            } else if c == '"' {
                in_str = true;
                out.push(c);
            } else if c == '/' && b.get(i + 1) == Some(&'/') {
                break;
            } else {
                out.push(c);
            }
            i += 1;
        }
        out
    }

    /// Splits a comment-free line into its code with the string literals blanked, and the
    /// literals themselves: a name may sit in a message (the server's own protocol, or an error
    /// that names what it is) and must not sit in a comparison.
    fn split_strings(line: &str) -> (String, Vec<String>) {
        let mut code = String::new();
        let mut lits = Vec::new();
        let mut cur = String::new();
        let (mut in_str, mut esc) = (false, false);
        for c in line.chars() {
            if in_str {
                if esc {
                    cur.push(c);
                    esc = false;
                } else if c == '\\' {
                    cur.push(c);
                    esc = true;
                } else if c == '"' {
                    in_str = false;
                    code.push(' ');
                    lits.push(std::mem::take(&mut cur));
                } else {
                    cur.push(c);
                }
            } else if c == '"' {
                in_str = true;
                code.push(' ');
            } else {
                code.push(c);
            }
        }
        (code, lits)
    }

    /// The name of the `fn` a line belongs to (`None` before the first one), found on code text so
    /// a comment cannot name a function.
    fn fn_of(code: &str) -> Option<String> {
        let b = code.as_bytes();
        let mut i = 0;
        while i + 3 <= b.len() {
            if &b[i..i + 3] == b"fn " {
                let start = i + 3;
                let mut j = start;
                while j < b.len() && (b[j].is_ascii_alphanumeric() || b[j] == b'_') {
                    j += 1;
                }
                return Some(format!("fn {}", &code[start..j]));
            }
            i += 1;
        }
        None
    }

    /// The reader a stream runs on is decided at connect, from the family alone: the same family
    /// twice is the same arm twice (the `Copy` tag answers without a connection), and the family
    /// with no reader is refused by name instead of being served by the MySQL arm. That single
    /// choice is what lets the engine hold a `Reader` and a [`SourceItem`] rather than a driver's
    /// pair, and it is the shape the PostgreSQL reader arrives into.
    #[test]
    fn reader_choice_is_made_once() {
        use crate::dialect::Family;

        let first = Reader::arm_of(Family::Mysql).expect("the MySQL family has a reader");
        let again = Reader::arm_of(Family::Mysql).expect("the choice is stable, once per stream");
        assert_eq!(first, again);
        assert_eq!(first, ReaderArm::Mysql);
        let refused = Reader::arm_of(Family::Postgres)
            .expect_err("no PostgreSQL reader until the pgoutput reader lands");
        assert!(
            format!("{refused:#}").contains("PostgreSQL"),
            "the refusal names the family: {refused:#}"
        );
    }

    /// [`SourceCaps`] is the only behaviour switch of the source seam: none of these files chooses
    /// what to do by a server's name. The copy-set rule (another embedder compiles a verbatim copy
    /// of these files) makes that more than style: a product name in a behaviour position is a rule
    /// about one server sitting inside code that has to hold for all of them, and the first thing a
    /// new family would fall through. So a server name may appear in prose, in a message the
    /// server's own protocol needs, in an error that names what it is, and in the flavor detection
    /// that reads the server's `VERSION()` — never where a decision is made. The wider copy set has
    /// its own audit PR; these are the files whose answers decide the stream.
    #[test]
    fn source_caps_are_the_only_behaviour_switch() {
        let files = [
            ("src/source/mod.rs", include_str!("mod.rs")),
            ("src/source/mysql.rs", include_str!("mysql.rs")),
            ("src/source/maria.rs", include_str!("maria.rs")),
            ("src/source/percona.rs", include_str!("percona.rs")),
        ];
        let mut offenders = Vec::new();
        for (file, text) in files {
            let mut current = String::new();
            for (no, raw) in text.lines().enumerate() {
                let (code, lits) = split_strings(&code_of(raw));
                if let Some(f) = fn_of(&code) {
                    current = f;
                }
                if !DECISIONS.iter().any(|t| code.contains(t)) {
                    continue;
                }
                for lit in lits {
                    let low = lit.to_ascii_lowercase();
                    let named = SERVER_NAMES.iter().any(|n| low.contains(n));
                    let allowed = NAME_READERS.iter().any(|f| current.starts_with(f));
                    if named && !allowed {
                        offenders.push(format!("{file}:{} in `{current}`: {}", no + 1, raw.trim()));
                    }
                }
            }
        }
        assert!(
            offenders.is_empty(),
            "a server name decides behaviour in the source copy set:\n{}",
            offenders.join("\n")
        );

        // And the flags are the switch: `SourceCaps` carries every one of the six, and each of the
        // two modules that answers for a flavor of its own states its answer to all six. The third
        // is the one that forwards MySQL's whole `caps` — that forwarding is what its file is for.
        let answers = [files[0], files[1], files[2]];
        for flag in CAP_FLAGS {
            let needle = format!("{flag}:");
            for (file, text) in answers {
                assert!(text.contains(&needle), "`{flag}` is not answered in {file}");
            }
        }
    }

    #[test]
    fn cursor_text_round_trips_pre_gtid() {
        // Every pre-GTID `file:pos` text is byte-for-byte unchanged through parse + Display.
        assert_eq!(
            round_trip(Flavor::MySql, "binlog.000012:1234"),
            "binlog.000012:1234"
        );
        assert_eq!(
            round_trip(Flavor::Percona, "binlog.000003:4"),
            "binlog.000003:4"
        );
        assert_eq!(
            round_trip(Flavor::MariaDb, "mariadb-bin.000003:42"),
            "mariadb-bin.000003:42"
        );
    }

    #[test]
    fn cursor_text_round_trips_with_gtid() {
        // The bracketed set survives verbatim — its own colons (uuid:1-5) never disturb the
        // file:pos split that precedes it.
        let mysql = "binlog.000012:1234[g=3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5:10,c80aa942-1111-2222-3333-c80aa9429562:3]";
        assert_eq!(round_trip(Flavor::MySql, mysql), mysql);
        let maria = "mariadb-bin.000003:42[g=0-1-100,1-2-50-60]";
        assert_eq!(round_trip(Flavor::MariaDb, maria), maria);
    }

    #[test]
    fn cursor_carries_gtid_apart_from_ordering() {
        // The set is carried, not ordered: two cursors at the same file:pos are equal and tie,
        // whatever set one of them carries (the ordering coordinate stays file:pos).
        let a = Cursor::from_parts(Flavor::MySql, "binlog.000001".into(), 100);
        let b = a.clone().with_gtid(Some("u:1-5".into()));
        assert_eq!(a, b);
        assert_eq!(a.cmp(&b), Ordering::Equal);
        assert_eq!(a.gtid(), None);
        assert_eq!(b.gtid(), Some("u:1-5"));
        assert_eq!(b.to_string(), "binlog.000001:100[g=u:1-5]");
        // An empty set is not written: the bare `file:pos` is kept.
        assert_eq!(
            a.clone().with_gtid(Some(String::new())).to_string(),
            "binlog.000001:100"
        );
    }

    #[test]
    fn gtid_subset_table() {
        let s = |t: &str| mysql::parse_gtid_set(t);
        // empty saved set is a subset of anything
        assert!(mysql::gtid_subset(&s(""), &s("u:1-5")));
        // range within a range
        assert!(mysql::gtid_subset(&s("u:1-5"), &s("u:1-10")));
        // a gap (4,5) the source does not cover
        assert!(!mysql::gtid_subset(&s("u:1-5"), &s("u:1-3:6-9")));
        // two adjacent intervals cover the range
        assert!(mysql::gtid_subset(&s("u:1-5"), &s("u:1-3:4-6")));
        // single-number interval equals itself
        assert!(mysql::gtid_subset(&s("u:7"), &s("u:7")));
        assert!(!mysql::gtid_subset(&s("u:8"), &s("u:7")));
        // multi-sid: a missing sid breaks it, an extra sid in the source does not
        assert!(!mysql::gtid_subset(&s("u1:1-5,u2:1-2"), &s("u1:1-10")));
        assert!(mysql::gtid_subset(
            &s("u1:1-5,u2:1-2"),
            &s("u1:1-10,u2:1-3")
        ));
        assert!(mysql::gtid_subset(&s("u1:1-5"), &s("u1:1-10,u9:1")));
        // sid is matched case-insensitively (the server prints uuids in upper case)
        assert!(mysql::gtid_subset(&s("U:1-5"), &s("u:1-5")));
        // the same uuid recurring across groups merges its intervals
        assert!(mysql::gtid_subset(&s("u:4-5"), &s("u:1-2,u:3-4,u:5")));
    }

    #[test]
    fn gtid_subset_mariadb_lists() {
        let s = maria::parse_gtid_set;
        // per (domain, server) coverage of a `domain-server-seq` list
        assert!(mysql::gtid_subset(&s("0-1-100"), &s("0-1-100")));
        assert!(mysql::gtid_subset(&s("0-1-50"), &s("0-1-100")));
        assert!(!mysql::gtid_subset(&s("0-1-101"), &s("0-1-100")));
        // An explicit window `d-s-lo-hi` is covered by a high-water mark at or past its end; the
        // single-seq form is a high-water mark (transactions 1..=seq), not a bare point.
        assert!(mysql::gtid_subset(&s("0-1-40-60"), &s("0-1-100")));
        assert!(!mysql::gtid_subset(&s("0-1-40-110"), &s("0-1-100")));
        // a different server is a different key
        assert!(!mysql::gtid_subset(&s("0-2-50"), &s("0-1-100")));
        // multiple domains must each be covered
        assert!(mysql::gtid_subset(
            &s("0-1-50,1-2-10"),
            &s("0-1-100,1-2-10")
        ));
        assert!(!mysql::gtid_subset(
            &s("0-1-50,1-2-11"),
            &s("0-1-100,1-2-10")
        ));
        // empty saved set
        assert!(mysql::gtid_subset(&s(""), &s("0-1-100")));
    }

    /// PR C: the `[g=…]` text → the list `SET @slave_connect_state` takes. One high-water mark
    /// per `domain-server` pair (what the server reads from a list), intervals merged first, and
    /// nothing usable is an error — never an empty list, which the server would answer with a
    /// dump from its oldest binlog.
    #[test]
    fn maria_dump_gtid_list() {
        let list = |t: &str| maria::dump_gtid_list(t).unwrap();
        assert_eq!(list("0-1-100"), "0-1-100");
        // an explicit window goes out as its end: the server's list is a high-water mark too
        assert_eq!(list("0-1-40-60"), "0-1-60");
        // two entries of one pair merge to their highest seq, and pairs keep a stable order
        assert_eq!(list("0-1-3,0-1-10-12"), "0-1-12");
        assert_eq!(list("1-2-5,0-7-9,0-10-1"), "0-10-1,0-7-9,1-2-5");
        // whitespace and a repeated pair are tolerated (the text comes from a saved cursor)
        assert_eq!(list(" 0-1-4 , 0-1-2 "), "0-1-4");
        // Nothing usable: refused, with words that name the GTID list.
        for bad in ["", "   ", "not-a-list", "0-1", "0-1-x", "0-1-0", "0-1-5-3"] {
            let e = match maria::dump_gtid_list(bad) {
                Ok(list) => panic!("{bad:?} accepted as {list:?}"),
                Err(e) => e,
            };
            assert!(
                format!("{e:#}").contains("GTID list"),
                "{bad:?} refused with the wrong words: {e:#}"
            );
        }
    }

    /// The CI red of run 45446296665 (all 15 MariaDB legs): the dump is anchored on a state that
    /// names only the pairs the reader consumed, while the node has written others, and MariaDB
    /// answers such a request by searching for the first transaction of the pair the state omits —
    /// `Could not find GTID state requested by slave in any binlog files`, before strict mode has
    /// any say. So the question the engine asks before anchoring is *coverage of the node's pairs*,
    /// and it is asked in MariaDB's terms: a `domain-server` pair with a transaction in it.
    #[test]
    fn maria_dump_state_covers_every_pair_the_node_wrote() {
        // The cursor the failing legs saved: one window, joined mid-stream, no holes in it.
        let saved = "0-33114-486898-486924";
        // The node wrote only that pair, in either of the two spellings its state prints.
        assert!(maria::dump_state_covers("0-33114-486924", saved));
        assert!(maria::dump_state_covers("0-33114-1-486924", saved));
        // A node that has written nothing has no pair to name; seq 0 names no transaction.
        assert!(maria::dump_state_covers("", saved));
        assert!(maria::dump_state_covers("0-33114-0", saved));
        // A second domain the reader never saw — a writer with its own `gtid_domain_id`, which is
        // what the lifecycle suite's own injector leaves on a server every later job reuses: the
        // request would name only `0-33114`, and the dump would die choosing the binlog file.
        assert!(!maria::dump_state_covers(
            "0-33114-486924,4000000000-33114-7",
            saved
        ));
        // A second server id within the same domain is a second pair, and missing just the same.
        assert!(!maria::dump_state_covers("0-33114-486924,0-33115-2", saved));
        // Name the pair and the anchor is locatable again — the whole-set leg's own shape, which
        // is why that test passes on these same servers: its set grew to include what it injected.
        assert!(maria::dump_state_covers(
            "0-33114-486924,4000000000-33114-7",
            &format!("{saved},4000000000-33114-7")
        ));
        // The bar is the pair, not its height: the node having run ahead of the saved set is what
        // a resume *means*, and the server answers that (the dump starts after the named state).
        assert!(maria::dump_state_covers("0-33114-999999", saved));
    }

    /// The refusal says which pair it refused over: the engine logs this, and a test that expects
    /// one anchor rather than the other reads the same answer. Naming the pair is the difference
    /// between `set_bytes=0` and an operator being able to tell a foreign `gtid_domain_id` from a
    /// set that was never saved at all.
    #[test]
    fn maria_says_which_pair_a_dump_state_does_not_name() {
        let saved = "0-33114-486898-486924";
        assert_eq!(maria::dump_state_unnamed("0-33114-486924", saved), None);
        assert_eq!(maria::dump_state_unnamed("", saved), None);
        assert_eq!(maria::dump_state_unnamed("0-33114-0", saved), None);
        assert_eq!(
            maria::dump_state_unnamed("0-33114-486924,4000000000-33114-7", saved).as_deref(),
            Some("4000000000-33114"),
            "the foreign domain is what the dump thread dies on, so it is what the line names"
        );
        assert_eq!(
            maria::dump_state_unnamed("0-33114-486924,0-33115-2", saved).as_deref(),
            Some("0-33115")
        );
        // A pair the set names but only at seq 0 does not count as named: it claims no
        // transaction, which is the same thing as being absent.
        assert_eq!(
            maria::dump_state_unnamed("0-33114-486924,7-9-3", "0-33114-486924,7-9-0").as_deref(),
            Some("7-9")
        );
    }

    /// The same cursor the failing legs stored reads back through the flavor's own grammar
    /// unchanged, and what the resume query *sends* is one `domain-server-seq` per pair: the
    /// interval form is the engine's storage spelling only, never the packet.
    #[test]
    fn maria_cursor_round_trips_and_the_dump_asks_in_mariadb_syntax() {
        use super::{parse_set, render_set};
        let text = "0-33114-486898-486924";
        assert_eq!(
            render_set(Flavor::MariaDb, &parse_set(Flavor::MariaDb, text)),
            text,
            "the window form does not survive a parse/render round trip"
        );
        let list = maria::dump_gtid_list(text).expect("the saved set renders as a dump list");
        assert_eq!(list, "0-33114-486924");
        // Every entry is `digits-digits-digits`, the only shape the dump thread's parser reads, and
        // the window's low end is gone from the request (it claimed contiguity the server must find).
        for tok in list.split(',') {
            let fields: Vec<&str> = tok.split('-').collect();
            assert_eq!(fields.len(), 3, "{list:?} is not a MariaDB gtid list");
            for f in fields {
                assert!(
                    !f.is_empty() && f.chars().all(|c| c.is_ascii_digit()),
                    "{tok:?} is not a MariaDB gtid list"
                );
            }
        }
        // A set with two pairs keeps two entries, each in that shape.
        let two = maria::dump_gtid_list("0-33114-1-40,4000000000-33114-7-9").unwrap();
        assert_eq!(two, "0-33114-40,4000000000-33114-9");
    }

    /// PR D: the engine's per-transaction merge (`source::merge_gtid`) and the render back to
    /// cursor text (`source::render_set`), per flavor. The merge accepts exactly the stream
    /// event's spellings and refuses anything else without touching the set (the safe
    /// under-claim); the render must round-trip through the same flavor's parse.
    #[test]
    fn gtid_merge_and_render_round_trip() {
        use super::{merge_gtid, render_set};
        let u = "3e11fa47-71ca-11e1-9e33-c80aa9429562";
        // MySQL family: sequential gnos extend in place, a repeat is a no-op, a tagged event
        // merges under its uuid, two intervals render as MySQL prints them.
        let mut set = mysql::GtidSet::new();
        for g in [
            format!("{u}:1"),
            format!("{u}:2"),
            format!("{u}:2"),
            format!("{u}:3:7"), // tagged: uuid:tag:gno
            u.to_uppercase().to_string() + ":9",
        ] {
            assert!(merge_gtid(Flavor::MySql, &mut set, &g), "{g}");
        }
        let junk = [format!("{u}:x"), format!("{u}:")];
        for bad in [
            "".to_string(),
            "u:1".into(),
            "nonsense".into(),
            junk[0].clone(),
            junk[1].clone(),
        ] {
            assert!(
                !merge_gtid(Flavor::MySql, &mut set, &bad),
                "{bad:?} accepted"
            );
        }
        let text = render_set(Flavor::MySql, &set);
        assert_eq!(text, format!("{u}:1-2,{u}:7,{u}:9"));
        // Render → parse is the identity on the intervals.
        assert_eq!(mysql::parse_gtid_set(&text), set);
        // MariaDB: the `domain-server-seq` event text merges densely per pair; the render is
        // the explicit-window form the parse (and `SET @slave_connect_state`) reads back.
        let mut set = mysql::GtidSet::new();
        for g in ["0-1-1", "0-1-2", "0-1-3", "1-2-5"] {
            assert!(merge_gtid(Flavor::MariaDb, &mut set, g), "{g}");
        }
        for bad in ["", "0-1", "0-1-x", "0-1-2-3", "a-b-c"] {
            assert!(
                !merge_gtid(Flavor::MariaDb, &mut set, bad),
                "{bad:?} accepted"
            );
        }
        assert_eq!(render_set(Flavor::MariaDb, &set), "0-1-1-3,1-2-5-5");
        assert_eq!(
            maria::parse_gtid_set(&render_set(Flavor::MariaDb, &set)),
            set
        );
        // A reader that joined mid-stream keeps a window that does not start at 1: the render
        // says exactly that (no high-water over-claim).
        let mut set = mysql::GtidSet::new();
        assert!(merge_gtid(Flavor::MariaDb, &mut set, "0-1-57"));
        assert_eq!(render_set(Flavor::MariaDb, &set), "0-1-57-57");
    }
}
