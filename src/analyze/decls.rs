//! #278 — the follow-up statements of a view definition (owner rulings D1, D8, and the owner's
//! rulings of 2026-12-03).
//!
//! A definition is one `CREATE VIEW` plus its **free-standing follow-up statements**, written as
//! someone would type them by hand (D1: "follow up statements, as if someone would write them
//! manually"), split at top-level `;`. What the grammar **applies** is one thing — an index, in
//! either of the two spellings a dump or a hand-written script uses:
//!
//! ```sql
//! CREATE [UNIQUE|FULLTEXT] INDEX <name> ON <view> (col, ...)
//! ALTER TABLE <view> ADD [UNIQUE|FULLTEXT] {INDEX|KEY} <name> (col, ...)
//! ALTER TABLE <view> ADD [CONSTRAINT <name>] PRIMARY KEY (col, ...)
//! ```
//!
//! Both spellings of one index are read into **the same [`IndexDecl`]** (owner 2026-12-03, lv-super
//! ruling: READING is an accepted input spelling — what lazyview RUNS on the target is unchanged),
//! so editing a definition from one spelling to the other never re-creates the index. The name is
//! required in both spellings, because DROP and CREATE reconcile an index by its name; an unnamed
//! `ADD INDEX` is refused with a message that says so. One `ALTER TABLE` may carry several
//! comma-separated ADD-index clauses (dumps do exactly that), and each of them is read with the
//! same column-list grammar, the same options and the same validation: no more.
//!
//! The third spelling is a different thing: it declares the table's **primary key**, one per view,
//! so it is read into [`ParsedStmt::pk`] rather than into the index set ([`PkDecl`]). What the
//! engine does with it — the column-set rule that accepts it, the one rebuild that applies a
//! reordered one, the record that says it is satisfied — is decided by the target decls module and
//! by the engine's declared-index pass; the grammar only reads it, and refuses what it cannot mean
//! (see [`pk_body`]).
//!
//! Everything else the parser can **read** in a follow-up statement it accepts and **ignores with
//! one WARN** (owner 2026-12-03: "lets allow syntax to work so m2-cdc will be able to finish the
//! job earlier, just log warnings as 'not implemented yet'"):
//!
//! * the other clauses of `ALTER TABLE` — `ADD [COLUMN]` (phase 4, #470),
//!   `ADD CONSTRAINT … FOREIGN KEY` / `CHECK`, `DROP`/`MODIFY`/`CHANGE`/`RENAME`/`ALTER COLUMN`,
//!   and table options — one [`IgnoredClause`] each. An ignored clause is not a declaration: it
//!   re-creates nothing, records no failed index, and says nothing on the view's state row. The
//!   index clauses of the same statement ARE applied (no whole-statement refusal).
//! * the index options lazyview does not implement — `USING BTREE|HASH`, `COMMENT '…'`,
//!   `ALGORITHM=`/`LOCK=`, `VISIBLE`/`INVISIBLE`, `WITH (…)`, `KEY_BLOCK_SIZE`, per-column
//!   `ASC`/`DESC`, a column prefix length `col(N)` — one [`IgnoredClause`] each. The index IS
//!   built from its name, its kind and its columns; a prefix-less column that then exceeds the key
//!   budget fails the build the usual way (#469's failed-declaration record).
//!
//! Three constructs change *which* index a statement declares, so that one index is skipped
//! instead of built under a different meaning — an expression (functional) part, a partial-index
//! `WHERE`, `SPATIAL` — with one WARN and no failed record. Same meaning on every flavor.
//!
//! Only text the parser cannot read at all stays a parse failure: that statement's own
//! [`RefusedDecl`] (#469, owner 2026-12-01: "if we cant get index in first time, log error, forget
//! about it"), which the engine records once and never retries while the statement stands.

use super::*;

/// One index of a view definition: name, kind, and the columns **in the declared order** — the
/// AST every expectations.md case asserts, from either spelling:
/// `CREATE [UNIQUE|FULLTEXT] INDEX <name> ON <view> (cols)` or `ALTER TABLE <view> ADD
/// [UNIQUE|FULLTEXT] {INDEX|KEY} <name> (cols)`.
#[derive(Debug, Clone)]
pub struct IndexDecl {
    pub name: String,
    /// The table (view) the statement names; checked against the view's own name.
    pub table: String,
    pub cols: Vec<String>,
    pub unique: bool,
    pub fulltext: bool,
    /// The statement as written: the error taxonomy quotes it, and the parse result must keep it.
    pub stmt: String,
}

/// The PRIMARY KEY a view definition declares, from the one spelling that says it
/// (`ALTER TABLE <view> ADD [CONSTRAINT <name>] PRIMARY KEY (col, ...)`, owner ruling of
/// 2026-12-03): the columns **in the declared order**, the name `ADD CONSTRAINT` gives the key, and
/// the statement as written.
///
/// A view declares at most one: it is the table's key, not one index among others, so it is not a
/// member of the index set and the target decls module decides what the engine does with it — the
/// column-set rule that accepts it, the one rebuild a reordered one costs, the record that says the
/// table's own key already satisfies it. The grammar only reads it and refuses what it cannot mean
/// (an expression part, a prefix length, a sort order, a `WHERE`: see [`pk_body`]).
#[derive(Debug, Clone)]
pub struct PkDecl {
    /// The table (view) the statement names; checked against the view's own name.
    pub table: String,
    /// `ADD CONSTRAINT <name> PRIMARY KEY`: the name the statement gives the key, if it gives one.
    /// It is **recorded**, never rendered: the physical key keeps lazyview's own name on every
    /// family (lv-super ruling of 2026-12-04), because that name is what `is_engine_key` owns, a
    /// PostgreSQL index name is schema-wide, and a name over 63 bytes the server truncates could
    /// never be recognised again.
    pub name: Option<String>,
    /// The key's columns, in the order written.
    pub cols: Vec<String>,
    /// The clause as written: the record of a refused key quotes it, and its fingerprint is what
    /// makes a changed declaration a new attempt.
    pub stmt: String,
}

/// `name`, `table` and `cols` are the declaration; `stmt` is only the text it was written in (the
/// same rule as [`IndexDecl`]: a definition that adds a `CONSTRAINT` name to the same key, or
/// reformats it, still declares the same key).
impl PartialEq for PkDecl {
    fn eq(&self, other: &PkDecl) -> bool {
        self.table == other.table && self.cols == other.cols && self.name.eq(&other.name)
    }
}

impl Eq for PkDecl {}

/// Two spellings of one index are one declaration (owner 2026-12-03): `name`, `table`, `cols`,
/// `unique` and `fulltext` are the declaration; `stmt` is only the text it was written in.
/// Comparing that too would make a definition that switches spelling a change of the index set —
/// which is exactly what the owner's ruling rules out.
impl PartialEq for IndexDecl {
    fn eq(&self, other: &IndexDecl) -> bool {
        self.name == other.name
            && self.table == other.table
            && self.cols == other.cols
            && self.unique == other.unique
            && self.fulltext == other.fulltext
    }
}

impl Eq for IndexDecl {}

/// Something a follow-up statement says that this build reads and does not act on (owner
/// 2026-12-03: "just log warnings as 'not implemented yet'"). It is not a declaration of the view,
/// so it re-creates nothing, records nothing in `_lazyview_state.failed_indexes`, and leaves
/// `/readyz` and the view's state row exactly as they were. The engine logs [`Self::warning`] once
/// when it reads the definition.
#[derive(Debug, Clone, PartialEq)]
pub struct IgnoredClause {
    /// The view the statement names: the WARN of a clause-level entry begins with it.
    pub view: String,
    /// What was ignored, named for the log line: `USING HASH`, `ADD PRIMARY KEY`, `ADD COLUMN`,
    /// `a SPATIAL index`, `a prefix length total(4)`.
    pub kind: String,
    /// The clause's own text, as written, collapsed to one short line: `ADD COLUMN sig INT`.
    /// Empty for an index option, which the log line names by its own `kind`.
    pub text: String,
    /// Set when the ignored thing belongs to one index — an option of it, or the reason the whole
    /// index is skipped. The index's name, which the log line names.
    pub index: Option<String>,
    /// The index named by [`Self::index`] is not built at all (an expression (functional) part, a
    /// partial-index `WHERE`, `SPATIAL`): its WARN says the index is skipped rather than that one
    /// option of it is ignored.
    pub skip: bool,
}

impl IgnoredClause {
    /// One clause of the statement (an `ALTER TABLE` clause lazyview does not implement yet).
    fn clause(view: &str, kind: &str, text: String) -> IgnoredClause {
        IgnoredClause {
            view: view.to_string(),
            kind: kind.to_string(),
            text,
            index: None,
            skip: false,
        }
    }

    /// One option of the index `index`, which lazyview builds without it.
    fn option(index: &str, kind: String) -> IgnoredClause {
        IgnoredClause {
            view: String::new(),
            kind,
            text: String::new(),
            index: Some(index.to_string()),
            skip: false,
        }
    }

    /// One option of the declared PRIMARY KEY that lazyview does not implement: the same rule as
    /// [`IgnoredClause::option`], with the key's own name in the log line.
    fn pk_option(kind: String) -> IgnoredClause {
        IgnoredClause {
            view: String::new(),
            kind,
            text: String::new(),
            index: Some(PRIMARY_KEY.to_string()),
            skip: false,
        }
    }

    /// The reason the declared key is not declared at all: what the clause asks for is not the key
    /// lazyview builds (an expression part, a prefix length, a sort order, a `WHERE`), so the view
    /// keeps the key the engine derived. One WARN, no failed record — the sibling of a skipped
    /// index.
    fn pk_skipped(why: String) -> IgnoredClause {
        IgnoredClause {
            view: String::new(),
            kind: why,
            text: String::new(),
            index: Some(PRIMARY_KEY.to_string()),
            skip: true,
        }
    }

    /// The reason the whole index `index` is skipped: it would be a different index than the one
    /// lazyview knows how to build, so nothing is built for it (owner 2026-12-03: "skip that one
    /// index with one WARN (no failed record)").
    fn skipped(index: &str, kind: String) -> IgnoredClause {
        IgnoredClause {
            view: String::new(),
            kind,
            text: String::new(),
            index: Some(index.to_string()),
            skip: true,
        }
    }

    /// The WARN the engine logs when it reads the definition. One per ignored thing, in the shapes
    /// the owner ruled (2026-12-03): `<view>: not implemented yet: <clause kind> (<short clause
    /// text>) is ignored` for a clause of an `ALTER TABLE`, `not implemented yet: <option> on index
    /// <name> is ignored` for an index option, and the same line for an index that is skipped whole,
    /// saying that it is skipped instead of that it is ignored. A declared key says the same two
    /// things about itself: `… on the declared PRIMARY KEY is ignored`, and `… in the declared
    /// PRIMARY KEY: no key is declared`.
    pub fn warning(&self) -> String {
        match &self.index {
            Some(i) if i == PRIMARY_KEY && self.skip => format!(
                "not implemented yet: {} in {i}: no key is declared",
                self.kind
            ),
            Some(i) if i == PRIMARY_KEY => {
                format!("not implemented yet: {} on {i} is ignored", self.kind)
            }
            Some(i) if self.skip => {
                format!(
                    "not implemented yet: {} on index {i}: the index is skipped",
                    self.kind
                )
            }
            Some(i) => format!("not implemented yet: {} on index {i} is ignored", self.kind),
            None => format!(
                "{}: not implemented yet: {} ({}) is ignored",
                self.view, self.kind, self.text
            ),
        }
    }
}

/// A follow-up statement this view cannot take (#278, the owner's failure rule of 2026-12-01: "if
/// we cant get index in first time, log error, forget about it"): the grammar refused it, or it
/// names another table, the engine's namespace or a column the view does not define. It is not a
/// declaration of the view, so the view is planned and maintained without it; the engine records
/// the refusal once, under [`RefusedDecl::name`], and never retries it while the statement stands.
#[derive(Debug, Clone, PartialEq)]
pub struct RefusedDecl {
    /// The index (or column) the statement names, as far as its words say: the record's key.
    pub name: String,
    /// The statement as written.
    pub stmt: String,
    pub reason: String,
}

impl RefusedDecl {
    fn new(stmt: &str, reason: String) -> RefusedDecl {
        // `CREATE [UNIQUE|FULLTEXT|…] INDEX <name>`: the word after the keyword; a statement too
        // broken to have one is recorded under its own text.
        let words: Vec<&str> = stmt.split_whitespace().collect();
        let after = |k: &str| {
            let i = words.iter().position(|w| w.eq_ignore_ascii_case(k))?;
            let next = words.get(i + 1)?;
            Some(
                next.trim_matches(|c| c == '`' || c == '"' || c == '(')
                    .to_string(),
            )
        };
        RefusedDecl {
            name: after("INDEX")
                .filter(|n| !n.is_empty())
                .unwrap_or_else(|| stmt.to_string()),
            stmt: stmt.to_string(),
            reason,
        }
    }

    /// One clause of a multi-clause `ALTER TABLE` the parser read and refused (an unnamed
    /// `ADD INDEX`): the clause is that clause's failure, never the statement's — the other
    /// clauses of the same statement still declare their indexes.
    fn clause(text: &str, reason: String) -> RefusedDecl {
        RefusedDecl {
            name: text.to_string(),
            stmt: text.to_string(),
            reason,
        }
    }
}

/// What one follow-up statement gives up: the indexes it declares, in the order written, the
/// primary key it declares (at most one, in the whole definition), the clauses this build reads and
/// ignores, and the clauses it refuses.
#[derive(Debug, Default)]
pub(crate) struct ParsedStmt {
    decls: Vec<IndexDecl>,
    pk: Option<PkDecl>,
    ignored: Vec<IgnoredClause>,
    refused: Vec<RefusedDecl>,
}

/// The subset the user grammar applies, quoted in every refusal. The plain `CREATE INDEX` and
/// `ADD INDEX` spellings come first and verbatim: E8 (c) asks that a refusal name the statement
/// type it refuses (`last_error must name "CREATE INDEX"`), and a refusal that only ever spells
/// the bracketed form names a string the user never wrote. The rest of the sentence says what
/// lazyview does with everything else the script carries (owner 2026-12-03): reads it, ignores it,
/// and logs one `not implemented yet` warning.
const SUPPORTED: &str = "the supported subset is CREATE INDEX name ON <view> (col, ...) — with \
                        UNIQUE or FULLTEXT after CREATE — ALTER TABLE <view> ADD INDEX name \
                        (col, ...) — with UNIQUE or FULLTEXT after ADD, and KEY for INDEX — and \
                        ALTER TABLE <view> ADD [CONSTRAINT name] PRIMARY KEY (col, ...); every \
                        other clause lazyview can read it accepts and ignores with a `not \
                        implemented yet` warning, and it builds no index for an index it cannot \
                        mean (a SPATIAL index, an expression (functional) part, a partial-index \
                        WHERE)";

/// The refusal of a follow-up statement: the statement, the offending construct, the subset.
fn refusal(stmt: &str, what: &str) -> anyhow::Error {
    anyhow!("unsupported statement `{stmt}`: {what}. {SUPPORTED}")
}

/// The text of `def` up to and including the top-level `;` that ends its first statement,
/// trimmed (#471): what a one-statement definition written with its `;` was before a follow-up
/// statement was appended to it. `None` when no top-level `;` ends the first statement.
pub(crate) fn first_statement_terminated(def: &str) -> Option<String> {
    let tokens = crate::analyze::parse::tokenize(def).ok()?;
    let text = crate::analyzer::Text::new(def, tokens.clone());
    let first = tokens.first()?;
    let mut depth = 0i32;
    for t in &tokens {
        match t.token {
            Token::LParen => depth += 1,
            Token::RParen => depth -= 1,
            Token::SemiColon if depth <= 0 => {
                return text.text(first, t).map(|s| s.trim().to_string());
            }
            _ => {}
        }
    }
    None
}

/// The statements of a definition script: split at top-level `;` (a `;` inside parentheses or a
/// string literal is not top-level: the tokenizer already knows both), with comments and blank
/// statements dropped. The first is the view itself; the rest are the declarations.
pub(crate) fn split_statements(def: &str) -> Result<Vec<String>> {
    let tokens = crate::analyze::parse::tokenize(def)?;
    let text = crate::analyzer::Text::new(def, tokens.clone());
    let mut out = Vec::new();
    let mut start: Option<&TokenWithSpan> = None;
    let mut depth = 0i32;
    for t in &tokens {
        match t.token {
            Token::LParen => depth += 1,
            Token::RParen => depth -= 1,
            Token::SemiColon if depth <= 0 => {
                if let Some(a) = start.take() {
                    if let Some(b) = prev_significant(&tokens, t) {
                        if let Some(s) = text.text(a, b) {
                            let s = s.trim();
                            if !s.is_empty() {
                                out.push(s.to_string());
                            }
                        }
                    }
                }
                continue;
            }
            _ => {}
        }
        if start.is_none() && !matches!(t.token, Token::Whitespace(_)) {
            start = Some(t);
        }
    }
    if let Some(a) = start {
        if let Some(b) = tokens
            .iter()
            .rev()
            .find(|t| !matches!(t.token, Token::Whitespace(_)))
        {
            if let Some(s) = text.text(a, b) {
                let s = s.trim();
                if !s.is_empty() {
                    out.push(s.to_string());
                }
            }
        }
    }
    Ok(out)
}

/// The last token before `t` that is not whitespace (the end of a statement's text).
fn prev_significant<'a>(
    tokens: &'a [TokenWithSpan],
    t: &TokenWithSpan,
) -> Option<&'a TokenWithSpan> {
    let end = tokens.iter().position(|x| std::ptr::eq(x, t))?;
    tokens[..end]
        .iter()
        .rev()
        .find(|x| !matches!(x.token, Token::Whitespace(_)))
}

/// Whether a split statement carries nothing (only comments or whitespace): not a declaration.
pub(crate) fn is_empty_statement(s: &str) -> bool {
    s.trim().is_empty()
}

/// A definition's follow-up statements as declarations, in the order written: the engine's view
/// of what a slot must have on its targets (#278). Statements the grammar refuses never reach a
/// slot (the definition parser refuses it first), so a statement that fails to parse here
/// carries no declaration and is skipped.
pub fn parsed_decls(def: &str) -> Vec<IndexDecl> {
    split_statements(def)
        .unwrap_or_default()
        .into_iter()
        .skip(1)
        .filter(|s| !is_empty_statement(s))
        .filter_map(|s| parse_decl(&s).ok())
        .flat_map(|p| p.decls)
        .collect()
}

/// One follow-up statement (without its trailing `;`) as the indexes it declares plus what it
/// ignores and refuses, or the refusal of the statement itself: the text this parser cannot read
/// at all.
pub(crate) fn parse_decl(stmt: &str) -> Result<ParsedStmt> {
    let tokens = crate::analyze::parse::tokenize(stmt)?;
    let mut c = Cur { t: &tokens, i: 0 };
    c.ws();
    if c.kw("CREATE") {
        c.i += 1;
        parse_index(&mut c, stmt)
    } else if c.kw("ALTER") {
        c.i += 1;
        parse_alter(&mut c, stmt)
    } else {
        let w = c.peek_word().unwrap_or_default();
        Err(refusal(
            stmt,
            &format!("a follow-up statement must declare an index, not start with `{w}`"),
        ))
    }
}

/// `CREATE [UNIQUE|FULLTEXT] INDEX [IF NOT EXISTS] <name> ON <table> [USING …] (cols) [options]`.
fn parse_index(c: &mut Cur, stmt: &str) -> Result<ParsedStmt> {
    let mut unique = false;
    let mut fulltext = false;
    // `SPATIAL` changes WHICH index this is, so the index is skipped (one WARN, no failed
    // record); the statement is still read to its end.
    let mut skip = None;
    loop {
        c.ws();
        if c.kw("UNIQUE") {
            unique = true;
        } else if c.kw("FULLTEXT") {
            fulltext = true;
        } else if c.kw("SPATIAL") {
            skip = Some("a SPATIAL index".to_string());
        } else {
            break;
        }
        c.i += 1;
    }
    if !c.kw("INDEX") && !c.kw("KEY") {
        return Err(refusal(stmt, "expected INDEX after CREATE"));
    }
    c.i += 1;
    c.ws();
    if c.kw("IF") {
        c.i += 1;
        c.ws();
        if c.kw("NOT") {
            c.i += 1;
            c.ws();
        }
        if !c.kw("EXISTS") {
            return Err(refusal(stmt, "expected EXISTS after IF NOT"));
        }
        c.i += 1;
    }
    let name = c.ident(stmt, "an index name")?;
    c.ws();
    if !c.kw("ON") {
        return Err(refusal(stmt, "expected ON before the table of the index"));
    }
    c.i += 1;
    let table = c.qualified(stmt)?;
    let mut out = ParsedStmt::default();
    let cols = index_body(c, stmt, &name, &mut skip, &mut out)?;
    // Nothing may follow the statement: the same rule `parse_sql` enforces for a SELECT
    // (src/analyze.rs:52-58 — a statement that does not end at EOF is an error, not a shrug).
    c.finish(stmt)?;
    if let Some(why) = skip {
        return Ok(out.skipped(&name, why));
    }
    out.decls.push(IndexDecl {
        name,
        table,
        cols,
        unique,
        fulltext,
        stmt: stmt.to_string(),
    });
    Ok(out)
}

/// `ALTER TABLE <view> <clause> [, <clause>] …` (#278, owner 2026-12-03). Every clause lazyview
/// can read is either an index — the only thing it applies — or one clause it accepts and ignores
/// with a single WARN. The index clauses of a statement that also carries an ignored clause ARE
/// applied: an ignored clause never takes the statement down.
fn parse_alter(c: &mut Cur, stmt: &str) -> Result<ParsedStmt> {
    c.ws();
    if !c.kw("TABLE") {
        return Err(refusal(stmt, "expected TABLE after ALTER"));
    }
    c.i += 1;
    let table = c.qualified(stmt)?;
    let mut out = ParsedStmt::default();
    loop {
        parse_alter_clause(c, stmt, &table, &mut out)?;
        c.ws();
        if !c.eat(Token::Comma) {
            break;
        }
    }
    c.finish(stmt)?;
    Ok(out)
}

/// One comma-separated clause of an `ALTER TABLE` on the view.
fn parse_alter_clause(c: &mut Cur, stmt: &str, table: &str, out: &mut ParsedStmt) -> Result<()> {
    let start = c.mark();
    let mut constraint: Option<String> = None;
    if c.kw("ADD") {
        c.i += 1;
        c.ws();
        if c.kw("CONSTRAINT") {
            c.i += 1;
            c.ws();
            // `ADD CONSTRAINT [name] <kind> …`: the name is there unless a clause-kind word
            // follows the keyword.
            if !c.clause_kind_word() {
                constraint = Some(c.ident(stmt, "a constraint name")?);
                c.ws();
            }
        }
        c.ws();
        // The declared PRIMARY KEY: `ADD [CONSTRAINT n] PRIMARY KEY (cols)`, the one spelling that
        // names the table's key (owner ruling of 2026-12-03). Read as a declaration, not ignored.
        if c.kw("PRIMARY") {
            return parse_add_primary_key(c, stmt, table, constraint, start, out);
        }
        // The ADD clauses that are not an index: each is read, and ignored with one WARN.
        if c.kw("FOREIGN") {
            return {
                c.ignore(stmt, table, "ADD FOREIGN KEY", start, out);
                Ok(())
            };
        }
        if c.kw("CHECK") {
            return {
                c.ignore(stmt, table, "ADD CHECK", start, out);
                Ok(())
            };
        }
        if c.kw("COLUMN") {
            return {
                c.ignore(stmt, table, "ADD COLUMN", start, out);
                Ok(())
            };
        }
        let (mut unique, mut fulltext) = (false, false);
        let mut skip: Option<String> = None;
        loop {
            c.ws();
            if c.kw("UNIQUE") {
                unique = true;
            } else if c.kw("FULLTEXT") {
                fulltext = true;
            } else if c.kw("SPATIAL") {
                skip = Some("a SPATIAL index".to_string());
            } else {
                break;
            }
            c.i += 1;
        }
        c.ws();
        if !(unique || fulltext || skip.is_some() || c.kw("INDEX") || c.kw("KEY")) {
            // `ADD [COLUMN] col type …` / `ADD (col type, …)`: phase 4 (#470).
            return {
                c.ignore(stmt, table, "ADD COLUMN", start, out);
                Ok(())
            };
        }
        if c.kw("INDEX") || c.kw("KEY") {
            c.i += 1;
        }
        c.ws();
        // The name is REQUIRED: DROP and CREATE reconcile an index by its name, and an unnamed
        // one cannot be reconciled at all. `ADD CONSTRAINT <name> [UNIQUE] [INDEX] (…)` names it
        // with the constraint symbol; otherwise the word after INDEX/KEY is it, and its absence is
        // refused as its own clause, so the other clauses of the same statement still declare their
        // indexes.
        let lparen = matches!(c.t.get(c.i).map(|t| &t.token), Some(Token::LParen));
        let unnamed = constraint.is_none() && lparen;
        let name = if unnamed {
            "(unnamed)".to_string()
        } else if lparen {
            constraint.expect("a clause with no name after INDEX has a CONSTRAINT name")
        } else {
            c.ident(stmt, "an index name")?
        };
        let cols = index_body(c, stmt, &name, &mut skip, out)?;
        let text = clause_text(stmt, c.t, start, c.i);
        if unnamed {
            out.ignored
                .retain(|i| i.index.as_deref() != Some("(unnamed)"));
            out.refused.push(RefusedDecl::clause(
                &text,
                format!(
                    "an index must be named: `{text}` declares no index name (lazyview reconciles \
                     an index by its name, so an unnamed one can never be dropped or re-created)"
                ),
            ));
            return Ok(());
        }
        if let Some(why) = skip {
            out.skip_index(&name, why);
            return Ok(());
        }
        out.decls.push(IndexDecl {
            name,
            table: table.to_string(),
            cols,
            unique,
            fulltext,
            stmt: text,
        });
        return Ok(());
    }
    if c.kw("DROP") {
        c.i += 1;
        c.ws();
        let kind = if c.kw("PRIMARY") {
            "DROP PRIMARY KEY"
        } else if c.kw("FOREIGN") {
            "DROP FOREIGN KEY"
        } else if c.kw("INDEX") || c.kw("KEY") {
            "DROP INDEX"
        } else if c.kw("CHECK") {
            "DROP CHECK"
        } else if c.kw("CONSTRAINT") {
            "DROP CONSTRAINT"
        } else {
            // `DROP col_name`: MySQL's bare form.
            "DROP COLUMN"
        };
        return {
            c.ignore(stmt, table, kind, start, out);
            Ok(())
        };
    }
    if c.kw("MODIFY") {
        return {
            c.ignore(stmt, table, "MODIFY COLUMN", start, out);
            Ok(())
        };
    }
    if c.kw("CHANGE") {
        return {
            c.ignore(stmt, table, "CHANGE COLUMN", start, out);
            Ok(())
        };
    }
    if c.kw("RENAME") {
        c.i += 1;
        c.ws();
        let kind = if c.kw("COLUMN") {
            "RENAME COLUMN"
        } else {
            "RENAME TABLE"
        };
        return {
            c.ignore(stmt, table, kind, start, out);
            Ok(())
        };
    }
    if c.kw("ALTER") {
        return {
            c.ignore(stmt, table, "ALTER COLUMN", start, out);
            Ok(())
        };
    }
    // A table option: `ENGINE=…`, `COMMENT='…'`, `DEFAULT CHARSET=…`, `ROW_FORMAT=…`, the
    // `STATS_…` family, and `ALGORITHM=` / `LOCK=` — assertions about one DDL, which lazyview's
    // own DDL states for itself (online-ddl-research.md). Read, and ignored.
    if let Some(kind) = c.table_option() {
        return {
            c.ignore(stmt, table, &kind, start, out);
            Ok(())
        };
    }
    let w = c.peek_word().unwrap_or_default();
    Err(refusal(
        stmt,
        &format!("the clause `{w}` of ALTER TABLE is text this parser cannot read at all"),
    ))
}

/// What the option and skip WARNs of a declared key call it in their log line: not an index, so it
/// is not named like one.
const PRIMARY_KEY: &str = "the declared PRIMARY KEY";

/// `ADD [CONSTRAINT <name>] PRIMARY KEY [USING …] (col, …) [options]` — the one spelling of a
/// declared key (owner ruling of 2026-12-03), and one per statement: a second key clause of the same
/// statement is that clause's own failure, never the statement's, exactly as an unnamed
/// `ADD INDEX` is.
///
/// The `CONSTRAINT` name is kept on the declaration and **recorded**, never rendered: the physical
/// key keeps lazyview's own name on every family (lv-super ruling of 2026-12-04 — that name is what
/// the engine owns, a PostgreSQL index name is schema-wide, and a name the server truncates at 63
/// bytes could never be recognised again).
fn parse_add_primary_key(
    c: &mut Cur,
    stmt: &str,
    table: &str,
    constraint: Option<String>,
    start: usize,
    out: &mut ParsedStmt,
) -> Result<()> {
    c.i += 1; // PRIMARY
    c.ws();
    if !c.kw("KEY") {
        let w = c.peek_word().unwrap_or_default();
        return Err(refusal(
            stmt,
            &format!("PRIMARY must be followed by KEY, found `{w}`"),
        ));
    }
    c.i += 1; // KEY
    let (cols, why) = pk_body(c, stmt, out)?;
    let text = clause_text(stmt, c.t, start, c.i);
    if let Some(why) = why {
        // The clause asks for something that is not the key lazyview builds: one WARN, and the view
        // keeps the key the engine derived. The options of a key that is not declared are noise
        // beside the reason it is not (the same rule as a skipped index).
        out.ignored
            .retain(|i| i.index.as_deref() != Some(PRIMARY_KEY));
        out.ignored.push(IgnoredClause::pk_skipped(why));
        return Ok(());
    }
    if out.pk.is_some() {
        out.refused.push(RefusedDecl::clause(
            &text,
            "a view declares one PRIMARY KEY: this statement declares a second one (the key that \
             stands is the first one written)"
                .to_string(),
        ));
        return Ok(());
    }
    out.pk = Some(PkDecl {
        table: table.to_string(),
        name: constraint,
        cols,
        stmt: text,
    });
    Ok(())
}

/// The `[USING …] (col, …) [options]` of a declared key. Returns its columns in the order written,
/// with `Some(reason)` when the clause does not declare the key lazyview can build — the reason the
/// one WARN says, and the whole clause's, never one part's.
///
/// The key is rendered inline in the shadow's `CREATE TABLE` over the **whole columns** of the view,
/// so what changes which key this is cannot be built under a different meaning: an expression
/// (functional) part, a prefix length `col(4)`, a per-column `ASC`/`DESC`, a partial-index `WHERE`.
/// What does not change it — `USING BTREE|HASH`, `COMMENT`, `KEY_BLOCK_SIZE`, `VISIBLE`,
/// `ALGORITHM=`/`LOCK=`, `WITH (…)` — is read and ignored with one WARN each, exactly as an option of
/// a declared index is. Text that is none of these (a stray `,`, an empty list, no list at all) is
/// the statement's own refusal, as the index grammar refuses it.
fn pk_body(c: &mut Cur, stmt: &str, out: &mut ParsedStmt) -> Result<(Vec<String>, Option<String>)> {
    const PK: &str = "PRIMARY KEY";
    // MySQL writes the index method either before the column list or after it.
    c.mark();
    if c.kw("USING") {
        c.i += 1;
        let m = c.ident(stmt, "BTREE or HASH after USING")?;
        out.ignored
            .push(IgnoredClause::pk_option(format!("USING {m}")));
    }
    c.ws();
    if !c.eat(Token::LParen) {
        return Err(refusal(
            stmt,
            "expected the column list `(...)` of the PRIMARY KEY",
        ));
    }
    let mut cols: Vec<String> = Vec::new();
    let mut skip: Option<String> = None;
    loop {
        c.ws();
        if c.eat(Token::RParen) {
            break;
        }
        if !cols.is_empty() && !c.eat(Token::Comma) {
            return Err(refusal(
                stmt,
                "expected `,` between the columns of the PRIMARY KEY, or the `)` that closes the \
                 list",
            ));
        }
        c.ws();
        if c.eat(Token::RParen) {
            return Err(refusal(
                stmt,
                "the column list has an empty entry (a stray `,` before the `)`)",
            ));
        }
        if matches!(c.t.get(c.i).map(|t| &t.token), Some(Token::LParen)) {
            take(&mut skip, "an expression (functional) PRIMARY KEY part");
            c.i = c.close(stmt, c.i)?;
        } else {
            let from = c.mark();
            let col = c.ident(stmt, "a column name")?;
            c.ws();
            if matches!(c.t.get(c.i).map(|t| &t.token), Some(Token::LParen)) {
                let end = c.close(stmt, c.i)?;
                let written = clause_text(stmt, c.t, from, end);
                take(&mut skip, &format!("a prefix length {written}"));
                c.i = end;
            }
            cols.push(col);
        }
        c.ws();
        if c.kw("ASC") || c.kw("DESC") {
            let w = c.peek_word().unwrap_or_default();
            take(&mut skip, &format!("a {w} sort order"));
            c.i += 1;
        }
    }
    if cols.is_empty() && skip.is_none() {
        return Err(refusal(stmt, "the column list of the PRIMARY KEY is empty"));
    }
    index_options(c, stmt, PK, &mut skip, out, true)?;
    Ok((cols, skip))
}

/// The `[USING …] (cols)` list of one index clause plus the options that follow it — the same
/// grammar for both spellings, and on every flavor.
///
/// * `skip` carries the reason this index cannot be built as written (a functional part, a
///   partial-index `WHERE`): set it and the caller builds no index for the clause, with one WARN.
///   The statement is still read to its end.
/// * every option lazyview does not implement is collected in `out` as one ignored option: the
///   index is still built from its name, its kind and its columns.
fn index_body(
    c: &mut Cur,
    stmt: &str,
    name: &str,
    skip: &mut Option<String>,
    out: &mut ParsedStmt,
) -> Result<Vec<String>> {
    // MySQL writes the index method either before the column list or after it.
    c.mark();
    if c.kw("USING") {
        c.i += 1;
        let m = c.ident(stmt, "BTREE or HASH after USING")?;
        out.ignored
            .push(IgnoredClause::option(name, format!("USING {m}")));
    }
    c.ws();
    if !c.eat(Token::LParen) {
        return Err(refusal(
            stmt,
            "expected the column list `(...)` of the index",
        ));
    }
    let mut cols: Vec<String> = Vec::new();
    loop {
        c.ws();
        // The list closes with `)`. Otherwise, from the second column on, the separator is exactly
        // one `,` — and a column must follow it: `(total,)` and `(a,, b)` are refused, not ignored
        // (E8 (c)).
        if c.eat(Token::RParen) {
            break;
        }
        if !cols.is_empty() && !c.eat(Token::Comma) {
            return Err(refusal(
                stmt,
                "expected `,` between the columns of the index, or the `)` that closes the list",
            ));
        }
        c.ws();
        if c.eat(Token::RParen) {
            return Err(refusal(
                stmt,
                "the column list has an empty entry (a stray `,` before the `)`)",
            ));
        }
        if matches!(c.t.get(c.i).map(|t| &t.token), Some(Token::LParen)) {
            // An expression (functional) part: not a column of the view, so the index it declares
            // is not the index lazyview can build. The group is read over and the index skipped.
            take(skip, "an expression (functional) index part");
            c.i = c.close(stmt, c.i)?;
        } else {
            let from = c.mark();
            let col = c.ident(stmt, "a column name")?;
            c.ws();
            if matches!(c.t.get(c.i).map(|t| &t.token), Some(Token::LParen)) {
                // A prefix length `col(N)`: the whole column is indexed, which is what the
                // option's absence means here; the target's key-budget check is the one that
                // answers for the wider key (#469's failed-declaration record).
                let end = c.close(stmt, c.i)?;
                let written = clause_text(stmt, c.t, from, end);
                out.ignored.push(IgnoredClause::option(
                    name,
                    format!("a prefix length {written}"),
                ));
                c.i = end;
            }
            cols.push(col);
        }
        c.ws();
        if c.kw("ASC") || c.kw("DESC") {
            let w = c.peek_word().unwrap_or_default();
            out.ignored
                .push(IgnoredClause::option(name, format!("a {w} sort order")));
            c.i += 1;
        }
    }
    if cols.is_empty() && skip.is_none() {
        return Err(refusal(stmt, "the column list of the index is empty"));
    }
    index_options(c, stmt, name, skip, out, false)?;
    Ok(cols)
}

/// The options MySQL writes after an index's column list. Every one of them is something lazyview
/// does not implement (owner 2026-12-03: "allow syntax … warnings"), so each is read, collected as
/// one ignored option, and the index is built from its name, kind and columns without it. Text
/// that is none of these options is not something the parser can read: the statement is refused
/// (#469's record).
fn index_options(
    c: &mut Cur,
    stmt: &str,
    name: &str,
    skip: &mut Option<String>,
    out: &mut ParsedStmt,
    pk: bool,
) -> Result<()> {
    // The WARN of an option names what it belongs to: an index by its name, the key by its own.
    let ignored = |kind: String| {
        if pk {
            IgnoredClause::pk_option(kind)
        } else {
            IgnoredClause::option(name, kind)
        }
    };
    loop {
        c.ws();
        let Some(i) = c.t.get(c.i) else { break };
        if matches!(i.token, Token::SemiColon | Token::Comma) {
            break;
        }
        if c.kw("USING") {
            c.i += 1;
            let m = c.ident(stmt, "BTREE or HASH after USING")?;
            out.ignored.push(ignored(format!("USING {m}")));
        } else if c.kw("COMMENT") {
            c.i += 1;
            let _ = c.ident(stmt, "the text of the index COMMENT")?;
            out.ignored.push(ignored("an index COMMENT".to_string()));
        } else if c.kw("KEY_BLOCK_SIZE") {
            c.i += 1;
            c.eat_eq();
            let _ = c.eat_value();
            out.ignored.push(ignored("KEY_BLOCK_SIZE".to_string()));
        } else if c.kw("VISIBLE") || c.kw("INVISIBLE") {
            let w = c.peek_word().unwrap_or_default();
            out.ignored.push(ignored(w.clone()));
            c.i += 1;
        } else if c.kw("ALGORITHM") || c.kw("LOCK") {
            let w = c.peek_word().unwrap_or_default();
            c.i += 1;
            c.eat_eq();
            let v = c.peek_word().unwrap_or_default();
            let _ = c.eat_value();
            out.ignored.push(ignored(format!("{w}={v}")));
        } else if c.kw("WITH") {
            // `WITH (…)` storage options, and MySQL's `WITH PARSER <name>`.
            c.i += 1;
            c.ws();
            if matches!(c.t.get(c.i).map(|t| &t.token), Some(Token::LParen)) {
                c.i = c.close(stmt, c.i)?;
            } else {
                let _ = c.eat_value();
            }
            out.ignored
                .push(ignored("WITH storage options".to_string()));
        } else if c.kw("WHERE") {
            // A partial index is a different index, not the same one with an option left out; a
            // partial key is not a table's key at all.
            take(skip, "a partial-index WHERE clause");
            c.i = c.end_of_clause();
        } else {
            return Err(refusal(
                stmt,
                &format!(
                    "trailing garbage after the closing `)`: `{}`",
                    c.t[c.i].token
                ),
            ));
        }
    }
    Ok(())
}

/// Records the first reason an index cannot be built as written; a second one adds no second WARN
/// for the same index (owner 2026-12-03: one WARN for the index that is skipped).
fn take(skip: &mut Option<String>, why: &str) {
    if skip.is_none() {
        *skip = Some(why.to_string());
    }
}

impl ParsedStmt {
    /// The statement declared no index at all, and its one WARN says why: the options of an index
    /// that is not built are noise beside the reason it is not.
    fn skipped(mut self, name: &str, why: String) -> ParsedStmt {
        self.decls.clear();
        self.ignored.retain(|i| i.index.as_deref() != Some(name));
        self.ignored.push(IgnoredClause::skipped(name, why));
        self
    }

    /// The one index clause of an `ALTER TABLE` that turns out to declare an index lazyview cannot
    /// mean: the same rule as a skipped `CREATE INDEX`, for that clause's index only.
    fn skip_index(&mut self, name: &str, why: String) {
        if let Some(i) = self.decls.iter().position(|d| d.name == name) {
            self.decls.remove(i);
        }
        self.ignored.retain(|i| i.index.as_deref() != Some(name));
        self.ignored.push(IgnoredClause::skipped(name, why));
    }
}

/// The cross-checks one declaration must pass before it reaches the planner: it names its own
/// view, stays out of the engine's `_lv_*` namespace, and only indexes columns the view actually
/// defines (E3, E10). `cols` comes from [`view_column_names`]: the definition's column list when
/// it has one, else the SELECT's output names; empty when neither can name them statically
/// (`SELECT *`, an expression without an alias): the check then cannot be honest and is skipped —
/// the engine re-checks it against the layout of the real build. A failure refuses this
/// declaration alone ([`RefusedDecl`]), never the view.
fn check(view: &str, cols: &[String], d: &IndexDecl) -> Result<()> {
    if !d.table.eq_ignore_ascii_case(view) {
        bail!(
            "{} names table `{}`, but the definition creates view `{view}`: a follow-up \
             statement must name the view itself",
            d.stmt,
            d.table,
        );
    }
    if d.name.starts_with("_lv_") {
        return Err(refusal(
            &d.stmt,
            &format!(
                "the index name `{}` is in the engine's reserved `_lv_*` namespace (its keys are \
                 the engine's own)",
                d.name
            ),
        ));
    }
    for col in &d.cols {
        if col.starts_with("_lv_") {
            return Err(refusal(
                &d.stmt,
                &format!(
                    "the column `{col}` is in the engine's reserved `_lv_*` namespace (its \
                     columns are invisible and not the user's to index)"
                ),
            ));
        }
        if !cols.is_empty() && !cols.iter().any(|v| v.eq_ignore_ascii_case(col)) {
            return Err(refusal(
                &d.stmt,
                &format!(
                    "the view `{view}` does not define column `{col}`; its columns are ({}) (a \
                     generated column is not one of them: lazyview reads ALTER TABLE … ADD COLUMN \
                     and builds nothing from it yet — phase 4, #470)",
                    cols.join(", "),
                ),
            ));
        }
    }
    Ok(())
}

/// The follow-up statements of a script split into the declarations the view takes, the ones it
/// refuses, and the clauses it reads and ignores (#278, owner 2026-12-01 and 2026-12-03):
/// `parsed` holds each statement's parse, the view's columns come from [`view_column_names`]
/// (the definition's column list, else `query`), and every failure — the grammar's or a
/// cross-check's — refuses its own statement (or, for an unnamed `ADD INDEX`, its own clause)
/// only. An ignored clause belongs to none of the view's three other lists: it is a WARN and
/// nothing else.
pub(crate) fn accept(
    view: &str,
    columns: &[String],
    query: &Query,
    parsed: Vec<(String, Result<ParsedStmt>)>,
) -> (
    Vec<IndexDecl>,
    Option<PkDecl>,
    Vec<RefusedDecl>,
    Vec<IgnoredClause>,
) {
    let mut refused = Vec::new();
    let mut ignored = Vec::new();
    let mut decls = Vec::with_capacity(parsed.len());
    let mut pk: Option<PkDecl> = None;
    for (s, r) in parsed {
        match r {
            Ok(p) => {
                decls.extend(p.decls);
                ignored.extend(p.ignored);
                refused.extend(p.refused);
                // One key per view: the first statement that declares one is the view's, a later one
                // is that statement's own failure (the key it did not get is in its record).
                match (pk.take(), p.pk) {
                    (None, p) => pk = p,
                    (kept @ Some(_), None) => pk = kept,
                    (kept @ Some(_), Some(later)) => {
                        let kept_pk = kept.as_ref().expect("bound by the pattern above");
                        refused.push(RefusedDecl::clause(
                            &later.stmt,
                            format!(
                                "a view declares one PRIMARY KEY: {} already declares it as ({}); \
                                 this statement declares another",
                                kept_pk.stmt,
                                kept_pk.cols.join(", ")
                            ),
                        ));
                        // The key that stands is the one written first: the later statement's own
                        // failure costs it its own clause, nothing else.
                        pk = kept;
                    }
                }
            }
            Err(e) => refused.push(RefusedDecl::new(
                &s,
                format!("{:#}", e.context(format!("the follow-up statement `{s}`"))),
            )),
        }
    }
    // The view's own columns, from the `CREATE VIEW (a, b, …)` list when the script gives one
    // (#543) — the key's columns are cross-checked against exactly the set the index declarations
    // are, so a column-list view cannot have its key accepted over a name the view does not define.
    let cols = view_column_names(columns, query);
    let mut checked = Vec::new();
    if let Some(p) = pk.take() {
        match check_pk(view, &cols, &p) {
            Ok(()) => pk = Some(p),
            Err(e) => checked.push(RefusedDecl::new(&p.stmt, format!("{e:#}"))),
        }
    }
    let (mut kept, mut checked_decls) = (Vec::with_capacity(decls.len()), Vec::new());
    for d in decls {
        match check(view, &cols, &d) {
            Ok(()) => kept.push(d),
            Err(e) => checked_decls.push(RefusedDecl::new(&d.stmt, format!("{e:#}"))),
        }
    }
    refused.append(&mut checked_decls);
    refused.append(&mut checked);
    (kept, pk, refused, ignored)
}

/// The cross-checks of a declared key: the same three an index passes (it names its own view; it
/// stays out of the engine's `_lv_*` namespace; every column is one the view defines), plus the one
/// its own shape asks for — no column twice, and a `CONSTRAINT` name outside the engine's namespace.
/// Whether its columns are the view's key is a question about the plan and the layout, not about the
/// statement, so the target decls module answers that one.
fn check_pk(view: &str, cols: &[String], p: &PkDecl) -> Result<()> {
    if !p.table.eq_ignore_ascii_case(view) {
        bail!(
            "{} names table `{}`, but the definition creates view `{view}`: a follow-up \
             statement must name the view itself",
            p.stmt,
            p.table,
        );
    }
    if let Some(n) = &p.name {
        if n.starts_with("_lv_") || n.eq_ignore_ascii_case("PRIMARY") {
            return Err(refusal(
                &p.stmt,
                &format!(
                    "the key name `{n}` is in the engine's reserved namespace (`_lv_*`, and \
                     `PRIMARY`, which every MySQL-family table already calls its key)"
                ),
            ));
        }
    }
    let mut seen: Vec<&str> = Vec::with_capacity(p.cols.len());
    for col in &p.cols {
        if col.starts_with("_lv_") {
            return Err(refusal(
                &p.stmt,
                &format!(
                    "the column `{col}` is in the engine's reserved `_lv_*` namespace (its \
                     columns are invisible and not the user's to key)"
                ),
            ));
        }
        if seen.iter().any(|s| s.eq_ignore_ascii_case(col)) {
            return Err(refusal(
                &p.stmt,
                &format!("the column `{col}` is declared twice: a key names each column once"),
            ));
        }
        seen.push(col.as_str());
        if !cols.is_empty() && !cols.iter().any(|v| v.eq_ignore_ascii_case(col)) {
            return Err(refusal(
                &p.stmt,
                &format!(
                    "the view `{view}` does not define column `{col}`; its columns are ({}) (a \
                     generated column is not one of them: lazyview reads ALTER TABLE … ADD COLUMN \
                     and builds nothing from it yet — phase 4, #470)",
                    cols.join(", "),
                ),
            ));
        }
    }
    Ok(())
}

/// The ONE source of truth for the columns a view defines (#543): the `CREATE VIEW v (a, b)`
/// column list when the definition has one, else the SELECT's output names as far as they can be
/// named statically ([`view_columns`]).
///
/// Both index checks answer from this one rule. The parse check ([`check`]) reads it directly;
/// the target check in the target decls module (desired) validates a declaration against the
/// materialized layout, whose visible column names ARE these: `ViewPlan::output_names` carries
/// this function's list half (src/analyze/build.rs) and `mv::layout_from` renames the probed
/// columns positionally with it — so a declaration names what the target table actually has, and
/// no second list is kept in sync by hand. A width that does not match the SELECT is refused by
/// the planner itself (`view column list has N names but SELECT returns M columns`,
/// src/analyze/build.rs and columns.rs), so when the list is here it is the layout's names.
/// An empty result means "cannot be named statically" (`SELECT *`, an expression without an
/// alias, a set operation) and only when there is no column list: the check cannot be honest
/// then, and the engine's layout check is the one that answers.
pub(crate) fn view_column_names(columns: &[String], query: &Query) -> Vec<String> {
    if !columns.is_empty() {
        return columns.to_vec();
    }
    view_columns(query)
}

/// The columns the view defines, as far as they can be named statically: an alias, or a bare
/// column name. Empty says "cannot be named statically" (`SELECT *`, an unaliased expression), in
/// which case [`check`] cannot be honest and the engine's layout check is the one that answers.
/// A generated column is NOT one of them: lazyview reads `ALTER TABLE … ADD COLUMN` and ignores it
/// (phase 4, #470), so the view has no such column until that lands. This is the no-column-list
/// half of [`view_column_names`].
pub(crate) fn view_columns(query: &Query) -> Vec<String> {
    let mut out = Vec::new();
    let SetExpr::Select(sel) = query.body.as_ref() else {
        return Vec::new();
    };
    for item in &sel.projection {
        match item {
            SelectItem::ExprWithAlias { alias, .. } => out.push(ident_name(alias)),
            SelectItem::UnnamedExpr(Expr::Identifier(i)) => out.push(ident_name(i)),
            SelectItem::UnnamedExpr(Expr::CompoundIdentifier(parts)) => {
                out.push(ident_name(parts.last().expect("non-empty")));
            }
            _ => return Vec::new(),
        }
    }
    out
}

/// The token cursor over one statement.
struct Cur<'a> {
    t: &'a [TokenWithSpan],
    i: usize,
}

impl Cur<'_> {
    fn ws(&mut self) {
        while self.i < self.t.len() && matches!(self.t[self.i].token, Token::Whitespace(_)) {
            self.i += 1;
        }
    }

    fn kw(&self, k: &str) -> bool {
        self.t.get(self.i).is_some_and(|t| {
            matches!(&t.token, Token::Word(w)
                if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(k))
        })
    }

    fn eat(&mut self, tok: Token) -> bool {
        self.ws();
        if self.t.get(self.i).is_some_and(|t| t.token == tok) {
            self.i += 1;
            true
        } else {
            false
        }
    }

    fn peek_word(&self) -> Option<String> {
        self.t.get(self.i).map(|t| match &t.token {
            Token::Word(w) => w.value.clone(),
            other => other.to_string(),
        })
    }

    /// The index of the next token that is not whitespace: where a clause begins, and what the
    /// loop of [`Cur::mark`] leaves the cursor at.
    fn mark(&mut self) -> usize {
        self.ws();
        self.i
    }

    /// Whether the next token begins a clause of `ALTER TABLE … ADD [CONSTRAINT [name]] …` — the
    /// test for the constraint's name being absent.
    fn clause_kind_word(&self) -> bool {
        [
            "INDEX", "KEY", "UNIQUE", "FULLTEXT", "SPATIAL", "PRIMARY", "FOREIGN", "CHECK",
        ]
        .iter()
        .any(|w| self.kw(w))
    }

    /// `=` between an option and its value.
    fn eat_eq(&mut self) {
        self.ws();
        if self
            .t
            .get(self.i)
            .is_some_and(|t| t.token.to_string() == "=")
        {
            self.i += 1;
        }
    }

    /// Consumes one value token of an option (`ALGORITHM=INPLACE`, `KEY_BLOCK_SIZE=16`, the parser
    /// name of `WITH PARSER`): anything that is not whitespace or punctuation.
    fn eat_value(&mut self) -> bool {
        self.ws();
        match self.t.get(self.i) {
            Some(t)
                if !matches!(
                    t.token,
                    Token::Whitespace(_)
                        | Token::Comma
                        | Token::SemiColon
                        | Token::LParen
                        | Token::RParen
                ) =>
            {
                self.i += 1;
                true
            }
            _ => false,
        }
    }

    /// The index just past the `)` that closes the group whose `(` sits at `open`.
    fn close(&self, stmt: &str, open: usize) -> Result<usize> {
        let mut depth = 1usize;
        let mut i = open + 1;
        while i < self.t.len() {
            match self.t[i].token {
                Token::LParen => depth += 1,
                Token::RParen => {
                    depth -= 1;
                    if depth == 0 {
                        return Ok(i + 1);
                    }
                }
                _ => {}
            }
            i += 1;
        }
        Err(refusal(
            stmt,
            "the parenthesized part of the index clause is not closed",
        ))
    }

    /// The index just past the end of the clause the cursor is inside: the top-level `,` that
    /// separates two `ALTER TABLE` clauses, or the end of the statement.
    fn end_of_clause(&self) -> usize {
        let mut depth = 0i32;
        let mut i = self.i;
        while i < self.t.len() {
            match self.t[i].token {
                Token::LParen => depth += 1,
                Token::RParen => depth -= 1,
                Token::Comma if depth <= 0 => break,
                _ => {}
            }
            i += 1;
        }
        i
    }

    /// Reads over the rest of an `ALTER TABLE` clause lazyview does not implement yet and records
    /// its one WARN (owner 2026-12-03). Nothing of it becomes a declaration, a failed record or a
    /// state-row write; the clause's own text is what the WARN quotes.
    fn ignore(&mut self, stmt: &str, view: &str, kind: &str, start: usize, out: &mut ParsedStmt) {
        self.i = self.end_of_clause();
        let text = clause_text(stmt, self.t, start, self.i);
        out.ignored.push(IgnoredClause::clause(view, kind, text));
    }

    /// The table option the clause begins with, named for its WARN (`table option ENGINE`), or
    /// `None` when it begins with anything else.
    fn table_option(&self) -> Option<String> {
        /// The next token that is a word (whitespace skipped), from `from`.
        fn word_at(t: &[TokenWithSpan], from: usize) -> Option<String> {
            (from..t.len())
                .find(|&j| !matches!(t[j].token, Token::Whitespace(_)))
                .and_then(|j| match &t[j].token {
                    Token::Word(w) if w.quote_style.is_none() => Some(w.value.clone()),
                    _ => None,
                })
        }
        const OPTIONS: &[&str] = &[
            "ALGORITHM",
            "AUTO_INCREMENT",
            "AVG_ROW_LENGTH",
            "CHARSET",
            "CHECKSUM",
            "COLLATE",
            "COMPRESSION",
            "CONNECTION",
            "DELAY_KEY_WRITE",
            "ENCRYPTION",
            "ENGINE",
            "FORCE",
            "INSERT_METHOD",
            "KEY_BLOCK_SIZE",
            "LOCK",
            "MAX_ROWS",
            "MIN_ROWS",
            "PACK_KEYS",
            "PASSWORD",
            "ROW_FORMAT",
            "STATS_AUTO_RECALC",
            "STATS_PERSISTENT",
            "STATS_SAMPLE_PAGES",
            "TABLESPACE",
            "UNION",
        ];
        let w = word_at(self.t, self.i)?;
        if OPTIONS.iter().any(|o| o.eq_ignore_ascii_case(&w)) {
            return Some(format!("table option {w}"));
        }
        // `COMMENT '…'` (with or without the `=`) stands alone: what follows it is a string, not a
        // word, so it has to be answered before the two-word spellings look for a second word.
        if w.eq_ignore_ascii_case("COMMENT") {
            return Some("table option COMMENT".to_string());
        }
        // The two-word spellings a dump writes: `DEFAULT CHARSET=…`, `CHARACTER SET …`,
        // `ENABLE KEYS`, `DISABLE KEYS`.
        let s = word_at(self.t, self.i + 1)?;
        let two = |a: &str, b: &str| -> Option<String> {
            (a.eq_ignore_ascii_case(&w) && b.eq_ignore_ascii_case(&s))
                .then(|| format!("table option {w} {s}"))
        };
        two("DEFAULT", "CHARSET")
            .or_else(|| two("DEFAULT", "COLLATE"))
            .or_else(|| two("CHARACTER", "SET"))
            .or_else(|| two("ENABLE", "KEYS"))
            .or_else(|| two("DISABLE", "KEYS"))
    }

    /// Requires the statement to end here: only whitespace and the `;` may follow, the way
    /// `parse_sql` requires a SELECT to end at EOF (src/analyze.rs:52-58).
    fn finish(&mut self, stmt: &str) -> Result<()> {
        while self.i < self.t.len() {
            let t = &self.t[self.i].token;
            if matches!(t, Token::Whitespace(_) | Token::SemiColon) {
                self.i += 1;
                continue;
            }
            return Err(refusal(
                stmt,
                &format!("trailing garbage after the statement: `{t}`"),
            ));
        }
        Ok(())
    }

    /// One (possibly quoted) identifier.
    fn ident(&mut self, stmt: &str, what: &str) -> Result<String> {
        self.ws();
        match self.t.get(self.i) {
            Some(t) => match &t.token {
                Token::Word(w) => {
                    self.i += 1;
                    Ok(unquote(&w.value, w.quote_style))
                }
                Token::SingleQuotedString(s) | Token::DoubleQuotedString(s) => {
                    self.i += 1;
                    Ok(s.clone())
                }
                other => Err(refusal(stmt, &format!("expected {what}, found `{other}`"))),
            },
            None => Err(refusal(
                stmt,
                &format!("expected {what}, the statement ends"),
            )),
        }
    }

    /// A possibly schema-qualified name, rendered `schema.table` or `table`.
    fn qualified(&mut self, stmt: &str) -> Result<String> {
        let mut name = self.ident(stmt, "a table name")?;
        loop {
            self.ws();
            if self.t.get(self.i).is_some_and(|t| t.token == Token::Period) {
                self.i += 1;
                name.push('.');
                name.push_str(&self.ident(stmt, "a table name")?);
                continue;
            }
            break;
        }
        Ok(name)
    }
}

/// The text of one clause of a statement: `tokens[from..to]` as written, on one line, and short
/// enough for one log line.
fn clause_text(stmt: &str, tokens: &[TokenWithSpan], from: usize, to: usize) -> String {
    const MAX: usize = 80;
    let (Some(a), Some(b)) = (
        tokens.get(from),
        to.checked_sub(1).and_then(|j| tokens.get(j)),
    ) else {
        return String::new();
    };
    let text = crate::analyzer::Text::new(stmt, tokens.to_vec());
    let one = text
        .text(a, b)
        .unwrap_or_default()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    if one.chars().count() <= MAX {
        return one;
    }
    let cut: String = one.chars().take(MAX).collect();
    format!("{cut}…")
}

/// A token's text as an identifier: backticks and quotes dropped.
fn unquote(value: &str, quote: Option<char>) -> String {
    match quote {
        None => value.to_string(),
        Some(q @ ('"' | '`' | '\'')) => value.replace(&format!("{q}{q}"), &q.to_string()),
        Some(_) => value.to_string(),
    }
}
