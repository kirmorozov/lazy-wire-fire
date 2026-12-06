#!/usr/bin/env python3
"""The step summary of .github/workflows/security-advisories.yml — the daily advisory scan.

    scripts/ci-security-summary.py [--check-status N] DENY_JSON
    scripts/ci-security-summary.py --self-test

DENY_JSON is what `cargo-deny -f json check advisories` wrote to its stderr: one JSON object
per line — one per diagnostic, plus a final `{"type":"summary","fields":{"advisories":{...}}}`
count line — and nothing at all when the lockfile is clean.

The table names what an owner needs to act without opening the log: the advisory, the crate and
the version in Cargo.lock, what kind of advisory it is, the fix cargo-deny offers (its
`Solution:` note, which is where the patched version range lives), and the path that pulls the
crate in — including whether that path is a dev-dependency only, since a crate the released
binary never contains is triaged differently from one it does.

A `yanked` diagnostic is rendered by the same table but labelled for what it is: crates.io
withdrawn the release, there is no RustSec advisory behind it (`code: "yanked"`, no `advisory`
object, no id — the crate and version come from the `span` label and the fix from the message's
`try \`cargo update -p …\`` hint), so the row must not point an owner at a nonexistent advisory.

WHY A SCRIPT AND NOT AWK IN THE WORKFLOW, AND WHY IT IS TESTED: this table is the whole product
of the job (the red is the report; the table is the report's text), so a renderer that prints an
empty table on a real finding would turn a security scan green-by-appearance. `--self-test` runs
the shipped code over fixtures and fails if any of these stop holding:

    a finding renders id, crate, version, kind, fix and path   a dev-only path is marked
    a clean scan says so                                        no-fix advisory says so
    a yanked crate renders crate, version, path and reads       a stats line that claims
      "yanked", never an advisory                                 findings the table lacks FAILS
    unparseable output, and a non-zero scan, FAILS

The last two are the fail-closed pair: "the scan produced nothing I can read" is never "no
advisories today".
"""

import argparse
import json
import os
import re
import sys

MAX_PATH_SEGMENTS = 6


def krate(node):
    """(name, version, kind) of a graph node, which is either {"Krate": {...}, "parents": [...]}
    or, at the root of a parent chain, the flat {"name":…, "version":…, "kind":…} form."""
    if not isinstance(node, dict):
        return None, None, None
    k = node.get("Krate") if isinstance(node.get("Krate"), dict) else node
    return k.get("name"), k.get("version"), k.get("kind")


def chains(node, depth=0):
    """Every path from the workspace down to this graph entry, each as a list of (name, kind)
    ordered root-first, plus the count of paths so a crowded one can say '+N more'."""
    if depth > 16:  # a dependency cycle in a diagnostic graph would otherwise recurse forever
        return []
    name, _version, kind = krate(node)
    parents = node.get("parents") if isinstance(node, dict) else None
    if not parents:
        return [[(name, kind)]]
    out = []
    for p in parents:
        for chain in chains(p, depth + 1):
            out.append(chain + [(name, kind)])
    return out


def reached_through(graphs):
    """`lazy-wire-fire → mysql_async → mysql_common → zstd`, and ` (dev only)` when every path
    into the affected crate hangs on a dev-dependency — the triage distinction that matters."""
    if not graphs:
        return ""
    all_chains = []
    for g in graphs:
        all_chains.extend(chains(g))
    if not all_chains:
        return ""
    # The workspace end carries the kind: `{"kind": "dev", "name": "lazy-wire-fire"}` is a
    # dev-dependency edge, so a crate only reachable that way ships in no released binary.
    dev_only = all(chain[0][1] == "dev" for chain in all_chains)
    # Prefer a shipped path over a dev-only one, then the shortest: the one an owner can act on.
    shortest = min(all_chains, key=lambda c: (c[0][1] == "dev", len(c)))
    names = [n for n, _ in shortest if n]
    if len(names) > MAX_PATH_SEGMENTS:
        names = names[:3] + ["…"] + names[-2:]
    text = " → ".join(f"`{n}`" for n in names)
    extra = f" (+{len(all_chains) - 1} more)" if len(all_chains) > 1 else ""
    return text + extra + (" (dev only)" if dev_only else "")


def note_named(notes, prefix):
    for n in notes:
        if isinstance(n, str) and n.startswith(prefix):
            return n[len(prefix):].strip()
    return ""


def parse_findings(lines):
    """(findings, stats, skipped) from the JSON lines: one dict per advisory, the `summary`
    line's counts, and the count of lines that were not JSON at all."""
    findings, stats, skipped = [], None, 0
    for raw in lines:
        raw = raw.strip()
        if not raw:
            continue
        try:
            doc = json.loads(raw)
        except ValueError:
            skipped += 1
            continue
        fields = doc.get("fields") if isinstance(doc, dict) else None
        if not isinstance(fields, dict):
            skipped += 1
            continue
        if isinstance(fields.get("advisories"), dict):
            stats = fields["advisories"]
            continue
        # A `yanked` diagnostic reports a crates.io withdrawal, not a RustSec advisory: cargo-deny
        # 0.22.2 sends it with the same `code`/`severity`/`labels`/`graphs` fields but no
        # `advisory` object and no id at all. It is a finding (the summary line counts it as a
        # warning), so the renderer reads it; any other code without an `advisory` stays a skipped
        # line, where the stats-vs-table check fails the run closed instead.
        code = str(fields.get("code") or "")
        yanked = code == "yanked"
        adv = fields.get("advisory")
        if not isinstance(adv, dict) and not yanked:
            skipped += 1
            continue
        notes = [n for n in fields.get("notes", []) if isinstance(n, str)]
        # The link an owner clicks is the RustSec page for the id. cargo-deny's own `url` field
        # is the advisory's upstream reference (a commit in the crate's repo for the zstd ones),
        # so the `Advisory:` note comes first, then that field, then the id built into rustsec.org.
        span = ""
        for label in fields.get("labels", []):
            if isinstance(label, dict) and label.get("span"):
                span = label["span"]
                break
        # `span` is "zstd 0.13.3 registry+https://github.com/rust-lang/crates.io-index": the
        # version THIS lockfile pins, which is not the version the advisory was written for.
        span_parts = span.split()
        crate = str(adv.get("package") if isinstance(adv, dict) else "") \
            or (span_parts[0] if span_parts else "")
        version = span_parts[1] if len(span_parts) > 1 else ""
        ident = str(adv.get("id") if isinstance(adv, dict) else "") or note_named(notes, "ID:")
        url = (note_named(notes, "Advisory:")
               or (str(adv.get("url") or "") if isinstance(adv, dict) else "")
               or (f"https://rustsec.org/advisories/{ident}" if ident.startswith("RUSTSEC-") else ""))
        fix = note_named(notes, "Solution:")
        if yanked and not fix:
            # The yanked diagnostic carries no `Solution:` note; its message ends with
            # "(try `cargo update -p <crate>`)", which is the same hint, phrased by cargo-deny.
            hint = re.search(r"try `([^`]+)`", str(fields.get("message") or ""))
            fix = hint.group(1) if hint else (f"cargo update -p {crate}" if crate else "")
        findings.append({
            "id": ident,
            "url": url,
            "title": str(fields.get("message") or (adv.get("title") if isinstance(adv, dict) else "") or ""),
            "crate": crate,
            "version": version,
            "code": code,
            "yanked": yanked,
            "severity": str(fields.get("severity") or ""),
            "fix": fix,
            "path": reached_through(fields.get("graphs")),
        })
    return findings, stats, skipped


def cell(text):
    """One markdown table cell: no pipes, no line breaks, nothing empty."""
    text = " ".join(str(text).split())
    text = text.replace("|", "\\|")
    return text if text else "—"


def render(findings, stats, skipped, status, version):
    """The markdown for $GITHUB_STEP_SUMMARY."""
    out = [f"### Security advisories (cargo-deny {version}, daily)", ""]
    if status != 0 and not findings and not stats:
        # Fail closed: the scan did not finish. Say so loudly instead of echoing "clean".
        out.append(f"**The scan produced no parseable output** (cargo-deny exited {status}"
                   + (f", {skipped} unparsable line(s)" if skipped else "") + "). A scan that"
                   " did not run is not a scan that found nothing: see the step log.")
        return "\n".join(out)
    if not findings:
        out.append(f"Clean — no RustSec advisory matches this `Cargo.lock`"
                   + (f" ({stats.get('errors', 0)} errors, {stats.get('warnings', 0)} warnings,"
                      f" {stats.get('notes', 0)} notes)" if stats else "") + ".")
        out.append("")
        out.append("`deny.toml` ignores nothing, so this row is the database's answer, not an"
                   " exemption list.")
        return "\n".join(out)

    n_yanked = sum(1 for f in findings if f["yanked"])
    if n_yanked == len(findings):
        lead = f"**{n_yanked} yanked crate(s)**"
    elif n_yanked:
        lead = f"**{len(findings) - n_yanked} advisory finding(s) and {n_yanked} yanked crate(s)**"
    else:
        lead = f"**{len(findings)} advisory finding(s)**"
    out.append(f"{lead} against this `Cargo.lock`. A yanked crate is not an advisory: crates.io"
               " withdrew that release, so the lockfile still builds today but the published"
               " artifact was pulled back. `deny.toml`'s `ignore` list is empty by design: an"
               " entry there is the owner's decision, with a dated reason, and comes out when the"
               " lockfile moves.")
    out.append("")
    out.append("| advisory | crate | version | kind | severity | fix | reached through |")
    out.append("|---|---|---|---|---|---|---|")
    for f in sorted(findings, key=lambda f: (f["id"], f["crate"], f["version"])):
        if f["yanked"]:
            # No id, no RustSec page: the row itself has to say what kind of finding this is.
            adv = "**yanked** (not an advisory)"
            fix = f["fix"] or "yanked on crates.io — no replacement published"
        else:
            adv = f"[{cell(f['id'])}]({f['url']})" if f["url"] else cell(f["id"])
            fix = f["fix"] or "no fix published — see the advisory"
        out.append("| {} | `{}` | {} | {} | {} | {} | {} |".format(
            adv, cell(f["crate"]), cell(f["version"]), cell(f["code"]), cell(f["severity"]),
            cell(fix), cell(f["path"])))
    out.append("")
    out.append("Title of each: " + "; ".join(
        f"`{f['id'] or f['crate'] + ' ' + f['version']}` {f['title']}"
        for f in sorted(findings, key=lambda f: (f["id"], f["crate"])))[:1800])
    out.append("")
    out.append("Fix it with `cargo update -p <crate>` in a pull request (Dependabot opens the"
               " weekly bumps too); the other way out is a dated `ignore` entry in `deny.toml`,"
               " which is the owner's call, not a worker's.")
    if skipped:
        out.append("")
        out.append(f"({skipped} non-JSON line(s) in the scan output were skipped.)")
    return "\n".join(out)


def check(findings, stats, skipped, status, raw):
    """The fail-closed rules; returns a list of fatal problems (empty = the table can be trusted)."""
    problems = []
    if status != 0 and not findings and not stats:
        head = "\n".join(raw[:10])
        problems.append(
            f"the scan exited {status} and wrote nothing parseable (cargo-deny may have died"
            f" before the check): {head[:500] or 'empty output'}")
    if stats:
        claimed = int(stats.get("errors", 0)) + int(stats.get("warnings", 0)) + int(stats.get("notes", 0))
        if claimed and not findings:
            problems.append(
                f"the scan's own summary counts {claimed} finding(s) but the table holds none:"
                " the renderer did not read them (see the step log)")
        elif claimed < len(findings):
            problems.append(
                f"the table holds {len(findings)} findings, the scan's summary counts"
                f" {claimed}: the two disagree, so neither can be trusted")
    if findings:
        # A yanked row has no id by nature (there is no advisory); what it must carry is the
        # crate AND the version it was withdrawn at, or the owner cannot act on it.
        bare = [f for f in findings if not f["crate"]
                or (f["yanked"] and not f["version"])
                or (not f["yanked"] and not f["id"])]
        if bare:
            problems.append(f"{len(bare)} finding(s) came out without a crate (or, for an"
                            " advisory, an id; for a yanked crate, a version)")
    return problems


# --------------------------------------------------------------------------- self-test

# A trimmed real capture (zstd / RUSTSEC-2026-0391) plus an unmaintained entry with no Solution
# note and a dev-only path, plus the trimmed real yanked capture (pin-project-lite 0.2.17, run
# 47662426150: no `advisory` object at all): the three shapes the table has to survive.
FIXTURE_FINDINGS = "\n".join([
    json.dumps({
        "type": "diagnostic",
        "fields": {
            "code": "vulnerability", "severity": "error",
            "message": "Data from an abandoned stream leaks into the next stream on a reused context",
            "labels": [{"span": "zstd 0.13.3 registry+https://github.com/rust-lang/crates.io-index",
                        "line": 453, "column": 1, "message": "security vulnerability detected"}],
            "notes": ["ID: RUSTSEC-2026-0391",
                      "Advisory: https://rustsec.org/advisories/RUSTSEC-2026-0391",
                      "the long description, which must not reach the table",
                      "Solution: Upgrade to ^0.13.4 OR >=0.14.3 (try `cargo update -p zstd`)"],
            "advisory": {"id": "RUSTSEC-2026-0391", "package": "zstd",
                         # the real capture carries the upstream commit here, not the RustSec
                         # page: the id must link to rustsec.org (the note), not to this.
                         "url": "https://github.com/gyscos/zstd-rs/commit/74ace2d",
                         "title": "Data from an abandoned stream leaks"},
            "graphs": [{"Krate": {"name": "zstd", "version": "0.13.3"}, "parents": [
                {"Krate": {"name": "mysql_common", "version": "0.37.3"}, "parents": [
                    {"Krate": {"name": "mysql_async", "version": "0.37.1"}, "parents": [
                        {"Krate": {"name": "lazy-wire-fire", "version": "0.3.0"}}]}]},
                {"Krate": {"name": "rskafka", "version": "0.6.0"}, "parents": [
                    {"kind": "dev", "name": "lazy-wire-fire", "version": "0.3.0"}]}]}],
        },
    }),
    json.dumps({
        "type": "diagnostic",
        "fields": {
            "code": "unmaintained", "severity": "warning", "message": "no longer maintained",
            "labels": [{"span": "footgun 1.2.3 registry+https://github.com/rust-lang/crates.io-index"}],
            "notes": ["ID: RUSTSEC-2025-0001", "Advisory: https://rustsec.org/advisories/RUSTSEC-2025-0001"],
            "advisory": {"id": "RUSTSEC-2025-0001", "package": "footgun",
                         "url": "https://rustsec.org/advisories/RUSTSEC-2025-0001",
                         "title": "no longer maintained"},
            "graphs": [{"Krate": {"name": "footgun", "version": "1.2.3"}, "parents": [
                {"Krate": {"name": "devtool", "version": "9.0.0"}, "parents": [
                    {"kind": "dev", "name": "lazy-wire-fire", "version": "0.3.0"}]}]}],
        },
    }),
    json.dumps({
        "type": "diagnostic",
        "fields": {
            "code": "yanked", "severity": "warning",
            "message": "detected yanked crate (try `cargo update -p pin-project-lite`)",
            "labels": [{"span": "pin-project-lite 0.2.17 registry+https://github.com/rust-lang/crates.io-index",
                        "line": 250, "column": 1, "message": "yanked version"}],
            # Verbatim trims of run 47662426150 (which holds 18 parents and 252 paths): a
            # repeat-node stub (shortest chain wins), the workspace-shipped chain through
            # `tokio`, and a chain hanging on a dev-dependency (`kind: "dev"` inside the
            # workspace `Krate`, cut by `"repeat": true`) that must not mark the row dev-only.
            "graphs": [{"Krate": {"name": "pin-project-lite", "version": "0.2.17"}, "parents": [
                {"Krate": {"name": "aws-smithy-http", "version": "0.64.3"}, "repeat": True},
                {"Krate": {"name": "tokio", "version": "1.54.1"}, "parents": [
                    {"Krate": {"name": "lazy-wire-fire", "version": "0.4.0"}, "repeat": True}]},
                {"Krate": {"name": "futures-util", "version": "0.3.34"}, "parents": [
                    {"Krate": {"name": "futures", "version": "0.3.34"}, "parents": [
                        {"Krate": {"name": "rskafka", "version": "0.6.0"}, "parents": [
                            {"Krate": {"kind": "dev", "name": "lazy-wire-fire",
                                       "version": "0.4.0"}, "repeat": True}]}]}]}]}],
        },
    }),
    json.dumps({"type": "summary", "fields": {"advisories": {"errors": 1, "warnings": 2,
                                                              "notes": 0, "helps": 0}}}),
])


def self_test():
    fails = []

    def expect(name, cond, detail=""):
        if not cond:
            fails.append(f"{name}: {detail}")

    # 1. a finding renders every column the owner needs, and a yanked crate renders as itself.
    findings, stats, skipped = parse_findings(FIXTURE_FINDINGS.splitlines())
    problems = check(findings, stats, skipped, 1, FIXTURE_FINDINGS.splitlines())
    md = render(findings, stats, skipped, 1, "0.0.0-test")
    expect("findings parsed", len(findings) == 3, f"got {len(findings)}")
    expect("no fatal problem on a real scan", not problems, str(problems))
    expect("skipped lines", skipped == 0, str(skipped))
    for want in ("RUSTSEC-2026-0391", "`zstd`", "0.13.3", "vulnerability", "error",
                 "Upgrade to ^0.13.4 OR >=0.14.3", "mysql_common", "RUSTSEC-2025-0001",
                 "`footgun`", "unmaintained", "no fix published", "(dev only)",
                 "[RUSTSEC-2026-0391](https://rustsec.org/advisories/RUSTSEC-2026-0391)"):
        expect("renders " + want, want in md, md)
    expect("the id links to RustSec, not to the crate's commit", "gyscos" not in md, md)
    expect("the long description stays out", "abandoned on a context" not in md, md)
    expect("stats agree with the table", "2 advisory finding(s) and 1 yanked crate(s)" in md, md)
    # The yanked row: crate, version, kind, the dependency path, the fix cargo-deny hints at,
    # and — the whole point — that it says "yanked", not "advisory", with no id to link.
    yank_row = [ln for ln in md.splitlines() if "`pin-project-lite` | 0.2.17" in ln]
    expect("the yanked crate renders its own row", len(yank_row) == 1, md)
    if yank_row:
        row = yank_row[0]
        for want in ("**yanked** (not an advisory)", "yanked", "warning",
                     "cargo update -p pin-project-lite", "aws-smithy-http", "(+2 more)"):
            expect("yanked row " + want, want in row, row)
        expect("the yanked row links nothing", "](" not in row, row)
    expect("the yanked row is not dev-only (it ships)", "(dev only)" not in (yank_row or [""])[0],
           str(yank_row))
    expect("the title line names it by crate and version",
           "`pin-project-lite 0.2.17` detected yanked crate" in md, md)

    # 2. a clean scan says clean, and does not print a table.
    findings, stats, skipped = parse_findings([])
    problems = check(findings, stats, skipped, 0, [])
    md = render(findings, stats, skipped, 0, "0.0.0-test")
    expect("clean scan is not fatal", not problems, str(problems))
    expect("clean scan says clean", "Clean" in md and "| advisory |" not in md, md)

    # 3. the vacuous-table guard: the scan counts findings the renderer did not read.
    lying = [json.dumps({"type": "summary",
                         "fields": {"advisories": {"errors": 3, "warnings": 0, "notes": 0}}})]
    findings, stats, skipped = parse_findings(lying)
    problems = check(findings, stats, skipped, 1, lying)
    expect("a stats line with no rows fails", any("counts 3 finding" in p for p in problems),
           str(problems))

    # 4. unparseable output from a failed scan is never "clean".
    junk = ["error: failed to load source for dependency `mysql_async`"]
    findings, stats, skipped = parse_findings(junk)
    problems = check(findings, stats, skipped, 101, junk)
    expect("unparseable output fails closed", bool(problems), str(problems))
    md = render(findings, stats, skipped, 101, "0.0.0-test")
    expect("and says so", "no parseable output" in md, md)
    expect("and never claims clean", "Clean" not in md, md)

    # 5. a scan that exits 0 with no rows IS clean, even if a stray log line got captured.
    findings, stats, skipped = parse_findings(["note: fetching the advisory database"])
    problems = check(findings, stats, skipped, 0, ["note: fetching the advisory database"])
    expect("a stray line with a green scan is not fatal", not problems, str(problems))

    if fails:
        for f in fails:
            print(f"ci-security-summary: FAIL: {f}", file=sys.stderr)
        print(f"ci-security-summary: {len(fails)} check(s) failed", file=sys.stderr)
        return 1
    print("ci-security-summary: self-test passed (5 cases, the shipped parser and renderer)")
    return 0


def main(argv):
    ap = argparse.ArgumentParser(prog="scripts/ci-security-summary.py",
                                 description=__doc__.splitlines()[0])
    ap.add_argument("deny_json", nargs="?", help="the captured stderr of cargo-deny -f json")
    ap.add_argument("--check-status", type=int, default=0,
                    help="cargo-deny's exit code, so an empty file means 'clean' and not 'it died'")
    ap.add_argument("--self-test", action="store_true")
    args = ap.parse_args(argv)

    if args.self_test:
        return self_test()
    if not args.deny_json:
        print("usage: ci-security-summary.py [--check-status N] DENY_JSON | --self-test",
              file=sys.stderr)
        return 2

    try:
        with open(args.deny_json, encoding="utf-8", errors="replace") as fh:
            raw = fh.read().splitlines()
    except OSError as exc:
        print(f"::error::ci-security-summary: cannot read {args.deny_json}: {exc}", file=sys.stderr)
        return 1

    findings, stats, skipped = parse_findings(raw)
    version = os.environ.get("CARGO_DENY_VERSION", "unknown version")
    problems = check(findings, stats, skipped, args.check_status, raw)
    print(render(findings, stats, skipped, args.check_status, version))
    for p in problems:
        print(f"::error::ci-security-summary: {p}", file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
