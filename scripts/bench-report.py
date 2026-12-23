#!/usr/bin/env python3
"""Recompute benchmark percentiles from the raw CSVs independently of the Rust aggregation.

Percentiles use nearest rank: index ceil(p*n), 1-based, and always an observed sample. The default
input directory is target/bench in this checkout; pass another directory as the first argument.
A kept row has notes beginning with "kept". Other rows were published as "DROP:<reason>" and are
excluded from the headline aggregates, so this report and the harness use the same cleaning rule.

For a leg that discarded throttled samples, a second table puts those rows back. This makes the
effect of the discard rule visible, especially for the leg whose own large-row noise writer creates
load. Raw samples remain verbatim in the CSV files.

Usage: python3 scripts/bench-report.py [output-dir]
"""
import csv
import math
import os
import sys
from collections import Counter

MISS = 2**64 - 1
PS = (0.50, 0.75, 0.90, 0.99, 1.00)


def pctl(sorted_vals, p):
    if not sorted_vals:
        return None
    return sorted_vals[max(1, min(math.ceil(p * len(sorted_vals)), len(sorted_vals))) - 1]


def fmt(v):
    return "-" if v is None else f"{v:,.0f}"


def measures(rows):
    """Return sorted (t1a, t1b, gap) sample lists in microseconds."""
    out = [[], [], []]
    for r in rows:
        t0, ts, tc = int(r["t0_us"]), int(r["t_sink_us"]), int(r["t_conf_us"])
        if MISS in (t0, ts, tc):
            continue
        out[0].append(ts - t0)
        out[1].append(tc - t0)
        out[2].append(ts - tc)
    return [sorted(v) for v in out]


def table(rows, label):
    t1a, t1b, gap = measures(rows)
    print(f"**{label}** — n={len(t1a)}")
    print("")
    print("| measure | n | p50 us | p75 us | p90 us | p99 us | max us |")
    print("|---|---|---|---|---|---|---|")
    for name, v in (
        ("t1a `sink_seen` (t_sink - t0)", t1a),
        ("t1b `confirmed` (t_conf - t0)", t1b),
        ("t1a - t1b gap", gap),
    ):
        print(
            f"| {name} | {len(v)} | "
            + " | ".join(fmt(pctl(v, p)) for p in PS)
            + " |"
        )
    print("")


def main():
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    default_dir = os.path.join(root, "target", "bench")
    d = sys.argv[1] if len(sys.argv) > 1 else default_dir
    files = sorted(f for f in os.listdir(d) if f.startswith("leg-") and f.endswith(".csv"))
    if not files:
        print(f"no leg CSVs in {d}", file=sys.stderr)
        return 1
    for name in files:
        with open(os.path.join(d, name), newline="") as source:
            rows = list(csv.DictReader(source))
        kept, dropped, throttled = [], Counter(), []
        for r in rows:
            note = r["notes"] or "?"
            if note.startswith("kept"):
                kept.append(r)
            else:
                dropped[note.split(":", 1)[-1].split()[0]] += 1
                if note.startswith("DROP:throttled"):
                    throttled.append(r)
        print(f"### {name[:-4]}")
        print("")
        print(f"rows in file: {len(rows)}; kept: {len(kept)}; discarded: {dict(dropped) or 'none'}")
        print("")
        table(kept, "headline (kept samples only)")
        if throttled:
            table(kept + throttled, f"throttled included ({len(throttled)} rows put back)")
        if kept:
            print(f"last kept row's witnesses: `{kept[-1]['notes']}`")
            print("")
    return 0


if __name__ == "__main__":
    sys.exit(main())
