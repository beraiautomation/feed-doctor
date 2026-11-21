"""Command line: python -m feed_doctor <command>."""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date

import polars as pl

from .contracts import PARTNERS
from .faults import FAULTS, deliver_late, inject
from .generate import generate
from .paths import default_paths
from .pipeline import Pipeline, _read
from .runlog import RunLog


def _days(paths) -> list[str]:
    m = paths.landing / "manifest.json"
    if not m.exists():
        sys.exit("No feeds yet. Run: python -m feed_doctor generate")
    return json.loads(m.read_text())["days"]


def cmd_generate(a) -> int:
    p = default_paths()
    days = generate(p, date.fromisoformat(a.start), a.days)
    print(f"Wrote {len(days)} days x {len(PARTNERS)} partners to {p.landing}  ({days[0]} to {days[-1]})")
    return 0


def cmd_run(a) -> int:
    p = default_paths()
    days = [a.date] if a.date else _days(p)
    log = RunLog(p.runs)
    pipe = Pipeline(p, log, force=a.force)
    failed = 0
    try:
        for d in days:
            for r in pipe.run_day(d, tuple(a.partner) if a.partner else PARTNERS):
                mark = {"ok": "ok  ", "skipped": "skip", "failed": "FAIL"}[r.status]
                extra = f"  {r.reason}" if r.reason and r.status != "skipped" else ""
                print(f"{mark} {d} {r.partner:<12} {r.rows:>4} rows{extra}")
                failed += r.status == "failed"
    finally:
        log.summary({"days": days, "failed_batches": failed})
        log.close()
    print(f"\nRun {log.run_id}: {failed} failed batch(es). Logs: {log.dir}")
    return 1 if failed else 0


def cmd_inject(a) -> int:
    key = inject(default_paths(), a.fault, a.date, a.seed)
    print(f"Broke {key['partner']} {key['day']} with {key['fault']}. Answer key: faults/{key['id']}.json")
    return 0


def cmd_deliver(a) -> int:
    print(f"Delivered {deliver_late(default_paths(), a.partner, a.date)}")
    return 0


def cmd_status(a) -> int:
    s = _read(default_paths().table("state", "batches"))
    if s is None or s.is_empty():
        print("Nothing has run yet.")
        return 0
    with pl.Config(tbl_rows=100, tbl_hide_dataframe_shape=True, tbl_hide_column_data_types=True):
        print(s.select("day", "partner", "status", "rows", "run_id").sort("day", "partner"))
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="feed_doctor", description="A small EMR lakehouse that breaks on purpose.")
    sub = ap.add_subparsers(dest="cmd", required=True)
    g = sub.add_parser("generate", help="write clean synthetic partner feeds")
    g.add_argument("--start", default="2026-11-02")
    g.add_argument("--days", type=int, default=7)
    g.set_defaults(fn=cmd_generate)
    r = sub.add_parser("run", help="load feeds through bronze, silver and gold")
    r.add_argument("--date", help="one day (default: every generated day)")
    r.add_argument("--partner", action="append", choices=PARTNERS)
    r.add_argument("--force", action="store_true", help="reload even if the file did not change")
    r.set_defaults(fn=cmd_run)
    i = sub.add_parser("inject", help="break one partner file on purpose")
    i.add_argument("fault", choices=list(FAULTS))
    i.add_argument("--date", required=True)
    i.add_argument("--seed", type=int, default=0)
    i.set_defaults(fn=cmd_inject)
    d = sub.add_parser("deliver", help="a late file finally arrives")
    d.add_argument("partner", choices=PARTNERS)
    d.add_argument("--date", required=True)
    d.set_defaults(fn=cmd_deliver)
    sub.add_parser("status", help="show which batches loaded").set_defaults(fn=cmd_status)
    a = ap.parse_args(argv)
    return a.fn(a)
