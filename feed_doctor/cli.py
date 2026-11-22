"""Command line: python -m feed_doctor <command>."""

from __future__ import annotations

import argparse
import json
import sys
from datetime import UTC, date, datetime
from pathlib import Path

import polars as pl

from .contracts import PARTNERS
from .faults import FAULTS, deliver_late, inject
from .generate import generate
from .paths import default_paths
from .pipeline import Pipeline, _read
from .runlog import RunLog, now_iso


def _day(s: str) -> str:
    """argparse type: a real calendar date, so nothing odd reaches a table filter."""
    try:
        return date.fromisoformat(s).isoformat()
    except ValueError:
        raise argparse.ArgumentTypeError(f"{s!r} is not a date like 2026-11-08") from None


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


def _agent(a):
    if a.agent == "rules":
        from .agent.rules import rules_agent
        return rules_agent
    if a.agent == "oracle":
        from .agent.rules import oracle_agent
        return oracle_agent
    from .agent.llm import OpenAICompatible, llm_agent
    if not a.model:
        sys.exit("--model is required for the llm agent (e.g. an OpenRouter free model id, or an Ollama model)")
    mem = Path(a.memory) if getattr(a, "memory", None) else None
    return llm_agent(OpenAICompatible(a.model), max_steps=a.max_steps, max_tokens=a.max_tokens, memory=mem)


def cmd_diagnose(a) -> int:
    p = default_paths()
    if a.agent == "oracle":
        sys.exit("the oracle only works inside eval")
    try:
        rep = _agent(a)(p)
    except RuntimeError as e:
        print(f"The model call failed: {e}")
        return 2
    out = {"created_at": now_iso(), "agent": a.agent, "model": a.model, "diagnoses": rep.diagnoses,
           "steps": rep.steps, "tokens_in": rep.tokens_in, "tokens_out": rep.tokens_out, "error": rep.error,
           "transcript": rep.transcript}
    p.runs.mkdir(parents=True, exist_ok=True)
    f = p.runs / f"diagnosis-{datetime.now(UTC):%Y%m%dT%H%M%S}.json"
    f.write_text(json.dumps(out, indent=1, default=str))
    if rep.error:
        print(f"Agent error: {rep.error}")
    for d in rep.diagnoses:
        fix = d.get("fix") or {}
        print(f"{d['partner']} {d['day']}: {d['cause']} -> {fix.get('action')}"
              + (f" {json.dumps(fix['config_patch'])}" if fix.get("config_patch") else ""))
        for e in d.get("evidence", [])[:3]:
            print(f"    - {e}")
    print(f"\nSaved {f}\nReview it, then: python -m feed_doctor apply-fix {f}")
    return 0 if rep.diagnoses else 1


def cmd_apply_fix(a) -> int:
    from . import config as cfgmod
    p = default_paths()
    diags = json.loads(Path(a.file).read_text())["diagnoses"]
    patch: dict = {}
    for d in diags:
        fix = d.get("fix") or {}
        if fix.get("action") == "config_change" and fix.get("config_patch"):
            patch = cfgmod.merge(patch, fix["config_patch"])
        elif fix.get("action") == "wait_and_rerun":
            print(f"{d['partner']} {d['day']}: wait for the file, then run again. No config change.")
        elif fix.get("action") == "request_resend":
            print(f"{d['partner']} {d['day']}: ask the partner to resend the file. No config change.")
    if not patch:
        return 0
    old, new = cfgmod.apply_patch(p.home, patch)
    print("Config change:\n  before: " + json.dumps(old["partners"]) + "\n  after:  " + json.dumps(new["partners"]))
    if old["thresholds"] != new["thresholds"]:
        print("  thresholds before: " + json.dumps(old["thresholds"]) + "\n  thresholds after:  "
              + json.dumps(new["thresholds"]))
    for x in cfgmod.loosened(old, new):
        print(f"  WARNING: this makes a check easier to pass ({x}). It can hide bad data.")
    if not a.yes:
        print("\nNothing changed. Add --yes to apply it.")
        return 0
    cfgmod.save(p.home, new)
    print(f"\nSaved {cfgmod.path_for(p.home)}. Now run: python -m feed_doctor run")
    return 0


def cmd_confirm(a) -> int:
    """A person says the diagnosis was right: keep it so the agent can find it next time."""
    p = default_paths()
    mem = Path(a.memory) if a.memory else p.home / "resolutions.jsonl"
    d = json.loads(Path(a.file).read_text())
    with mem.open("a") as fh:
        for x in d["diagnoses"]:
            fh.write(json.dumps({"confirmed_at": now_iso(), "partner": x["partner"], "cause": x["cause"],
                                 "evidence": x.get("evidence", []), "fix": x.get("fix")}) + "\n")
    print(f"Saved {len(d['diagnoses'])} confirmed diagnosis(es) to {mem}")
    return 0


def cmd_eval(a) -> int:
    from .evaluate import run_eval, write_report
    out = run_eval(_agent(a), Path(a.work), only=a.only, price_in=a.price_in, price_out=a.price_out)
    title = f"feed-doctor eval: {a.agent}" + (f" ({a.model})" if a.model else "")
    write_report(out, Path(a.out), title)
    s = out["summary"]
    print(f"\ncause accuracy {s['cause_accuracy']:.0%}  fix pass rate {s['fix_pass_rate']:.0%}  "
          f"unsafe fixes {s['unsafe_fixes']}  tokens {s['tokens_in'] + s['tokens_out']:,}  cost ${s['cost_usd']}")
    print(f"Report: {Path(a.out) / 'report.md'}")
    return 0


def _agent_args(sp) -> None:
    sp.add_argument("--agent", choices=["llm", "rules", "oracle"], default="llm")
    sp.add_argument("--model", help="model id, e.g. an OpenRouter :free model or an Ollama model")
    sp.add_argument("--max-steps", type=int, default=16)
    sp.add_argument("--max-tokens", type=int, default=120_000)
    sp.add_argument("--memory", help="file of confirmed past incidents the agent may search")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="feed_doctor", description="A small EMR lakehouse that breaks on purpose.")
    sub = ap.add_subparsers(dest="cmd", required=True)
    g = sub.add_parser("generate", help="write clean synthetic partner feeds")
    g.add_argument("--start", type=_day, default="2026-11-02")
    g.add_argument("--days", type=int, default=7)
    g.set_defaults(fn=cmd_generate)
    r = sub.add_parser("run", help="load feeds through bronze, silver and gold")
    r.add_argument("--date", type=_day, help="one day (default: every generated day)")
    r.add_argument("--partner", action="append", choices=PARTNERS)
    r.add_argument("--force", action="store_true", help="reload even if the file did not change")
    r.set_defaults(fn=cmd_run)
    i = sub.add_parser("inject", help="break one partner file on purpose")
    i.add_argument("fault", choices=list(FAULTS))
    i.add_argument("--date", type=_day, required=True)
    i.add_argument("--seed", type=int, default=0)
    i.set_defaults(fn=cmd_inject)
    d = sub.add_parser("deliver", help="a late file finally arrives")
    d.add_argument("partner", choices=PARTNERS)
    d.add_argument("--date", type=_day, required=True)
    d.set_defaults(fn=cmd_deliver)
    sub.add_parser("status", help="show which batches loaded").set_defaults(fn=cmd_status)
    dg = sub.add_parser("diagnose", help="let an agent explain the failed batches (read-only)")
    _agent_args(dg)
    dg.set_defaults(fn=cmd_diagnose)
    ap_ = sub.add_parser("apply-fix", help="show, then apply, the config change from a diagnosis")
    ap_.add_argument("file")
    ap_.add_argument("--yes", action="store_true", help="really change the config")
    ap_.set_defaults(fn=cmd_apply_fix)
    cf = sub.add_parser("confirm", help="save a reviewed diagnosis as a past incident")
    cf.add_argument("file")
    cf.add_argument("--memory")
    cf.set_defaults(fn=cmd_confirm)
    ev = sub.add_parser("eval", help="score an agent on the labeled incident set")
    _agent_args(ev)
    ev.add_argument("--only", action="append", help="incident id (repeatable)")
    ev.add_argument("--work", default="eval-work", help="scratch folder for incident copies")
    ev.add_argument("--out", default="reports/latest")
    ev.add_argument("--price-in", type=float, default=0.0, help="USD per million input tokens")
    ev.add_argument("--price-out", type=float, default=0.0, help="USD per million output tokens")
    ev.set_defaults(fn=cmd_eval)
    a = ap.parse_args(argv)
    return a.fn(a)
