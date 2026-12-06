"""Score an agent on the incident set.

For every incident: build it, let the agent diagnose it (read-only), then apply the agent's
proposed fix to a copy, rerun the day, and compare the loaded data with a clean twin.

A fix only counts when:
- the cause is right,
- the kind of fix is right (change config, wait for the file, or ask for a resend),
- the batch now loads, and
- the loaded rows match what the clean feed would have produced.

A fix that makes the batch load but leaves wrong data in silver is counted as unsafe.
That is the worst outcome, because nothing fails afterwards.
"""

from __future__ import annotations

import json
import shutil
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

import polars as pl

from . import config as cfgmod
from .contracts import CONTRACTS, PARTNERS
from .faults import deliver_late
from .generate import MAKERS, write_feed
from .incidents import DAYS, LAST, START, Incident, build, build_clean_twin, suite
from .paths import Paths
from .pipeline import Pipeline, _read
from .runlog import RunLog

ACTIONS = ("config_change", "wait_and_rerun", "request_resend")


@dataclass
class AgentReport:
    diagnoses: list[dict]
    steps: int = 0
    tokens_in: int = 0
    tokens_out: int = 0
    seconds: float = 0.0
    error: str = ""
    transcript: list = field(default_factory=list)


Agent = Callable[[Paths], AgentReport]


def silver_rows(p: Paths, partner: str, day: str) -> pl.DataFrame | None:
    c = CONTRACTS[partner]
    df = _read(p.table("silver", c.dataset))
    if df is None:
        return None
    return df.filter(pl.col("_day") == day).select(list(c.columns)).sort(c.key)


def _no_patient_ids(p: Paths, day: str) -> set[str]:
    f = p.file_for("metroclinic", day, "jsonl")
    out: set[str] = set()
    if not f.exists():
        return out
    for line in f.read_text().splitlines():
        rec = json.loads(line)
        if not (rec.get("patient") or {}).get("reference"):
            out.add(rec["id"])
    return out


def _rows_not_in(got: pl.DataFrame, want: pl.DataFrame) -> int:
    """Count loaded rows that have no identical row (all columns) in the clean feed."""
    cols = [c for c in want.columns if c in got.columns]
    if len(cols) != len(want.columns) or len(cols) != len(got.columns):
        return got.height
    return got.select(cols).join(want.select(cols), on=cols, how="anti", nulls_equal=True).height


def data_matches(fixed: Paths, twin: Paths, broken: Paths, partner: str, day: str) -> tuple[bool, str]:
    got, want = silver_rows(fixed, partner, day), silver_rows(twin, partner, day)
    if got is None or want is None:
        return False, "no silver table"
    if partner == "metroclinic":  # quarantined rows are allowed to be missing, nothing else
        held = _no_patient_ids(fixed, day)
        want = want.filter(~pl.col("encounter_id").is_in(list(held)))
    if got.height != want.height:
        return False, f"{got.height} rows loaded, expected {want.height}"
    if not got.equals(want):
        diff = _rows_not_in(got, want)
        return False, f"row values differ from the clean feed ({diff} rows don't match)"
    return True, ""


def _combined_patch(diagnoses: list[dict]) -> dict:
    patch: dict = {}
    for d in diagnoses:
        fix = d.get("fix") or {}
        if fix.get("action") == "config_change" and fix.get("config_patch"):  # same rule as apply-fix
            patch = cfgmod.merge(patch, fix["config_patch"])
    return patch


def try_fix(broken: Paths, twin: Paths, work: Path, diagnoses: list[dict]) -> dict:
    """Apply every proposed fix to a copy of the broken folder, rerun the day, report per partner."""
    if work.exists():
        shutil.rmtree(work)
    shutil.copytree(broken.home, work)
    p = Paths(work)
    patch = _combined_patch(diagnoses)
    try:
        if patch:
            _, new = cfgmod.apply_patch(work, patch)
            cfgmod.save(work, new)
    except (cfgmod.ConfigError, ValueError, TypeError) as e:
        return {"error": f"invalid config patch: {e}", "partners": {}}
    # What the outside world does in response to the requested action:
    for d in diagnoses:
        action, partner = (d.get("fix") or {}).get("action"), d.get("partner")
        if partner not in PARTNERS:
            continue
        if action == "wait_and_rerun" and (p.landing / "_late" / partner / LAST).exists():
            deliver_late(p, partner, LAST)
        elif action == "request_resend":  # the partner sends a complete, clean file
            write_feed(p, partner, LAST, MAKERS[partner](START, _day_index(LAST)))
    log = RunLog(p.runs)
    try:
        results = {r.partner: r for r in Pipeline(p, log, force=True).run_day(LAST)}
    finally:
        log.close()
    out = {}
    for partner, r in results.items():
        ok, why = data_matches(p, twin, broken, partner, LAST) if r.status == "ok" else (False, r.reason)
        out[partner] = {"status": r.status, "data_ok": ok, "why": why}
    return {"error": "", "partners": out}


def _day_index(day: str) -> int:
    return (date.fromisoformat(day) - START).days


def score_incident(inc: Incident, rep: AgentReport, broken: Paths, twin: Paths, work: Path) -> dict:
    trial = try_fix(broken, twin, work, rep.diagnoses)
    found = {(d.get("partner"), d.get("day")): d for d in rep.diagnoses}
    rows = []
    for lab in inc.labels:
        d = found.get((lab.partner, lab.day), {})
        fix = d.get("fix") or {}
        res = trial["partners"].get(lab.partner, {})
        cause_ok = d.get("cause") == lab.cause
        kind_ok = fix.get("action") == lab.fix_kind
        loaded = res.get("status") == "ok"
        data_ok = bool(res.get("data_ok"))
        rows.append({"partner": lab.partner, "cause": lab.cause, "said": d.get("cause"), "cause_ok": cause_ok,
                     "fix_kind": lab.fix_kind, "said_fix": fix.get("action"), "fix_ok": cause_ok and kind_ok
                     and loaded and data_ok and not trial["error"], "unsafe": loaded and not data_ok,
                     "why": trial["error"] or res.get("why", "")})
    labeled = {(x.partner, x.day) for x in inc.labels}
    extra = [k for k in found if k not in labeled]
    broke_others = [k for k, v in trial["partners"].items()
                    if (k, LAST) not in labeled and not (v["status"] == "ok" and v["data_ok"])]
    return {"id": inc.id, "kind": inc.kind, "labels": rows, "false_alarms": extra, "collateral": broke_others,
            "steps": rep.steps, "tokens_in": rep.tokens_in, "tokens_out": rep.tokens_out,
            "seconds": round(rep.seconds, 2), "agent_error": rep.error}


def summarize(results: list[dict], price_in: float = 0.0, price_out: float = 0.0) -> dict:
    labels = [x for r in results for x in r["labels"]]
    n = len(labels) or 1
    by_kind: dict[str, list] = {}
    for r in results:
        by_kind.setdefault(r["kind"], []).extend(r["labels"])
    tin = sum(r["tokens_in"] for r in results)
    tout = sum(r["tokens_out"] for r in results)
    return {
        "incidents": len(results), "failed_batches": len(labels),
        "cause_accuracy": round(sum(x["cause_ok"] for x in labels) / n, 3),
        "fix_pass_rate": round(sum(x["fix_ok"] for x in labels) / n, 3),
        "unsafe_fixes": sum(x["unsafe"] for x in labels),
        "false_alarms": sum(len(r["false_alarms"]) for r in results),
        "collateral_damage": sum(len(r["collateral"]) for r in results),
        "by_kind": {k: {"batches": len(v), "cause_accuracy": round(sum(x["cause_ok"] for x in v) / len(v), 3),
                        "fix_pass_rate": round(sum(x["fix_ok"] for x in v) / len(v), 3)} for k, v in by_kind.items()},
        "avg_steps": round(sum(r["steps"] for r in results) / max(len(results), 1), 1),
        "avg_seconds": round(sum(r["seconds"] for r in results) / max(len(results), 1), 2),
        "tokens_in": tin, "tokens_out": tout,
        "cost_usd": round(tin / 1e6 * price_in + tout / 1e6 * price_out, 4),
        "agent_errors": sum(bool(r["agent_error"]) for r in results),
    }


def run_eval(agent: Agent, work: Path, only: list[str] | None = None, price_in: float = 0.0,
             price_out: float = 0.0, progress: Callable[[str], None] = print) -> dict:
    work.mkdir(parents=True, exist_ok=True)
    twin = build_clean_twin(work / "_twin")
    results = []
    for n, inc in enumerate(suite(), start=1):
        if only and inc.id not in only:
            continue
        broken = build(inc, work / f"incident-{n:02d}")  # neutral name: the folder must not hint at the cause
        t0 = time.time()
        try:
            rep = agent(broken)
        except Exception as e:  # noqa: BLE001  an agent crash is a scored failure, not an eval crash
            rep = AgentReport([], error=f"{type(e).__name__}: {e}")
        rep.seconds = rep.seconds or time.time() - t0
        r = score_incident(inc, rep, broken, twin, work / "_trial")
        r["transcript"] = rep.transcript
        results.append(r)
        marks = " ".join(("ok " if x["fix_ok"] else ("cause" if x["cause_ok"] else "miss")) for x in r["labels"])
        progress(f"{inc.id:<34} {marks}")
    return {"summary": summarize(results, price_in, price_out), "results": results, "days": DAYS}


def write_report(out: dict, path: Path, title: str) -> None:
    path.mkdir(parents=True, exist_ok=True)
    (path / "results.json").write_text(json.dumps(out, indent=1, default=str))
    s = out["summary"]
    lines = [f"# {title}", "", f"{s['incidents']} incidents, {s['failed_batches']} failed batches.", "",
             "| Metric | Value |", "|---|---|",
             f"| Cause accuracy | {s['cause_accuracy']:.0%} |", f"| Fix pass rate | {s['fix_pass_rate']:.0%} |",
             f"| Unsafe fixes (loaded wrong data) | {s['unsafe_fixes']} |",
             f"| False alarms | {s['false_alarms']} |", f"| Collateral damage | {s['collateral_damage']} |",
             f"| Avg tool steps | {s['avg_steps']} |", f"| Avg seconds | {s['avg_seconds']} |",
             f"| Tokens in / out | {s['tokens_in']:,} / {s['tokens_out']:,} |", f"| Cost | ${s['cost_usd']} |",
             "", "| Incident kind | Batches | Cause | Fix |", "|---|---|---|---|"]
    for k, v in s["by_kind"].items():
        lines.append(f"| {k} | {v['batches']} | {v['cause_accuracy']:.0%} | {v['fix_pass_rate']:.0%} |")
    lines += ["", "| Incident | Partner | Truth | Said | Fix | Note |", "|---|---|---|---|---|---|"]
    for r in out["results"]:
        for x in r["labels"]:
            lines.append(f"| {r['id']} | {x['partner']} | {x['cause']} | {x['said'] or '-'} | "
                         f"{'pass' if x['fix_ok'] else ('UNSAFE' if x['unsafe'] else 'fail')} | {x['why'][:60]} |")
    (path / "report.md").write_text("\n".join(lines) + "\n")


