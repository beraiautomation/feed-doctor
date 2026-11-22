"""Read-only tools the triage agent can call.

Guardrails live here, not in the prompt:
- nothing here writes anything,
- patient fields (MRN, birth date, zip, patient id) are masked before any text leaves this module,
- only pipeline source files can be read, not the fault injector, incidents or eval code,
- late files sitting on the partner's side (landing/_late) are invisible, like in real life,
- every result is cut to a size limit, so one call can't flood the context.
"""

from __future__ import annotations

import json
import re
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

import polars as pl

from .. import config as cfgmod
from ..contracts import CONTRACTS, PARTNERS
from ..paths import Paths
from ..pipeline import _read

MAX_CHARS = 4000
CODE_FILES = ("pipeline.py", "dq.py", "contracts.py", "config.py")
PKG = Path(__file__).resolve().parent.parent

# ---------- masking ----------

_MASK = {"mrn": lambda v: "MRN" + "*" * 7, "birth_date": lambda v: "****-**-**", "zip": lambda v: "*****",
         "patient_id": lambda v: (v[:1] + "*****") if v else v}
_PID = re.compile(r"\bP\d{5}\b")
_MRN = re.compile(r"\bMRN\d{7}\b")


def mask_text(s: str) -> str:
    """Last line of defense for free text: hide anything shaped like a patient id or MRN."""
    return _MRN.sub("MRN*******", _PID.sub("P*****", s))


def mask_record(rec: dict) -> dict:
    out = {}
    for k, v in rec.items():
        if k in _MASK and isinstance(v, str):
            out[k] = _MASK[k](v)
        elif k == "patient" and isinstance(v, dict):
            out[k] = {**v, "reference": "Patient/P*****" if v.get("reference") else v.get("reference")}
        else:
            out[k] = v
    return out


def _cut(obj) -> str:
    s = mask_text(json.dumps(obj, default=str))
    return s if len(s) <= MAX_CHARS else s[:MAX_CHARS] + f"... [cut, {len(s)} chars total]"


def _shape(v: str) -> str:
    """'98.2 mg/dL' -> '9.9 a/a'. Shows format changes without showing values."""
    s = re.sub(r"[A-Za-z]+", "a", re.sub(r"\d+", "9", v))
    return s[:24]


class Tools:
    def __init__(self, paths: Paths, memory: Path | None = None):
        self.p, self.memory = paths, memory

    # ---------- helpers ----------

    def _events(self) -> list[dict]:
        out = []
        if not self.p.runs.exists():
            return out
        for d in sorted(self.p.runs.iterdir(), key=lambda x: (x / "events.jsonl").stat().st_mtime_ns
                        if (x / "events.jsonl").exists() else 0):
            f = d / "events.jsonl"
            if f.exists():
                out += [json.loads(x) for x in f.read_text().splitlines() if x.strip()]
        return out

    def _file(self, partner: str, day: str) -> Path:
        return self.p.file_for(partner, day, CONTRACTS[partner].fmt)

    def _check(self, partner: str, day: str | None = None) -> str | None:
        if partner not in PARTNERS:
            return f"unknown partner {partner!r}; partners are {list(PARTNERS)}"
        if day is not None and not re.fullmatch(r"\d{4}-\d{2}-\d{2}", str(day)):
            return "day must look like 2026-11-06"
        return None

    def _records(self, partner: str, day: str) -> tuple[list[str], list[dict], str]:
        f = self._file(partner, day)
        text = f.read_text()
        if CONTRACTS[partner].fmt == "csv":
            import csv
            import io
            rows = list(csv.reader(io.StringIO(text)))
            header = rows[0] if rows else []
            return header, [dict(zip(header, r)) for r in rows[1:] if r], text
        recs = []
        for line in text.splitlines():
            try:
                recs.append(json.loads(line))
            except json.JSONDecodeError:
                recs.append({"_unreadable": line[:60]})
        return sorted({k for r in recs for k in r}), recs, text

    # ---------- tools ----------

    def list_failures(self) -> str:
        """Failed batches, with the checks that failed in the latest run of each."""
        state = _read(self.p.table("state", "batches"))
        if state is None:
            return _cut({"failed": [], "note": "nothing has run"})
        failed = state.filter(pl.col("status") == "failed").select("partner", "day").to_dicts()
        ev = self._events()
        out = []
        for b in failed:
            last_run = max((e["run_id"] for e in ev if e.get("partner") == b["partner"] and e.get("day") == b["day"]
                            and e["event"] == "batch.end"), default=None)
            checks = sorted({e["check"] for e in ev if e.get("run_id") == last_run and e["event"] == "dq"
                             and e.get("partner") == b["partner"] and e.get("day") == b["day"]
                             and e.get("status") == "fail"})
            out.append({**b, "failed_checks": checks})
        ok = state.filter(pl.col("status") == "ok").group_by("partner").agg(pl.col("day").max().alias("last_ok_day"))
        return _cut({"failed": out, "last_ok_day": {r["partner"]: r["last_ok_day"] for r in ok.to_dicts()}})

    def read_events(self, partner: str, day: str, limit: int = 30) -> str:
        """Log events for one batch, newest run first (data-quality results, config notes, errors)."""
        if err := self._check(partner, day):
            return err
        ev = [e for e in self._events() if e.get("partner") == partner and e.get("day") == day]
        ev = list(reversed(ev))[: max(1, min(int(limit), 60))]
        keep = ("run_id", "level", "event", "check", "status", "metric", "threshold", "detail", "sample", "reason",
                "rows", "merged")
        return _cut([{k: e[k] for k in keep if k in e} for e in ev])

    def peek_file(self, partner: str, day: str, lines: int = 5) -> str:
        """First few rows of a partner file (patient fields masked), plus size and row count."""
        if err := self._check(partner, day):
            return err
        f = self._file(partner, day)
        if not f.exists():
            days = sorted(x.name for x in (self.p.landing / partner).iterdir() if x.is_dir()) \
                if (self.p.landing / partner).exists() else []
            return _cut({"file": f"landing/{partner}/{day}/{f.name}", "exists": False,
                         "days_present_for_partner": days})
        header, recs, text = self._records(partner, day)
        n = max(1, min(int(lines), 10))
        return _cut({"file": f"landing/{partner}/{day}/{f.name}", "exists": True, "bytes": len(text.encode()),
                     "lines": text.count("\n") + (0 if text.endswith("\n") else 1), "columns": header,
                     "ends_with_newline": text.endswith("\n"), "first_rows": [mask_record(r) for r in recs[:n]],
                     "last_line": mask_text(text.rstrip("\n").splitlines()[-1][:160]) if text else ""})

    def compare_with_previous(self, partner: str, day: str) -> str:
        """Compare a file with the partner's last day that loaded fine: columns, size and value formats."""
        if err := self._check(partner, day):
            return err
        state = _read(self.p.table("state", "batches"))
        prev = None
        if state is not None:
            ok = state.filter((pl.col("partner") == partner) & (pl.col("status") == "ok") & (pl.col("day") < day))
            prev = ok["day"].max() if ok.height else None
        if prev is None:
            return "no earlier good day to compare with"
        if not self._file(partner, day).exists():
            return _cut({"day": day, "exists": False, "previous_good_day": prev})

        def profile(d: str) -> dict:
            header, recs, text = self._records(partner, d)
            flat = recs
            if CONTRACTS[partner].fmt == "jsonl":
                flat = [{"id": r.get("id"), "patient.reference": (r.get("patient") or {}).get("reference"),
                         "type": r.get("type"), "status": r.get("status"),
                         "period.start": (r.get("period") or {}).get("start")} for r in recs]
            cols = sorted({k for r in flat for k in r})
            prof = {}
            for col in cols:
                vals = [r.get(col) for r in flat]
                shapes = Counter("<missing>" if v in (None, "") else _shape(str(v)) for v in vals)
                prof[col] = dict(shapes.most_common(3))
            times = [str(r.get("collected_at") or r.get("updated_at") or (r.get("period") or {}).get("start") or "")
                     for r in recs]
            hours = Counter(t[11:13] for t in times if len(t) >= 13)
            key = {"riverlab": "result_id", "northside": "patient_id", "metroclinic": "id"}[partner]
            keys = [r.get(key) for r in recs]
            return {"day": d, "rows": len(recs), "bytes": len(text.encode()), "columns": header,
                    "repeated_keys": len(keys) - len(set(keys)),
                    "exact_duplicate_rows": len(recs) - len({json.dumps(r, sort_keys=True) for r in recs}),
                    "value_formats": prof, "hours_seen": f"{min(hours, default='-')}..{max(hours, default='-')}",
                    "dates_in_times": dict(Counter(t[:10] for t in times if t))}

        return _cut({"now": profile(day), "previous_good": profile(prev)})

    def read_config(self) -> str:
        """Current pipeline settings, what each setting does, and when the file last changed."""
        f = cfgmod.path_for(self.p.home)
        state = _read(self.p.table("state", "batches"))
        last_ok: dict = {}
        if state is not None:
            ok = state.filter(pl.col("status") == "ok").group_by("partner").agg(pl.col("updated_at").max())
            last_ok = {r["partner"]: r["updated_at"] for r in ok.to_dicts()}
        changed = datetime.fromtimestamp(f.stat().st_mtime, UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ") if f.exists() else None
        return _cut({"config": cfgmod.load(self.p.home), "config_file_last_changed": changed,
                     "last_successful_load_by_partner": last_ok, "settings_help": cfgmod.describe()})

    def read_code(self, file: str, start: int = 1, end: int = 80) -> str:
        """Read part of a pipeline source file. Allowed: pipeline.py, dq.py, contracts.py, config.py."""
        if file not in CODE_FILES:
            return f"not allowed; you can read {list(CODE_FILES)}"
        lines = (PKG / file).read_text().splitlines()
        start, end = max(1, int(start)), min(len(lines), int(end), int(start) + 120)
        body = "\n".join(f"{i:>4}  {lines[i - 1]}" for i in range(start, end + 1))
        return body[:MAX_CHARS] + f"\n[{file} has {len(lines)} lines]"

    def search_past_incidents(self, query: str) -> str:
        """Past incidents a person confirmed, with their cause and fix. Matches on words."""
        if not self.memory or not self.memory.exists():
            return "no past incidents recorded"
        words = {w for w in re.findall(r"[a-z0-9_.]+", query.lower()) if len(w) > 2}
        rows = [json.loads(x) for x in self.memory.read_text().splitlines() if x.strip()]
        scored = sorted(((len(words & set(re.findall(r"[a-z0-9_.]+", json.dumps(r).lower()))), r) for r in rows),
                        key=lambda t: -t[0])
        return _cut([r for s, r in scored[:5] if s > 0] or "no match")


SPECS = [
    ("list_failures", "List failed batches and the checks that failed. Start here.", {}),
    ("read_events", "Read log events for one failed batch.",
     {"partner": "string", "day": "string", "limit": "integer"}),
    ("peek_file", "Look at the first rows of a partner file (patient fields are masked).",
     {"partner": "string", "day": "string", "lines": "integer"}),
    ("compare_with_previous", ("Compare a file with the partner's last good day: columns, row counts, "
                               "repeated keys, value formats and which dates the times fall on."),
     {"partner": "string", "day": "string"}),
    ("read_config", "Read the pipeline settings, what each setting does, and when they last changed.", {}),
    ("read_code", "Read lines of pipeline code: pipeline.py, dq.py, contracts.py or config.py.",
     {"file": "string", "start": "integer", "end": "integer"}),
    ("search_past_incidents", "Search incidents people confirmed before.", {"query": "string"}),
]
REQUIRED = {"read_events": ["partner", "day"], "peek_file": ["partner", "day"],
            "compare_with_previous": ["partner", "day"], "read_code": ["file"], "search_past_incidents": ["query"]}


def openai_tools() -> list[dict]:
    out = []
    for name, desc, params in SPECS:
        out.append({"type": "function", "function": {"name": name, "description": desc, "parameters": {
            "type": "object", "properties": {k: {"type": v} for k, v in params.items()},
            "required": REQUIRED.get(name, [])}}})
    return out
