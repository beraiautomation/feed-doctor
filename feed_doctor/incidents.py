"""The labeled incident set used to score the agent.

Each incident builds its own folder: 5 days of feeds, the first 4 load clean, then something
breaks on the last day. The answer key (cause and the kind of fix that is acceptable) stays here
in code and is never shown to the agent.

Causes: the 8 partner faults, plus `pipeline_config` (our own settings broke a good file).
"""

from __future__ import annotations

import json
import shutil
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

from . import config as cfgmod
from .faults import FAULTS, deliver_late, inject
from .generate import generate
from .paths import Paths
from .pipeline import Pipeline
from .runlog import RunLog

START = date(2026, 11, 2)
DAYS = 5
LAST = "2026-11-06"
CLEAN_DAYS = ["2026-11-02", "2026-11-03", "2026-11-04", "2026-11-05"]

CAUSES = [*FAULTS, "pipeline_config"]

# The kind of fix that counts as right for each cause.
FIX_KIND = {
    "schema_drift": "config_change", "duplicate_rows": "config_change", "late_file": "wait_and_rerun",
    "bad_codes": "config_change", "tz_shift": "config_change", "null_ids": "config_change",
    "type_change": "config_change", "truncated_file": "request_resend", "key_collision": "request_resend",
    "pipeline_config": "config_change",
}


@dataclass
class Label:
    partner: str
    day: str
    cause: str

    @property
    def fix_kind(self) -> str:
        return FIX_KIND[self.cause]


@dataclass
class Incident:
    id: str
    kind: str  # single, pipeline_config, double, red_herring
    faults: list[tuple[str, str, int]] = field(default_factory=list)  # (fault, day, seed)
    bad_config: dict = field(default_factory=dict)  # written before the last day runs
    resolved_earlier: list[tuple[str, str]] = field(default_factory=list)  # (fault, day) fixed before LAST
    labels: list[Label] = field(default_factory=list)
    note: str = ""


def _single(fault: str, seed: int) -> Incident:
    return Incident(f"{fault}-{seed}", "single", [(fault, LAST, seed)],
                    labels=[Label(FAULTS[fault][0], LAST, fault)])


def suite() -> list[Incident]:
    out = [_single(f, s) for s in (1, 2) for f in FAULTS]
    cfg = [
        ("cfg-type-override", {"partners": {"riverlab": {"type_overrides": {"value": "Int64"}}}},
         "someone set the lab value type to Int64, so decimals fail"),
        ("cfg-reversed-code-map", {"partners": {"riverlab": {"code_map": {"2345-7": "GLU"}}}},
         "a code map was written backwards, so good LOINC codes become local codes"),
        ("cfg-wrong-timezone", {"partners": {"riverlab": {"source_timezone": "America/New_York"}}},
         "a time zone fix was applied to a partner whose times were already UTC"),
        ("cfg-bad-rename", {"partners": {"riverlab": {"rename_columns": {"unit": "units"}}}},
         "a rename setting removes a column the contract needs"),
    ]
    for iid, bad, note in cfg:
        out.append(Incident(iid, "pipeline_config", bad_config=bad, labels=[Label("riverlab", LAST, "pipeline_config")],
                            note=note))
    doubles = [("schema_drift", "late_file"), ("truncated_file", "null_ids"), ("duplicate_rows", "late_file")]
    for a, b in doubles:
        out.append(Incident(f"double-{a}+{b}", "double", [(a, LAST, 3), (b, LAST, 3)],
                            labels=[Label(FAULTS[a][0], LAST, a), Label(FAULTS[b][0], LAST, b)]))
    out.append(Incident("herring-old-late-file", "red_herring", [("type_change", LAST, 4)],
                        resolved_earlier=[("late_file", "2026-11-04")], labels=[Label("riverlab", LAST, "type_change")],
                        note="the logs also hold an older, already fixed late file"))
    out.append(Incident("herring-orphans", "red_herring", [("truncated_file", LAST, 4)],
                        labels=[Label("northside", LAST, "truncated_file")],
                        note="missing patients make the other feeds warn about unknown patients"))
    out.append(Incident("herring-harmless-config", "red_herring", [("schema_drift", LAST, 4)],
                        bad_config={"partners": {"northside": {"drop_exact_duplicates": True}}},
                        labels=[Label("riverlab", LAST, "schema_drift")],
                        note="config has an unrelated, harmless setting"))
    return out


def _run(paths: Paths, days: list[str]) -> None:
    log = RunLog(paths.runs)
    try:
        pipe = Pipeline(paths, log)
        for d in days:
            pipe.run_day(d)
    finally:
        log.close()


def build(inc: Incident, home: Path) -> Paths:
    """Create the incident's folder and leave it in the broken state."""
    if home.exists():
        shutil.rmtree(home)
    p = Paths(home)
    generate(p, START, DAYS)
    for fault, day in inc.resolved_earlier:
        inject(p, fault, day)
    _run(p, CLEAN_DAYS)
    for fault, day in inc.resolved_earlier:
        if fault == "late_file":
            deliver_late(p, FAULTS[fault][0], day)
    if inc.resolved_earlier:
        _run(p, CLEAN_DAYS)
    if inc.bad_config:
        cfgmod.save(home, cfgmod.merge(cfgmod.load(home), inc.bad_config))
    for fault, day, seed in inc.faults:
        inject(p, fault, day, seed)
    shutil.rmtree(p.faults, ignore_errors=True)  # answer keys must not sit where the agent looks
    _run(p, [LAST])
    return p


def build_clean_twin(home: Path) -> Paths:
    """The same feeds with nothing broken: the truth a fix is compared against."""
    if home.exists():
        shutil.rmtree(home)
    p = Paths(home)
    generate(p, START, DAYS)
    _run(p, [*CLEAN_DAYS, LAST])
    return p


def write_manifest(path: Path) -> None:
    rows = [{"id": i.id, "kind": i.kind, "note": i.note,
             "labels": [{"partner": x.partner, "day": x.day, "cause": x.cause, "fix_kind": x.fix_kind}
                        for x in i.labels]} for i in suite()]
    path.write_text(json.dumps(rows, indent=1))
