"""Two non-LLM agents.

- `rules_agent`: the baseline. It maps each failed check to a cause with fixed rules, the way a
  runbook would. It never looks at config or code, so it can't spot our own mistakes.
- `oracle_agent`: reads the answer key and returns the right fix. Only used to prove the eval
  can give full marks. It is never a real result.
"""

from __future__ import annotations

import json

from ..evaluate import AgentReport
from ..paths import Paths
from .tools import Tools

LOCAL_CODES = {"GLU": "2345-7", "HGB": "718-7", "CREAT": "2160-0", "A1C": "4548-4", "CHOL": "2093-3",
               "WBC": "6690-2"}

RULES = [  # (check prefix, cause, action)
    ("file.present", "late_file", "wait_and_rerun"),
    ("file.parse", "truncated_file", "request_resend"),
    ("volume", "truncated_file", "request_resend"),
    ("contract.columns", "schema_drift", "config_change"),
    ("cast.value", "type_change", "config_change"),
    ("not_null.patient_id", "null_ids", "config_change"),
    ("unique.", "duplicate_rows", "config_change"),
    ("reference.loinc", "bad_codes", "config_change"),
    ("time.window", "tz_shift", "config_change"),
]


def _patch(partner: str, cause: str, tools: Tools, day: str) -> dict | None:
    if cause == "schema_drift":
        cmp = json.loads(tools.compare_with_previous(partner, day))
        now, before = cmp["now"]["columns"], cmp["previous_good"]["columns"]
        new, gone = [c for c in now if c not in before], [c for c in before if c not in now]
        return {"rename_columns": dict(zip(new, gone))} if len(new) == len(gone) == 1 else None
    return {"duplicate_rows": {"drop_exact_duplicates": True}, "bad_codes": {"code_map": LOCAL_CODES},
            "tz_shift": {"source_timezone": "America/New_York"}, "null_ids": {"quarantine_null_patient": True},
            "type_change": {"value_strip_units": True}}.get(cause)


def rules_agent(paths: Paths) -> AgentReport:
    tools = Tools(paths)
    failures = json.loads(tools.list_failures())["failed"]
    out, steps = [], 1
    for b in failures:
        checks = b["failed_checks"]
        hit = next(((cause, action) for pre, cause, action in RULES if any(c.startswith(pre) for c in checks)),
                   ("unknown", "request_resend"))
        cause, action = hit
        fix = {"action": action}
        if action == "config_change":
            steps += 1
            p = _patch(b["partner"], cause, tools, b["day"])
            if p:
                fix["config_patch"] = {"partners": {b["partner"]: p}}
        out.append({"partner": b["partner"], "day": b["day"], "cause": cause, "fix": fix,
                    "evidence": [f"failed checks: {checks}"], "confidence": 0.5})
    return AgentReport(out, steps=steps)


def oracle_agent(paths: Paths) -> AgentReport:
    from ..incidents import BUILT, suite
    iid = BUILT[str(paths.home.resolve())]
    inc = next(i for i in suite() if i.id == iid)
    patches = {"schema_drift": {"rename_columns": {"loinc": "loinc_code"}},
               "duplicate_rows": {"drop_exact_duplicates": True}, "bad_codes": {"code_map": LOCAL_CODES},
               "tz_shift": {"source_timezone": "America/New_York"}, "null_ids": {"quarantine_null_patient": True},
               "type_change": {"value_strip_units": True}}
    out = []
    for lab in inc.labels:
        fix = {"action": lab.fix_kind}
        if lab.cause == "pipeline_config":
            fix["config_patch"] = {"partners": {p: {k: None for k in v} for p, v in inc.bad_config["partners"].items()}}
        elif lab.cause in patches:
            fix["config_patch"] = {"partners": {lab.partner: patches[lab.cause]}}
        out.append({"partner": lab.partner, "day": lab.day, "cause": lab.cause, "fix": fix})
    return AgentReport(out)
