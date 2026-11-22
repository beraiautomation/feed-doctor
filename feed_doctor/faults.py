"""Break a partner file on purpose, the way real partner feeds break.

Each injected fault writes an answer key to faults/<id>.json. The agent in step 2 never
sees these files; the eval uses them to check if the agent found the right cause.
"""

from __future__ import annotations

import csv
import io
import json
import random
import shutil
from datetime import UTC, datetime, timedelta
from pathlib import Path

from .paths import Paths

FAULTS = {
    "schema_drift": ("riverlab", "The partner renamed the column loinc_code to loinc.",
                     "Map loinc back to loinc_code at ingest, and ask the partner to confirm the new layout."),
    "duplicate_rows": ("riverlab", "The partner sent about 30% of the rows twice in one file.",
                       "Drop exact duplicate rows before the merge, and tell the partner their export repeats rows."),
    "late_file": ("metroclinic", "The day's file did not arrive on time.",
                  "Wait for the file and rerun the day; nothing downstream should be changed by hand."),
    "bad_codes": ("riverlab", "About 20% of rows use local lab codes like GLU instead of LOINC.",
                  "Add a local-code to LOINC mapping for this partner, or send the rows back for correction."),
    "tz_shift": ("riverlab", "Times are local (UTC-5) but still marked as UTC, so they are 5 hours off.",
                 "Convert the partner's times from America/New_York to UTC at ingest."),
    "null_ids": ("metroclinic", "About 15% of encounters have no patient reference.",
                 "Quarantine encounters without a patient and ask the partner to resend them."),
    "type_change": ("riverlab", "The value column now has units inside it, like '98.2 mg/dL'.",
                    "Parse the number out of the value text, or ask the partner to send units only in the unit column."),
    "truncated_file": ("northside", "The file was cut off partway through, so most rows are missing.",
                       "Ask the partner to resend the full file, then rerun the day."),
    "key_collision": ("riverlab", "About 10% of results reuse another result's id but have different values.",
                      "Ask the partner to resend with unique ids; dropping duplicates would lose real results."),
}


def _rows(path: Path) -> tuple[list[str], list[dict]]:
    with path.open(newline="") as fh:
        r = csv.DictReader(fh)
        return list(r.fieldnames or []), list(r)


def _write(path: Path, header: list[str], rows: list[dict]) -> None:
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=header)
    w.writeheader()
    w.writerows(rows)
    path.write_text(buf.getvalue())


def _shift(ts: str, hours: int) -> str:
    t = datetime.strptime(ts, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC) + timedelta(hours=hours)
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def inject(paths: Paths, fault: str, day: str, seed: int = 0) -> dict:
    """Apply one fault to one day's file and return its answer key."""
    if fault not in FAULTS:
        raise ValueError(f"unknown fault {fault!r}; choose from {', '.join(FAULTS)}")
    partner, summary, fix = FAULTS[fault]
    fmt = "jsonl" if partner == "metroclinic" else "csv"
    f = paths.file_for(partner, day, fmt)
    if not f.exists():
        raise FileNotFoundError(f"no file to break at {f}; run generate first")
    rng = random.Random(f"{fault}-{day}-{seed}")

    if fault == "schema_drift":
        header, rows = _rows(f)
        _write(f, ["loinc" if h == "loinc_code" else h for h in header],
               [{("loinc" if k == "loinc_code" else k): v for k, v in r.items()} for r in rows])
    elif fault == "duplicate_rows":
        header, rows = _rows(f)
        rows += rng.sample(rows, int(len(rows) * 0.3))
        rng.shuffle(rows)
        _write(f, header, rows)
    elif fault == "late_file":
        late = paths.landing / "_late" / partner / day
        late.mkdir(parents=True, exist_ok=True)
        shutil.move(str(f), late / f.name)
    elif fault == "bad_codes":
        local = {"2345-7": "GLU", "718-7": "HGB", "2160-0": "CREAT", "4548-4": "A1C", "2093-3": "CHOL", "6690-2": "WBC"}
        header, rows = _rows(f)
        for r in rng.sample(rows, int(len(rows) * 0.2)):
            r["loinc_code"] = local[r["loinc_code"]]
        _write(f, header, rows)
    elif fault == "tz_shift":
        header, rows = _rows(f)
        for r in rows:
            r["collected_at"] = _shift(r["collected_at"], -5)  # New York wall clock, still marked Z
        _write(f, header, rows)
    elif fault == "null_ids":
        lines = f.read_text().splitlines()
        out = []
        for line in lines:
            rec = json.loads(line)
            if rng.random() < 0.15:
                rec.pop("patient", None)
            out.append(json.dumps(rec))
        f.write_text("\n".join(out) + "\n")
    elif fault == "type_change":
        header, rows = _rows(f)
        for r in rows:
            r["value"] = f"{r['value']} {r['unit']}"
        _write(f, header, rows)
    elif fault == "truncated_file":
        data = f.read_bytes()
        f.write_bytes(data[: int(len(data) * 0.4)])  # cut mid-row, like a dropped transfer
    elif fault == "key_collision":
        header, rows = _rows(f)
        ids = [r["result_id"] for r in rows]
        for r in rng.sample(rows, int(len(rows) * 0.1)):
            r["result_id"] = rng.choice([i for i in ids if i != r["result_id"]])  # a different row's id
        _write(f, header, rows)

    key = {"id": f"{day}-{partner}-{fault}", "fault": fault, "partner": partner, "day": day,
           "summary": summary, "fix": fix}
    paths.faults.mkdir(parents=True, exist_ok=True)
    (paths.faults / f"{key['id']}.json").write_text(json.dumps(key, indent=1))
    return key


def deliver_late(paths: Paths, partner: str, day: str) -> Path:
    """The late file finally arrives: move it into the landing folder."""
    src_dir = paths.landing / "_late" / partner / day
    files = list(src_dir.glob("*")) if src_dir.exists() else []
    if not files:
        raise FileNotFoundError(f"no late file waiting for {partner} {day}")
    dest = paths.landing / partner / day
    dest.mkdir(parents=True, exist_ok=True)
    out = dest / files[0].name
    shutil.move(str(files[0]), out)
    return out
