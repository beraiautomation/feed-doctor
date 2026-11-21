"""Make fake EMR feeds for three partners, one file per partner per day.

Everything is synthetic and seeded, so the same command always makes the same files.
No real patient data is used anywhere in this project.
"""

from __future__ import annotations

import csv
import json
import random
from datetime import UTC, date, datetime, timedelta

from .contracts import LOINC
from .paths import Paths

FIRST_DAY_PATIENTS = 200
NEW_PATIENTS_PER_DAY = 10
UPDATES_PER_DAY = 15
LABS_PER_DAY = 150
ENCOUNTERS_PER_DAY = 60

# Normal ranges, so values look like real lab results.
_RANGES = {"2345-7": (70, 180), "718-7": (11, 17), "2160-0": (0.6, 1.4),
           "4548-4": (4.8, 9.5), "2093-3": (140, 260), "6690-2": (4, 11)}


def _day(start: date, i: int) -> date:
    return start + timedelta(days=i)


def patients_known(i: int) -> int:
    """How many patients exist after day i (0-based)."""
    return FIRST_DAY_PATIENTS + NEW_PATIENTS_PER_DAY * i


def _pid(n: int) -> str:
    return f"P{n:05d}"


def _ts(d: date, rng: random.Random) -> datetime:
    return datetime(d.year, d.month, d.day, tzinfo=UTC) + timedelta(seconds=rng.randrange(86400))


def _iso(t: datetime) -> str:
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def _patient_row(n: int, d: date, rng: random.Random) -> dict:
    who = random.Random(f"patient-{n}")  # identity fields never change for a patient
    born = date(1940, 1, 1) + timedelta(days=who.randrange(365 * 80))
    return {"patient_id": _pid(n), "mrn": f"MRN{who.randrange(10**7):07d}", "birth_date": born.isoformat(),
            "sex": who.choice(["F", "M"]), "zip": f"{rng.randrange(20601, 21930)}", "updated_at": _iso(_ts(d, rng))}


def northside(start: date, i: int) -> list[dict]:
    d, rng = _day(start, i), random.Random(f"northside-{start}-{i}")
    if i == 0:
        return [_patient_row(n, d, rng) for n in range(1, FIRST_DAY_PATIENTS + 1)]
    new = range(patients_known(i - 1) + 1, patients_known(i) + 1)
    rows = [_patient_row(n, d, rng) for n in new]
    for n in rng.sample(range(1, patients_known(i - 1) + 1), UPDATES_PER_DAY):
        rows.append(_patient_row(n, d, rng))  # same person, new zip: they moved
    return rows


def riverlab(start: date, i: int) -> list[dict]:
    d, rng = _day(start, i), random.Random(f"riverlab-{start}-{i}")
    rows = []
    for k in range(1, LABS_PER_DAY + 1):
        code = rng.choice(sorted(LOINC))
        lo, hi = _RANGES[code]
        rows.append({"result_id": f"R{d:%Y%m%d}-{k:04d}", "patient_id": _pid(rng.randrange(1, patients_known(i) + 1)),
                     "loinc_code": code, "value": f"{rng.uniform(lo, hi):.1f}", "unit": LOINC[code][1],
                     "collected_at": _iso(_ts(d, rng))})
    return rows


def metroclinic(start: date, i: int) -> list[dict]:
    d, rng = _day(start, i), random.Random(f"metroclinic-{start}-{i}")
    rows = []
    for k in range(1, ENCOUNTERS_PER_DAY + 1):
        begin = _ts(d, rng)
        rows.append({"id": f"E{d:%Y%m%d}-{k:04d}",
                     "patient": {"reference": f"Patient/{_pid(rng.randrange(1, patients_known(i) + 1))}"},
                     "type": rng.choice(["office", "telehealth", "emergency", "inpatient"]),
                     "status": rng.choice(["finished"] * 8 + ["cancelled"]),
                     "period": {"start": _iso(begin), "end": _iso(begin + timedelta(minutes=rng.randrange(15, 240)))}})
    return rows


MAKERS = {"northside": northside, "riverlab": riverlab, "metroclinic": metroclinic}


def write_feed(paths: Paths, partner: str, day: str, rows: list[dict]) -> None:
    fmt = "jsonl" if partner == "metroclinic" else "csv"
    f = paths.file_for(partner, day, fmt)
    f.parent.mkdir(parents=True, exist_ok=True)
    if fmt == "jsonl":
        f.write_text("".join(json.dumps(r) + "\n" for r in rows))
    else:
        with f.open("w", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=list(rows[0]))
            w.writeheader()
            w.writerows(rows)


def generate(paths: Paths, start: date, days: int) -> list[str]:
    """Write `days` days of clean feeds. Returns the day strings."""
    out = []
    for i in range(days):
        day = _day(start, i).isoformat()
        for partner, make in MAKERS.items():
            write_feed(paths, partner, day, make(start, i))
        out.append(day)
    paths.landing.mkdir(parents=True, exist_ok=True)
    (paths.landing / "manifest.json").write_text(json.dumps({"start": start.isoformat(), "days": out}, indent=1))
    return out
