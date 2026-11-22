"""Data-quality checks. A failed check stops the batch before it reaches silver."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import date
from statistics import median

import polars as pl

from .contracts import LOINC, Contract

# Thresholds. Each one is a rate (0 to 1) unless the name says otherwise.
DUP_KEY_MAX = 0.01
BAD_CODE_MAX = 0.01
OUTSIDE_DAY_MAX = 0.02
ORPHAN_WARN = 0.02
VOLUME_MIN_RATIO = 0.5


@dataclass
class Check:
    check: str
    status: str  # pass, warn, fail
    metric: float | int | None = None
    threshold: float | int | None = None
    detail: str = ""
    sample: list = field(default_factory=list)

    def as_dict(self) -> dict:
        return asdict(self)


def _rate(n: int, total: int) -> float:
    return round(n / total, 4) if total else 0.0


def check_parse(bad_rows: list, total: int) -> Check:
    if bad_rows:
        return Check("file.parse", "fail", len(bad_rows), 0, f"{len(bad_rows)} of {total} rows could not be read",
                     bad_rows[:3])
    return Check("file.parse", "pass", 0, 0)


def check_columns(c: Contract, got: list[str]) -> list[Check]:
    missing = [x for x in c.columns if x not in got]
    extra = [x for x in got if x not in c.columns]
    out = [Check("contract.columns", "fail" if missing else "pass", len(missing), 0,
                 f"missing {missing}; file has {got}" if missing else "")]
    if extra:
        out.append(Check("contract.extra_columns", "warn", len(extra), 0, f"columns not in the contract: {extra}"))
    return out


def check_casts(raw: pl.DataFrame, typed: pl.DataFrame, c: Contract) -> list[Check]:
    out = []
    for col in c.columns:
        if col not in raw.columns:
            continue
        lost = raw.with_row_index("i").filter(pl.col(col).is_not_null() & (pl.col(col) != "")).select("i", col)
        bad_idx = typed.with_row_index("i").filter(pl.col(col).is_null()).select("i")
        bad = lost.join(bad_idx, on="i")
        if bad.height:
            out.append(Check(f"cast.{col}", "fail", _rate(bad.height, raw.height), 0,
                             f"{bad.height} values in {col} are not {c.columns[col]}", bad[col].head(3).to_list()))
    return out


def check_not_null(typed: pl.DataFrame, cols: list[str]) -> list[Check]:
    out = []
    for col in cols:
        n = typed[col].null_count() if col in typed.columns else 0
        out.append(Check(f"not_null.{col}", "fail" if n else "pass", _rate(n, typed.height), 0,
                         f"{n} rows have no {col}" if n else ""))
    return out


def check_unique(typed: pl.DataFrame, key: str, mx: float = DUP_KEY_MAX) -> Check:
    dups = typed.height - typed[key].n_unique()
    rate = _rate(dups, typed.height)
    sample = typed.filter(pl.col(key).is_duplicated())[key].unique().head(3).to_list() if dups else []
    return Check(f"unique.{key}", "fail" if rate > mx else "pass", rate, mx,
                 f"{dups} repeated {key} values" if dups else "", sample)


def check_loinc(typed: pl.DataFrame, mx: float = BAD_CODE_MAX) -> Check:
    bad = typed.filter(~pl.col("loinc_code").is_in(list(LOINC)) & pl.col("loinc_code").is_not_null())
    rate = _rate(bad.height, typed.height)
    return Check("reference.loinc", "fail" if rate > mx else "pass", rate, mx,
                 f"{bad.height} codes are not in the LOINC list" if bad.height else "",
                 bad["loinc_code"].unique().head(5).to_list())


def check_time_window(typed: pl.DataFrame, col: str, day: str, mx: float = OUTSIDE_DAY_MAX) -> Check:
    d = date.fromisoformat(day)
    have = typed.filter(pl.col(col).is_not_null())
    out = have.filter(pl.col(col).dt.date() != d)
    rate = _rate(out.height, have.height)
    return Check(f"time.window.{col}", "fail" if rate > mx else "pass", rate, mx,
                 f"{out.height} rows have {col} outside {day} (UTC)" if out.height else "",
                 [str(x) for x in out[col].head(3).to_list()])


def check_volume(rows: int, history: list[int], mn: float = VOLUME_MIN_RATIO) -> Check:
    if len(history) < 2:
        return Check("volume", "pass", rows, None, "not enough history to compare")
    typical = median(history)
    ratio = round(rows / typical, 3) if typical else 1.0
    return Check("volume", "fail" if ratio < mn else "pass", ratio, mn,
                 f"{rows} rows vs a typical {typical:g}" if ratio < mn else "")


def check_orphans(typed: pl.DataFrame, known_patients: set[str], mx: float = ORPHAN_WARN) -> Check:
    if not known_patients:
        return Check("reference.patient", "pass", 0, mx, "no patients loaded yet")
    have = typed.filter(pl.col("patient_id").is_not_null())
    orphans = have.filter(~pl.col("patient_id").is_in(list(known_patients)))
    rate = _rate(orphans.height, have.height)
    return Check("reference.patient", "warn" if rate > mx else "pass", rate, mx,
                 f"{orphans.height} rows point to unknown patients" if orphans.height else "",
                 orphans["patient_id"].unique().head(3).to_list())
