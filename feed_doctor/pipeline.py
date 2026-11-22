"""The daily pipeline: landing file -> bronze (raw) -> silver (typed, merged) -> gold (daily summaries).

Every step is safe to run again:
- bronze replaces the day's rows only when the file changed (checked by hash),
- silver uses MERGE on the business key, so rerunning a day does not add rows,
- gold rewrites only the day it is computing,
- a state table remembers which (partner, day) batches finished, so a crashed run picks up where it stopped.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import os
import re
from dataclasses import dataclass, field, replace
from pathlib import Path

import polars as pl
from deltalake import DeltaTable
from deltalake.exceptions import TableNotFoundError

from . import config as cfgmod
from . import dq
from .contracts import CONTRACTS, PARTNERS, Contract
from .paths import Paths
from .runlog import RunLog, now_iso, with_retries

TIME_FMT = "%Y-%m-%dT%H:%M:%SZ"


class CrashForTest(RuntimeError):
    """Raised on purpose (FEED_DOCTOR_CRASH_AFTER) to prove a run can restart."""


@dataclass
class BatchResult:
    partner: str
    day: str
    status: str  # ok, skipped, failed
    rows: int = 0
    checks: list[dict] = field(default_factory=list)
    reason: str = ""


# ---------- Delta helpers ----------

def _exists(path: str) -> bool:
    try:
        DeltaTable(path)
        return True
    except TableNotFoundError:
        return False


def _read(path: str) -> pl.DataFrame | None:
    return pl.read_delta(path) if _exists(path) else None


def _replace_day(df: pl.DataFrame, path: str, day_col: str, day: str) -> None:
    if _exists(path):
        df.write_delta(path, mode="overwrite", delta_write_options={"predicate": f"{day_col} = '{day}'"})
    else:
        df.write_delta(path, mode="append")


def _merge(df: pl.DataFrame, path: str, keys: list[str], newer_col: str | None = None,
           replace_day: str | None = None) -> None:
    """MERGE df into the table. With replace_day, target rows of that day that are not in df are deleted."""
    if not _exists(path):
        df.write_delta(path, mode="append")
        return
    on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    m = df.write_delta(path, mode="merge", delta_merge_options={"predicate": on, "source_alias": "s",
                                                               "target_alias": "t"})
    if newer_col:
        m = m.when_matched_update_all(predicate=f"s.{newer_col} >= t.{newer_col}")
    else:
        m = m.when_matched_update_all()
    m = m.when_not_matched_insert_all()
    if replace_day:
        m = m.when_not_matched_by_source_delete(predicate=f"t._day = '{replace_day}'")
    m.execute()


# ---------- reading partner files ----------

def _hash(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _flatten_encounter(rec: dict) -> dict:
    ref = (rec.get("patient") or {}).get("reference")
    period = rec.get("period") or {}
    return {"encounter_id": rec.get("id"), "patient_id": ref.split("/", 1)[1] if ref and "/" in ref else None,
            "type": rec.get("type"), "status": rec.get("status"), "start": period.get("start"),
            "end": period.get("end")}


def read_records(path: Path, fmt: str) -> tuple[list[str], list[dict], list[dict], list[str]]:
    """Return (columns, good records, bad rows, raw records for bronze). Values stay as text here.

    The raw list has one entry per record in the file, readable or not, so bronze keeps everything.
    """
    text = path.read_text()
    good, bad, raw = [], [], []
    if fmt == "csv":
        reader = csv.reader(io.StringIO(text))
        header = next(reader, [])
        for n, row in enumerate(reader, start=2):
            if not row:  # blank line, often at the end of a file
                continue
            if len(row) != len(header):
                bad.append({"line": n, "fields": len(row), "expected": len(header), "text": ",".join(row)[:120]})
                raw.append(json.dumps({"_unreadable": row}))
                continue
            rec = dict(zip(header, row))
            good.append(rec)
            raw.append(json.dumps(rec))
        return header, good, bad, raw
    for n, line in enumerate(text.splitlines(), start=1):
        if not line.strip():
            continue
        raw.append(line)  # the original JSON line, nesting and all
        try:
            good.append(_flatten_encounter(json.loads(line)))
        except (json.JSONDecodeError, AttributeError) as e:
            bad.append({"line": n, "error": str(e), "text": line[:120]})
    cols = list(good[0]) if good else []
    return cols, good, bad, raw


_DTYPES = {"String": pl.String, "Float64": pl.Float64, "Int64": pl.Int64, "Date": pl.Date}
_NUMBER = re.compile(r"^\s*(-?\d+(?:\.\d+)?)")


def effective_contract(c: Contract, opts: dict) -> Contract:
    """The contract after any type overrides in config."""
    over = opts.get("type_overrides") or {}
    if not over:
        return c
    return replace(c, columns={k: _DTYPES[over[k]] if k in over else v for k, v in c.columns.items()})


def prepare(cols: list[str], good: list[dict], opts: dict) -> tuple[list[str], list[dict], list[str]]:
    """Apply the partner's config fixes to the raw records. Returns (columns, records, notes)."""
    notes = []
    ren = opts.get("rename_columns") or {}
    if ren:
        cols = [ren.get(x, x) for x in cols]
        good = [{ren.get(k, k): v for k, v in r.items()} for r in good]
        notes.append(f"renamed columns {ren}")
    if opts.get("drop_exact_duplicates"):
        seen, kept = set(), []
        for r in good:
            sig = tuple(sorted(r.items()))
            if sig not in seen:
                seen.add(sig)
                kept.append(r)
        if len(kept) != len(good):
            notes.append(f"dropped {len(good) - len(kept)} exact duplicate rows")
        good = kept
    cmap = opts.get("code_map") or {}
    if cmap:
        n = 0
        for r in good:
            if r.get("loinc_code") in cmap:
                r["loinc_code"], n = cmap[r["loinc_code"]], n + 1
        notes.append(f"mapped {n} local codes")
    if opts.get("value_strip_units"):
        n = 0
        for r in good:
            m = _NUMBER.match(r.get("value") or "")
            if m and m.group(1) != r["value"]:
                r["value"], n = m.group(1), n + 1
        notes.append(f"took the number out of {n} values")
    return cols, good, notes


def type_frame(raw: pl.DataFrame, c: Contract, tz: str | None = None) -> pl.DataFrame:
    exprs = []
    for col, dtype in c.columns.items():
        if col not in raw.columns:
            exprs.append(pl.lit(None, dtype=dtype).alias(col))
        elif isinstance(dtype, pl.Datetime):
            t = pl.col(col).str.strptime(pl.Datetime("us"), TIME_FMT, strict=False)
            if tz:  # the partner's clock is local time in tz, even though it says Z
                t = t.dt.replace_time_zone(tz, ambiguous="earliest", non_existent="null").dt.convert_time_zone("UTC")
            else:
                t = t.dt.replace_time_zone("UTC")
            exprs.append(t.alias(col))
        elif dtype == pl.Date:
            exprs.append(pl.col(col).str.strptime(pl.Date, "%Y-%m-%d", strict=False).alias(col))
        else:
            exprs.append(pl.col(col).cast(dtype, strict=False).alias(col))
    return raw.select(exprs)


# ---------- the pipeline ----------

class Pipeline:
    def __init__(self, paths: Paths, log: RunLog, force: bool = False):
        self.p, self.log, self.force = paths, log, force
        self.state_path = paths.table("state", "batches")
        self.cfg = cfgmod.load(paths.home)
        self.th = self.cfg["thresholds"]

    # state

    def state(self) -> pl.DataFrame:
        df = _read(self.state_path)
        return df if df is not None else pl.DataFrame(schema={
            "partner": pl.String, "day": pl.String, "file_hash": pl.String, "status": pl.String,
            "rows": pl.Int64, "run_id": pl.String, "updated_at": pl.String})

    def _set_state(self, partner: str, day: str, file_hash: str, status: str, rows: int) -> None:
        df = pl.DataFrame([{"partner": partner, "day": day, "file_hash": file_hash, "status": status,
                            "rows": rows, "run_id": self.log.run_id, "updated_at": now_iso()}],
                          schema=self.state().schema)
        _merge(df, self.state_path, ["partner", "day"])

    def _history(self, partner: str, day: str) -> list[int]:
        """Row counts of the last 7 good days. The partner's first day is a full initial load, not a
        normal daily file, so it is left out of the baseline."""
        s = self.state().filter((pl.col("partner") == partner) & (pl.col("status") == "ok") & (pl.col("day") < day))
        return s.sort("day").slice(1).tail(7)["rows"].to_list()

    # steps

    def run_day(self, day: str, partners: tuple[str, ...] = PARTNERS) -> list[BatchResult]:
        self.log.event("day.start", day=day, partners=list(partners))
        # patients first, so the other feeds can check patient references
        results = [self.run_batch(CONTRACTS[p], day) for p in sorted(partners, key=lambda x: x != "northside")]
        if any(r.status == "ok" for r in results):
            self.build_gold(day)
        self.log.event("day.end", day=day, results={r.partner: r.status for r in results})
        return results

    def run_batch(self, c: Contract, day: str) -> BatchResult:
        log = self.log
        opts = self.cfg["partners"].get(c.partner, {})
        c = effective_contract(c, opts)
        tz = opts.get("source_timezone")
        f = self.p.file_for(c.partner, day, c.fmt)
        log.event("batch.start", partner=c.partner, day=day, file=str(f))
        if not f.exists():
            chk = dq.Check("file.present", "fail", 0, 1, f"expected {f.name} in landing/{c.partner}/{day}/")
            log.event("dq", level="error", partner=c.partner, day=day, **chk.as_dict())
            self._set_state(c.partner, day, "", "failed", 0)
            log.event("batch.end", level="error", partner=c.partner, day=day, status="failed", reason="file.present")
            return BatchResult(c.partner, day, "failed", checks=[chk.as_dict()], reason="file.present")

        file_hash = with_retries(lambda: _hash(f), log, f"hash {f.name}")
        done = self.state().filter((pl.col("partner") == c.partner) & (pl.col("day") == day))
        if not self.force and done.height and done["status"][0] == "ok" and done["file_hash"][0] == file_hash:
            log.event("batch.skip", partner=c.partner, day=day, reason="already loaded, file unchanged")
            return BatchResult(c.partner, day, "skipped", int(done["rows"][0]), reason="already loaded")

        cols, good, bad, raw_records = with_retries(lambda: read_records(f, c.fmt), log, f"read {f.name}")
        self.write_bronze(c, day, f, file_hash, raw_records)  # every record as it came, readable or not
        cols, good, notes = prepare(cols, good, opts)
        for n in notes:
            log.event("config.applied", partner=c.partner, day=day, detail=n)
        if os.environ.get("FEED_DOCTOR_CRASH_AFTER") == "bronze":
            raise CrashForTest(f"crash after bronze for {c.partner} {day}")

        raw = pl.DataFrame(good, schema={k: pl.String for k in cols}) if good else pl.DataFrame(
            schema={k: pl.String for k in c.columns})
        if opts.get("quarantine_null_patient") and "patient_id" in raw.columns:
            raw = self.quarantine(c, day, raw)
        checks = self.validate(c, day, cols, raw, bad, tz)
        for chk in checks:
            if chk.status != "pass":
                log.event("dq", level="error" if chk.status == "fail" else "warn", partner=c.partner, day=day,
                          **chk.as_dict())
        failed = [x.check for x in checks if x.status == "fail"]
        if failed:
            self._set_state(c.partner, day, file_hash, "failed", raw.height)
            log.event("batch.end", level="error", partner=c.partner, day=day, status="failed", reason=failed)
            return BatchResult(c.partner, day, "failed", raw.height, [x.as_dict() for x in checks], ", ".join(failed))

        rows = self.write_silver(c, day, file_hash, type_frame(raw, c, tz))
        self._set_state(c.partner, day, file_hash, "ok", raw.height)
        log.event("batch.end", partner=c.partner, day=day, status="ok", rows=raw.height, merged=rows)
        return BatchResult(c.partner, day, "ok", raw.height, [x.as_dict() for x in checks])

    def write_bronze(self, c: Contract, day: str, f: Path, file_hash: str, records: list[str]) -> None:
        n = len(records)
        df = pl.DataFrame({"_day": [day] * n, "_file": [f.name] * n, "_file_hash": [file_hash] * n,
                           "_row": list(range(1, n + 1)), "_ingested_at": [now_iso()] * n, "raw": records},
                          schema={"_day": pl.String, "_file": pl.String, "_file_hash": pl.String,
                                  "_row": pl.Int64, "_ingested_at": pl.String, "raw": pl.String})
        _replace_day(df, self.p.table("bronze", c.partner), "_day", day)
        self.log.event("bronze.written", partner=c.partner, day=day, rows=n)

    def quarantine(self, c: Contract, day: str, raw: pl.DataFrame) -> pl.DataFrame:
        empty = pl.col("patient_id").is_null() | (pl.col("patient_id") == "")
        q = raw.filter(empty)
        qpath = self.p.table("quarantine", c.partner)
        if not q.height and _exists(qpath):  # a clean resend: clear the day's old quarantine rows
            DeltaTable(qpath).delete(f"_day = '{day}'")
        if q.height:
            out = q.with_columns(pl.lit(day).alias("_day"), pl.lit("no patient_id").alias("_reason"),
                                 pl.lit(now_iso()).alias("_at")).select(
                pl.lit(c.partner).alias("_partner"), "_day", "_reason", "_at",
                pl.struct(pl.all().exclude("_day", "_reason", "_at")).struct.json_encode().alias("raw"))
            _replace_day(out, self.p.table("quarantine", c.partner), "_day", day)
            self.log.event("dq", level="warn", partner=c.partner, day=day, check="quarantine.patient_id",
                           status="warn", metric=q.height, threshold=0, sample=[],
                           detail=f"moved {q.height} rows with no patient_id to quarantine/{c.partner}")
        return raw.filter(~empty)

    def validate(self, c: Contract, day: str, cols: list[str], raw: pl.DataFrame, bad: list,
                 tz: str | None = None) -> list[dq.Check]:
        checks = [dq.check_parse(bad, raw.height + len(bad)), *dq.check_columns(c, cols)]
        if any(x.check == "contract.columns" and x.status == "fail" for x in checks):
            return checks  # nothing below means anything without the right columns
        typed = type_frame(raw, c, tz)
        checks += dq.check_casts(raw, typed, c)
        required = [c.key] + (["patient_id"] if "patient_id" in c.columns and c.key != "patient_id" else [])
        checks += dq.check_not_null(typed, required)
        checks.append(dq.check_unique(typed, c.key, self.th["dup_key_max"]))
        if c.partner == "riverlab":
            checks.append(dq.check_loinc(typed, self.th["bad_code_max"]))
        checks.append(dq.check_time_window(typed, c.time_cols[0], day, self.th["outside_day_max"]))
        checks.append(dq.check_volume(raw.height + len(bad), self._history(c.partner, day), self.th["volume_min_ratio"]))
        if "patient_id" in c.columns and c.key != "patient_id":
            pats = _read(self.p.table("silver", "patients"))
            known = set(pats["patient_id"].to_list()) if pats is not None else set()
            checks.append(dq.check_orphans(typed, known, self.th["orphan_warn"]))
        return checks

    def write_silver(self, c: Contract, day: str, file_hash: str, typed: pl.DataFrame) -> int:
        latest = (typed.sort(c.updated_col).unique(subset=[c.key], keep="last", maintain_order=True)
                  .with_columns(pl.lit(day).alias("_day"), pl.lit(file_hash).alias("_file_hash")))
        with_retries(lambda: _merge(latest, self.p.table("silver", c.dataset), [c.key], c.updated_col,
                                    replace_day=day if c.day_scoped else None),
                     self.log, f"merge silver.{c.dataset}")
        self.log.event("silver.merged", partner=c.partner, day=day, dataset=c.dataset, rows=latest.height)
        return latest.height

    def build_gold(self, day: str) -> None:
        labs = _read(self.p.table("silver", "labs"))
        if labs is not None:
            g = (labs.filter(pl.col("_day") == day).group_by("loinc_code")
                 .agg(pl.len().alias("results"), pl.col("value").mean().round(2).alias("mean_value"))
                 .with_columns(pl.lit(day).alias("day")).select("day", "loinc_code", "results", "mean_value")
                 .sort("loinc_code"))
            if g.height:
                _replace_day(g, self.p.table("gold", "lab_daily"), "day", day)
        enc = _read(self.p.table("silver", "encounters"))
        if enc is not None:
            g = (enc.filter(pl.col("_day") == day).group_by("type", "status").agg(pl.len().alias("encounters"))
                 .with_columns(pl.lit(day).alias("day")).select("day", "type", "status", "encounters")
                 .sort("type", "status"))
            if g.height:
                _replace_day(g, self.p.table("gold", "encounter_daily"), "day", day)
        self.log.event("gold.built", day=day)
