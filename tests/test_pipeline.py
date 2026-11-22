import json

import polars as pl
import pytest

from feed_doctor.cli import main
from feed_doctor.faults import FAULTS
from feed_doctor.generate import LABS_PER_DAY, generate
from feed_doctor.paths import Paths
from feed_doctor.pipeline import CrashForTest
from feed_doctor.runlog import RunLog, with_retries

START = "2026-11-02"
DAYS = 4
LAST = "2026-11-05"
EXPECTED_CHECK = {
    "schema_drift": "contract.columns", "duplicate_rows": "unique.result_id", "late_file": "file.present",
    "bad_codes": "reference.loinc", "tz_shift": "time.window.collected_at", "null_ids": "not_null.patient_id",
    "type_change": "cast.value", "truncated_file": "file.parse", "key_collision": "unique.result_id",
}


@pytest.fixture
def home(tmp_path, monkeypatch):
    monkeypatch.setenv("FEED_DOCTOR_HOME", str(tmp_path))
    monkeypatch.delenv("FEED_DOCTOR_CRASH_AFTER", raising=False)
    assert main(["generate", "--start", START, "--days", str(DAYS)]) == 0
    return Paths(tmp_path)


def table(home, name):
    return pl.read_delta(home.table(*name.split("/")))


def state(home):
    return {(r["partner"], r["day"]): r["status"] for r in table(home, "state/batches").to_dicts()}


def last_run_events(home):
    run = max((p for p in home.runs.iterdir() if p.name != "status"), key=lambda p: (p / "events.jsonl").stat().st_mtime_ns)
    return [json.loads(x) for x in (run / "events.jsonl").read_text().splitlines()]


def test_clean_week_loads_and_rerun_changes_nothing(home):
    assert main(["run"]) == 0
    counts = {t: table(home, t).height for t in ["silver/patients", "silver/labs", "silver/encounters"]}
    assert counts["silver/labs"] == DAYS * LABS_PER_DAY
    assert main(["run"]) == 0
    assert {t: table(home, t).height for t in counts} == counts
    assert all(e["event"] != "silver.merged" for e in last_run_events(home)), "second run should skip every batch"


@pytest.mark.parametrize("fault", list(FAULTS))
def test_each_fault_is_caught_and_stays_in_its_batch(home, fault):
    partner = FAULTS[fault][0]
    for d in ["2026-11-02", "2026-11-03", "2026-11-04"]:
        assert main(["run", "--date", d]) == 0
    before = table(home, "silver/labs").height
    assert main(["inject", fault, "--date", LAST]) == 0
    assert main(["run", "--date", LAST]) == 1
    s = state(home)
    assert s[(partner, LAST)] == "failed"
    assert [k for k, v in s.items() if v == "failed"] == [(partner, LAST)], "only the broken batch may fail"
    failed_checks = {e["check"] for e in last_run_events(home) if e["event"] == "dq" and e["status"] == "fail"}
    assert EXPECTED_CHECK[fault] in failed_checks
    if partner == "riverlab":
        assert table(home, "silver/labs").height == before, "a failed batch must not reach silver"
    key = json.loads((home.faults / f"{LAST}-{partner}-{fault}.json").read_text())
    assert key["fault"] == fault and key["fix"]


def test_late_file_loads_once_it_arrives(home):
    main(["inject", "late_file", "--date", LAST])
    assert main(["run"]) == 1
    assert main(["deliver", "metroclinic", "--date", LAST]) == 0
    assert main(["run"]) == 0
    assert state(home)[("metroclinic", LAST)] == "ok"
    assert table(home, "silver/encounters")["_day"].n_unique() == DAYS


def test_crash_after_bronze_restarts_without_duplicates(home, monkeypatch):
    monkeypatch.setenv("FEED_DOCTOR_CRASH_AFTER", "bronze")
    with pytest.raises(CrashForTest):
        main(["run"])
    monkeypatch.delenv("FEED_DOCTOR_CRASH_AFTER")
    assert main(["run"]) == 0
    assert table(home, "silver/labs").height == DAYS * LABS_PER_DAY
    assert table(home, "bronze/riverlab").height == DAYS * LABS_PER_DAY


def test_fixed_file_resent_replaces_the_day(home):
    main(["inject", "type_change", "--date", LAST])
    assert main(["run"]) == 1
    generate(home, __import__("datetime").date.fromisoformat(START), DAYS)  # partner resends clean files
    assert main(["run"]) == 0
    assert table(home, "bronze/riverlab").filter(pl.col("_day") == LAST).height == LABS_PER_DAY
    assert table(home, "silver/labs").height == DAYS * LABS_PER_DAY


def test_newer_patient_update_wins_older_does_not(home):
    assert main(["run"]) == 0
    pats = table(home, "silver/patients")
    updated = pats.filter(pl.col("_day") == LAST).filter(pl.col("patient_id") <= "P00200")
    assert updated.height > 0, "day 4 should update some first-day patients"
    # replay day 1 (older data) and check it does not overwrite the newer rows
    assert main(["run", "--date", START, "--partner", "northside", "--force"]) == 0
    after = table(home, "silver/patients").join(updated.select("patient_id", "zip"), on="patient_id")
    assert (after["zip"] == after["zip_right"]).all()


def test_retries_only_transient_errors(tmp_path):
    log = RunLog(tmp_path)
    calls = []

    def flaky():
        calls.append(1)
        if len(calls) < 3:
            raise OSError("disk busy")
        return "ok"

    assert with_retries(flaky, log, "flaky", base_delay=0) == "ok" and len(calls) == 3
    with pytest.raises(ValueError):
        with_retries(lambda: (_ for _ in ()).throw(ValueError("bad")), log, "bad", base_delay=0)


def test_generate_is_deterministic(tmp_path):
    from datetime import date
    a, b = Paths(tmp_path / "a"), Paths(tmp_path / "b")
    generate(a, date(2026, 11, 2), 2)
    generate(b, date(2026, 11, 2), 2)
    for f in a.landing.rglob("*.*"):
        assert f.read_bytes() == (b.landing / f.relative_to(a.landing)).read_bytes()


def test_blank_lines_are_ignored(home):
    f = home.file_for("riverlab", START, "csv")
    f.write_text(f.read_text() + "\n\n")
    assert main(["run", "--date", START]) == 0


def test_resend_with_fewer_rows_removes_the_dropped_rows(home):
    assert main(["run"]) == 0
    f = home.file_for("riverlab", LAST, "csv")
    lines = f.read_text().splitlines()
    f.write_text("\n".join(lines[:-10]) + "\n")  # the partner withdraws 10 results
    assert main(["run"]) == 0
    assert table(home, "silver/labs").filter(pl.col("_day") == LAST).height == LABS_PER_DAY - 10
    assert table(home, "silver/labs").height == DAYS * LABS_PER_DAY - 10, "other days must not change"


def test_patients_are_never_removed_by_a_smaller_file(home):
    assert main(["run"]) == 0
    before = table(home, "silver/patients").height
    f = home.file_for("northside", LAST, "csv")
    lines = f.read_text().splitlines()
    f.write_text("\n".join(lines[:-5]) + "\n")
    assert main(["run"]) == 0
    assert table(home, "silver/patients").height == before


def test_bronze_keeps_unreadable_rows(home):
    f = home.file_for("northside", START, "csv")
    f.write_text(f.read_text() + "BROKEN,ROW\n")
    assert main(["run", "--date", START]) == 1
    bronze = table(home, "bronze/northside").filter(pl.col("_day") == START)
    assert bronze.height == 201 and bronze["raw"].str.contains("_unreadable").sum() == 1


def test_quarantine_is_cleared_when_a_clean_file_arrives(home):
    from feed_doctor import config as cfgmod
    cfgmod.save(home.home, cfgmod.merge(cfgmod.load(home.home),
                                        {"partners": {"metroclinic": {"quarantine_null_patient": True}}}))
    main(["inject", "null_ids", "--date", LAST])
    assert main(["run"]) == 0
    q = table(home, "quarantine/metroclinic")
    assert q.filter(pl.col("_day") == LAST).height > 0
    generate(home, __import__("datetime").date.fromisoformat(START), DAYS)  # clean resend
    assert main(["run"]) == 0
    assert table(home, "quarantine/metroclinic").filter(pl.col("_day") == LAST).height == 0


def test_bad_dates_are_rejected(home):
    with pytest.raises(SystemExit):
        main(["run", "--date", "2026-11-04' OR '1'='1"])
