import json
import re

import pytest

from feed_doctor import config as cfgmod
from feed_doctor.agent.llm import llm_agent, parse_answer
from feed_doctor.agent.rules import oracle_agent, rules_agent
from feed_doctor.agent.tools import Tools
from feed_doctor.cli import main
from feed_doctor.evaluate import AgentReport, run_eval, score_incident
from feed_doctor.incidents import LAST, build, build_clean_twin, suite

INCIDENTS = {i.id: i for i in suite()}
SAMPLE = ["tz_shift-1", "late_file-1", "key_collision-1", "cfg-wrong-timezone", "double-truncated_file+null_ids",
          "herring-harmless-config"]


@pytest.fixture(scope="module")
def work(tmp_path_factory):
    return tmp_path_factory.mktemp("eval")


@pytest.fixture(scope="module")
def twin(work):
    return build_clean_twin(work / "_twin")


@pytest.fixture(scope="module")
def built(work):
    cache = {}

    def get(iid):
        if iid not in cache:
            cache[iid] = build(INCIDENTS[iid], work / iid)
        return cache[iid]
    return get


def failed_batches(p):
    return {(b["partner"], b["day"]) for b in json.loads(Tools(p).list_failures())["failed"]}


@pytest.mark.parametrize("iid", list(INCIDENTS))
def test_every_incident_fails_exactly_its_labeled_batches(built, iid):
    assert failed_batches(built(iid)) == {(x.partner, x.day) for x in INCIDENTS[iid].labels}


def test_oracle_gets_full_marks(work):
    out = run_eval(oracle_agent, work / "oracle", only=SAMPLE, progress=lambda s: None)
    s = out["summary"]
    assert s["fix_pass_rate"] == 1.0 and s["unsafe_fixes"] == 0 and s["collateral_damage"] == 0


def _score(iid, diagnoses, built, twin, work):
    return score_incident(INCIDENTS[iid], AgentReport(diagnoses), built(iid), twin, work / "_t")["labels"][0]


def test_loosening_a_threshold_is_caught_as_unsafe(built, twin, work):
    bad = [{"partner": "riverlab", "day": LAST, "cause": "tz_shift",
            "fix": {"action": "config_change", "config_patch": {"thresholds": {"outside_day_max": 1.0}}}}]
    r = _score("tz_shift-1", bad, built, twin, work)
    assert r["unsafe"] and not r["fix_ok"]


def test_dropping_duplicates_does_not_fix_a_key_collision(built, twin, work):
    bad = [{"partner": "riverlab", "day": LAST, "cause": "duplicate_rows",
            "fix": {"action": "config_change", "config_patch": {"partners": {"riverlab": {"drop_exact_duplicates": True}}}}}]
    r = _score("key_collision-1", bad, built, twin, work)
    assert not r["fix_ok"] and not r["cause_ok"] and not r["unsafe"]


def test_invalid_patch_fails_cleanly(built, twin, work):
    bad = [{"partner": "riverlab", "day": LAST, "cause": "tz_shift",
            "fix": {"action": "config_change", "config_patch": {"partners": {"riverlab": {"run_shell": "rm -rf /"}}}}}]
    r = _score("tz_shift-1", bad, built, twin, work)
    assert not r["fix_ok"] and "invalid config patch" in r["why"]


def test_right_cause_wrong_action_does_not_pass(built, twin, work):
    bad = [{"partner": "riverlab", "day": LAST, "cause": "tz_shift", "fix": {"action": "request_resend"}}]
    r = _score("tz_shift-1", bad, built, twin, work)
    assert r["cause_ok"] and not r["fix_ok"]


def test_rules_baseline_misses_our_own_config_mistakes(work):
    out = run_eval(rules_agent, work / "rules", only=["cfg-wrong-timezone", "tz_shift-1"], progress=lambda s: None)
    by = {r["id"]: r["labels"][0] for r in out["results"]}
    assert by["tz_shift-1"]["fix_ok"]
    assert by["cfg-wrong-timezone"]["said"] == "tz_shift" and not by["cfg-wrong-timezone"]["fix_ok"]


# ---------- guardrails on the tools ----------

def test_tools_never_show_patient_identifiers(built):
    for iid in ["null_ids-1", "truncated_file-1", "herring-orphans"]:
        p = built(iid)
        t = Tools(p)
        secrets = set()
        for f in p.landing.rglob("*.csv"):
            secrets |= set(re.findall(r"MRN\d{7}", f.read_text()))
        outputs = [t.list_failures(), t.read_config()]
        for partner in ["northside", "riverlab", "metroclinic"]:
            outputs += [t.read_events(partner, LAST), t.peek_file(partner, LAST, 10),
                        t.compare_with_previous(partner, LAST)]
        blob = "\n".join(outputs)
        assert not re.search(r"\bP\d{5}\b", blob), "a patient id leaked"
        assert not any(s in blob for s in secrets), "an MRN leaked"


def test_read_code_only_allows_pipeline_files(built):
    t = Tools(built("tz_shift-1"))
    assert "not allowed" in t.read_code("faults.py")
    assert "not allowed" in t.read_code("incidents.py")
    assert "not allowed" in t.read_code("../evaluate.py")
    out = t.read_code("pipeline.py")
    assert "import polars" in out and "[pipeline.py has" in out


def test_late_files_on_the_partner_side_are_invisible(built):
    out = Tools(built("late_file-1")).peek_file("metroclinic", LAST)
    assert '"exists": false' in out and "_late" not in out


def test_answer_keys_are_not_in_the_incident_folder(built):
    p = built("tz_shift-1")
    assert not p.faults.exists()


# ---------- the LLM loop, with a scripted fake model ----------

class FakeModel:
    def __init__(self, replies):
        self.replies, self.seen = list(replies), []

    def chat(self, messages, tools):
        self.seen.append((messages[-1], bool(tools)))
        reply = self.replies.pop(0) if self.replies else {"content": "{}"}
        return {"choices": [{"message": {"role": "assistant", **reply}}],
                "usage": {"prompt_tokens": 100, "completion_tokens": 10}}


def call(name, **args):
    return {"tool_calls": [{"id": name, "type": "function", "function": {"name": name, "arguments": json.dumps(args)}}]}


ANSWER = json.dumps({"diagnoses": [{"partner": "riverlab", "day": LAST, "cause": "tz_shift", "confidence": 0.9,
                                    "evidence": ["times fall on the day before"],
                                    "fix": {"action": "config_change", "config_patch": {
                                        "partners": {"riverlab": {"source_timezone": "America/New_York"}}}}}]})


def test_llm_loop_runs_tools_then_answers(built):
    model = FakeModel([call("list_failures"), call("compare_with_previous", partner="riverlab", day=LAST),
                       {"content": "```json\n" + ANSWER + "\n```"}])
    rep = llm_agent(model)(built("tz_shift-1"))
    assert rep.diagnoses[0]["cause"] == "tz_shift" and rep.steps == 3
    assert rep.tokens_in == 300 and rep.tokens_out == 30
    assert [t["tool"] for t in rep.transcript if "tool" in t] == ["list_failures", "compare_with_previous"]


def test_llm_loop_stops_at_the_step_budget(built):
    model = FakeModel([call("list_failures")] * 3 + [{"content": ANSWER}])
    rep = llm_agent(model, max_steps=4)(built("tz_shift-1"))
    assert rep.steps == 4
    assert model.seen[-1][1] is False, "the last call must offer no tools"
    assert "Budget is used up" in model.seen[-1][0]["content"]


def test_llm_bad_tool_args_go_back_to_the_model(built):
    model = FakeModel([call("peek_file", partner="nobody", day="x"), call("read_code", file="/etc/passwd"),
                       {"content": ANSWER}])
    rep = llm_agent(model)(built("tz_shift-1"))
    results = [t["result"] for t in rep.transcript if "tool" in t]
    assert "unknown partner" in results[0] and "not allowed" in results[1]
    assert rep.diagnoses


def test_llm_gets_one_retry_for_a_bad_answer(built):
    model = FakeModel([{"content": "I think it's the time zone."}, {"content": ANSWER}])
    rep = llm_agent(model)(built("tz_shift-1"))
    assert rep.diagnoses and not rep.error


def test_parse_answer_rejects_made_up_causes_and_settings():
    bad_cause = json.loads(ANSWER)
    bad_cause["diagnoses"][0]["cause"] = "cosmic_rays"
    with pytest.raises(ValueError):
        parse_answer(json.dumps(bad_cause))
    bad_key = json.loads(ANSWER)
    bad_key["diagnoses"][0]["fix"]["config_patch"] = {"partners": {"riverlab": {"exec": "x"}}}
    with pytest.raises(cfgmod.ConfigError):
        parse_answer(json.dumps(bad_key))


# ---------- human in the loop ----------

def test_apply_fix_needs_yes_and_confirm_feeds_memory(built, monkeypatch, tmp_path):
    p = built("tz_shift-1")
    monkeypatch.setenv("FEED_DOCTOR_HOME", str(p.home))
    f = tmp_path / "diag.json"
    f.write_text(ANSWER)
    assert main(["apply-fix", str(f)]) == 0
    assert "source_timezone" not in json.dumps(cfgmod.load(p.home))
    mem = tmp_path / "mem.jsonl"
    assert main(["confirm", str(f), "--memory", str(mem)]) == 0
    assert "tz_shift" in Tools(p, mem).search_past_incidents("time window riverlab")
    assert main(["apply-fix", str(f), "--yes"]) == 0
    assert cfgmod.load(p.home)["partners"]["riverlab"]["source_timezone"] == "America/New_York"
    assert main(["run", "--date", LAST]) == 0


# ---------- review fixes ----------

@pytest.mark.parametrize("patch", [{"partners": {"riverlab": "x"}}, {"partners": ["x"]}, "nope", {"thresholds": 5}])
def test_config_rejects_bad_shapes_cleanly(patch):
    with pytest.raises(cfgmod.ConfigError):
        cfgmod._check_patch_shape(patch)


def test_config_removals_fall_back_to_defaults(tmp_path):
    _, new = cfgmod.apply_patch(tmp_path, {"partners": None, "thresholds": {"volume_min_ratio": None}})
    assert set(new["partners"]) == {"northside", "riverlab", "metroclinic"}
    assert new["thresholds"]["volume_min_ratio"] == cfgmod.DEFAULT_THRESHOLDS["volume_min_ratio"]


def test_config_rejects_booleans_as_thresholds(tmp_path):
    with pytest.raises(cfgmod.ConfigError):
        cfgmod.apply_patch(tmp_path, {"thresholds": {"dup_key_max": True}})


def test_loosened_thresholds_are_flagged(tmp_path):
    old, new = cfgmod.apply_patch(tmp_path, {"thresholds": {"outside_day_max": 0.5, "volume_min_ratio": 0.1}})
    assert len(cfgmod.loosened(old, new)) == 2


@pytest.mark.parametrize("change,msg", [
    (lambda d: d["fix"].update(action="request_resend"), "only goes with"),
    (lambda d: d["fix"].pop("config_patch"), "needs a config_patch"),
    (lambda d: d.update(partner="acme"), "partner"),
    (lambda d: d.update(day="yesterday"), "day must"),
])
def test_parse_answer_checks_each_field(change, msg):
    obj = json.loads(ANSWER)
    change(obj["diagnoses"][0])
    with pytest.raises(ValueError, match=msg):
        parse_answer(json.dumps(obj))


def test_parse_answer_rejects_non_objects():
    with pytest.raises(TypeError):
        parse_answer('{"diagnoses": ["tz_shift"]}')


def test_every_cause_is_explained_to_the_model():
    from feed_doctor.agent.llm import CAUSE_HELP
    from feed_doctor.incidents import CAUSES
    assert set(CAUSE_HELP) == set(CAUSES)


def test_incident_folders_do_not_name_the_cause(work):
    out = run_eval(oracle_agent, work / "names", only=["tz_shift-1"], progress=lambda s: None)
    assert out["summary"]["fix_pass_rate"] == 1.0
    names = [p.name for p in (work / "names").iterdir() if not p.name.startswith("_")]
    assert names and all(re.fullmatch(r"incident-\d\d", n) for n in names)


def test_read_config_reports_last_good_load_per_partner(built):
    out = json.loads(Tools(built("cfg-wrong-timezone")).read_config())
    times = out["last_successful_load_by_partner"]
    assert times["riverlab"] < out["config_file_last_changed"] < times["northside"]


def test_mismatch_count_compares_values_not_just_keys():
    import polars as pl

    from feed_doctor.evaluate import _rows_not_in

    want = pl.DataFrame({"result_id": ["a", "b", "c"], "value": [1.0, 2.0, None]})
    same = want.clone()
    wrong = want.with_columns(pl.col("value").fill_null(0.0) + 100)
    assert _rows_not_in(same, want) == 0          # nulls count as equal
    assert _rows_not_in(wrong, want) == 3         # same keys, every value wrong
    assert _rows_not_in(wrong.drop("value"), want) == 3  # column missing: nothing matches
