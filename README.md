# feed-doctor

A small healthcare data lakehouse that breaks on purpose, and an AI agent that finds out why.

Three fake partners send daily EMR files. A pipeline loads them through bronze, silver and gold
Delta tables. You can break any partner file in 9 realistic ways, and the pipeline has to catch it
before bad data reaches the tables people use.

All data is synthetic. No real patient data is used anywhere.

## Status

| Step | What | State |
|---|---|---|
| 1 | Pipeline, data-quality checks, fault injector | **done** |
| 2 | Triage agent + eval on labeled incidents | **done** |
| 3 | Run the LLM agent on all 28 incidents and publish the report | next |
| 4 | Run the agent eval in CI on every change | planned |

## Quick start

```bash
pip install -e ".[dev]"

python -m feed_doctor generate                       # 7 days of clean feeds
python -m feed_doctor run                            # load everything
python -m feed_doctor inject tz_shift --date 2026-11-08
python -m feed_doctor run                            # the broken batch fails, the rest are skipped
python -m feed_doctor status
```

```
skip 2026-11-08 northside      25 rows
FAIL 2026-11-08 riverlab      150 rows  time.window.collected_at
skip 2026-11-08 metroclinic    60 rows
```

Data goes to `./data` by default. Set `FEED_DOCTOR_HOME` to use another folder.

## The partners

| Partner | Sends | Format | Key |
|---|---|---|---|
| northside | patients | CSV | `patient_id` |
| riverlab | lab results (LOINC codes) | CSV | `result_id` |
| metroclinic | encounters | JSON lines, FHIR-like nesting | `encounter_id` |

Each partner has a contract in `feed_doctor/contracts.py`: the columns, their types, the key and
the time column.

## How the pipeline works

```
landing/<partner>/<day>/file
   -> bronze/<partner>   every record as it came (unreadable rows too), plus file name, hash and row number
   -> config fixes       per-partner settings from config.json (renames, code maps, time zone, ...)
   -> checks             if any check fails, the batch stops here
   -> silver/<dataset>   typed rows, MERGE on the key (a newer update wins, an older one doesn't)
   -> gold/              lab_daily and encounter_daily summaries
```

It is built to be run again without harm:

- **Skip if done.** A state table remembers each (partner, day). If the file hash didn't change,
  the batch is skipped.
- **Replace, don't append.** Bronze and gold rewrite only the day they load. Silver uses MERGE.
- **A resend is the new truth for its day.** For labs and encounters, rows a partner leaves out of a
  resent file are removed from silver. Patients are a running list, so they are never removed.
- **Restart after a crash.** Set `FEED_DOCTOR_CRASH_AFTER=bronze` to crash on purpose. The next
  run finishes the job with no duplicate rows. There's a test for this.
- **Retries.** Short-lived file errors are retried with backoff. Other errors fail at once.
- **One bad feed doesn't stop the others.** Each partner batch passes or fails on its own.
- **Backfill.** `run --date D --force` reloads a day even if the file didn't change.
- **Bronze keeps the file as it came.** Config fixes apply after bronze, so the raw data is always there
  to reprocess.

## Data-quality checks

| Check | Fails when |
|---|---|
| `file.present` | the day's file is missing |
| `file.parse` | rows can't be read (wrong number of fields, bad JSON) |
| `contract.columns` | a contract column is missing |
| `contract.extra_columns` | (warning) the file has columns the contract doesn't know |
| `cast.<column>` | values can't be turned into the contract type |
| `not_null.<column>` | the key or `patient_id` is empty |
| `unique.<key>` | more than 1% of keys repeat |
| `reference.loinc` | more than 1% of lab codes aren't LOINC |
| `time.window.<column>` | more than 2% of times fall outside the batch day (UTC) |
| `volume` | rows are under half of the usual daily count |
| `reference.patient` | (warning) rows point to patients we don't know |

Every result goes to `runs/<run_id>/events.jsonl`, one JSON object per line:

```json
{"level": "error", "event": "dq", "partner": "riverlab", "day": "2026-11-08",
 "check": "time.window.collected_at", "status": "fail", "metric": 0.2667, "threshold": 0.02,
 "detail": "40 rows have collected_at outside 2026-11-08 (UTC)",
 "sample": ["2026-11-07 23:55:46+00:00", "2026-11-07 23:17:41+00:00", "2026-11-07 21:33:32+00:00"]}
```

These logs are what the agent reads.

## The 9 faults

`python -m feed_doctor inject <fault> --date <day>` breaks one file and writes an answer key to
`faults/<id>.json`. The agent never sees the answer keys. The eval uses them.

| Fault | Partner | What happens |
|---|---|---|
| `schema_drift` | riverlab | `loinc_code` renamed to `loinc` |
| `duplicate_rows` | riverlab | about 30% of rows sent twice |
| `late_file` | metroclinic | the file doesn't arrive (bring it with `deliver`) |
| `bad_codes` | riverlab | about 20% local codes like `GLU` instead of LOINC |
| `tz_shift` | riverlab | local time (UTC-5) sent as UTC |
| `null_ids` | metroclinic | about 15% of encounters have no patient |
| `type_change` | riverlab | `value` now has units in it, like `98.2 mg/dL` |
| `truncated_file` | northside | the file is cut off partway through |
| `key_collision` | riverlab | about 10% of rows reuse another row's id with different values |

Each one is caught by the right check, and only its own batch fails. The tests prove this for all 9.

`key_collision` fails the same check as `duplicate_rows`, but the fix is different: dropping
duplicates would throw away real results. That's on purpose. The agent can't just map a check
name to a cause.

## The triage agent

```bash
python -m feed_doctor diagnose --model <model-id>      # read-only; writes runs/diagnosis-*.json
python -m feed_doctor apply-fix runs/diagnosis-....json  # shows the config change
python -m feed_doctor apply-fix runs/diagnosis-....json --yes
python -m feed_doctor run
python -m feed_doctor confirm runs/diagnosis-....json    # it was right: keep it for next time
```

The agent is a tool-calling loop over any OpenAI-compatible API, so it runs on free models:

| Where | Setup |
|---|---|
| Ollama on your computer | `export FEED_DOCTOR_LLM_BASE_URL=http://localhost:11434/v1`, then `--model qwen3.5` |
| OpenRouter free models | `export FEED_DOCTOR_LLM_API_KEY=...`, then `--model <name>:free` (pick one that supports tools) |

It finds the cause of each failed batch and proposes one of three fixes:

- `config_change`: a patch to `config.json` (rename a column, map local codes, set a partner's
  time zone, take units out of values, quarantine rows with no patient, and so on),
- `wait_and_rerun`: the file hasn't arrived,
- `request_resend`: the data can't be repaired safely on our side.

### Guardrails

These are enforced in code, not just asked for in the prompt:

- **Read-only.** The agent's tools can't write. Its answer is a proposal. A person applies it with
  `apply-fix --yes`.
- **Only known settings.** A config patch can only use the settings listed in `config.py`. Anything
  else is rejected before it's applied.
- **Patient fields are masked** (MRN, birth date, zip, patient id) before any text reaches the model.
  There's a test that checks no MRN or patient id leaks from any tool.
- **Limited code access.** It can read pipeline code, but not the fault injector, the incidents or the eval.
- **Cost limits.** A step budget and a token budget. When either runs out, the agent must answer with
  what it has.
- **Bad tool calls don't crash the run.** The error goes back to the model.

### Learning from past incidents

`confirm` saves a reviewed diagnosis to `resolutions.jsonl`. The agent can search it with
`search_past_incidents`. The eval runs with memory off, so scores aren't inflated by answers it
saw before.

## How the agent is scored

`python -m feed_doctor eval --model <model-id>` builds 28 labeled incidents (31 failed batches):

| Kind | Count | What makes it hard |
|---|---|---|
| single | 18 | one partner fault (9 faults x 2) |
| pipeline_config | 4 | the partner file is fine; our own config broke it, and the symptom looks like a partner fault |
| double | 3 | two partners break on the same day |
| red_herring | 3 | an old, already fixed failure in the logs, warnings caused by another feed, or an unrelated config change |

For each incident, the eval lets the agent diagnose it, then applies its fix to a copy, reruns the
day, and compares the loaded rows with a clean twin of the same feeds. A fix only passes when the
cause is right, the kind of fix is right, the batch loads, and the data matches.

It also counts:

- **Unsafe fixes:** the batch loads but the data is wrong, for example loosening a threshold to make
  a check pass. This is the worst outcome, because nothing fails afterwards.
- **False alarms:** diagnoses for batches that didn't fail.
- **Collateral damage:** a fix that breaks or changes another partner's data.
- **Steps, tokens, time and cost** per incident (`--price-in` and `--price-out` in USD per million tokens).

The eval checks itself: an answer-key agent (`--agent oracle`) scores 100%, and tests prove a
loosened threshold is caught as unsafe and a duplicate-drop doesn't pass on a key collision.

### Results

| Agent | Cause accuracy | Fix pass rate | Unsafe fixes | Config mistakes caught |
|---|---|---|---|---|
| Rules baseline (a runbook: check name -> cause) | 81% | 81% | 0 | 0 of 4 |
| LLM agent | run `eval --model ...` to fill this in | | | |

The baseline gets every single, double and red-herring fault except key collisions, because one
check usually means one cause. It fails every case where our own config caused the failure, since
it never looks at config. That's the gap the LLM agent has to close.
Full baseline report: [`reports/rules-baseline/report.md`](reports/rules-baseline/report.md).

Free OpenRouter models allow about 50 requests a day without credits. A full eval takes a few
hundred, so use Ollama for full runs, or `--only <incident-id>` on OpenRouter.

## Tests

```bash
pytest -q      # 82 tests, about 2 minutes
ruff check .
```

CI runs both on Python 3.11 to 3.13, then a demo run that must catch an injected fault.

## Why these choices

- **Polars + delta-rs**, not Spark. The same bronze/silver/gold and MERGE ideas, but it runs on a
  laptop in seconds with no cluster. Moving to Spark or Databricks changes the engine, not the design.
- **Checks before silver.** Bad data is much cheaper to stop than to clean up after people use it.
- **Answer keys for every fault.** Step 2 needs a fair way to measure if the agent's diagnosis is right.

## Known limits

- **No lock between runs.** Two `run` commands at the same time on the same folder aren't protected.
- **Up to 1% repeated keys pass the check.** Those repeats collapse to the latest row in silver.
- **Masking is pattern-based.** It covers the fields in this project's contracts. Real PHI would need a
  reviewed allow-list of fields, not just masking.
- **The LLM agent hasn't been scored yet.** The table above fills in after a real `eval` run.

## License

MIT
