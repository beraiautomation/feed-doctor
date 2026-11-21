# feed-doctor

A small healthcare data lakehouse that breaks on purpose, and (from step 2) an AI agent that finds out why.

Three fake partners send daily EMR files. A pipeline loads them through bronze, silver and gold
Delta tables. You can break any partner file in 8 realistic ways, and the pipeline has to catch it
before bad data reaches the tables people use.

All data is synthetic. No real patient data is used anywhere.

## Status

| Step | What | State |
|---|---|---|
| 1 | Pipeline, data-quality checks, fault injector | **done** |
| 2 | Triage agent + eval on labeled incidents | next |
| 3 | CI/CD, Kubernetes (kind), Terraform | planned |
| 4 | Small React dashboard | planned |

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
   -> bronze/<partner>   raw records as JSON text, plus file name, hash and row number
   -> checks             if any check fails, the batch stops here
   -> silver/<dataset>   typed rows, MERGE on the key (a newer update wins, an older one doesn't)
   -> gold/              lab_daily and encounter_daily summaries
```

It is built to be run again without harm:

- **Skip if done.** A state table remembers each (partner, day). If the file hash didn't change,
  the batch is skipped.
- **Replace, don't append.** Bronze and gold rewrite only the day they load. Silver uses MERGE.
- **Restart after a crash.** Set `FEED_DOCTOR_CRASH_AFTER=bronze` to crash on purpose. The next
  run finishes the job with no duplicate rows. There's a test for this.
- **Retries.** Short-lived file errors are retried with backoff. Other errors fail at once.
- **One bad feed doesn't stop the others.** Each partner batch passes or fails on its own.
- **Backfill.** `run --date D --force` reloads a day even if the file didn't change.

## Data-quality checks

| Check | Fails when |
|---|---|
| `file.present` | the day's file is missing |
| `file.parse` | rows can't be read (wrong number of fields, bad JSON) |
| `contract.columns` | a contract column is missing |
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
 "check": "time.window.collected_at", "status": "fail", "metric": 0.1467, "threshold": 0.02,
 "detail": "22 rows have collected_at outside 2026-11-08 (UTC)",
 "sample": ["2026-11-09 00:52:51+00:00", "2026-11-09 02:51:32+00:00", "2026-11-09 00:07:44+00:00"]}
```

These logs are what the agent will read in step 2.

## The 8 faults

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

Each one is caught by the right check, and only its own batch fails. The tests prove this for all 8.

## Tests

```bash
pytest -q      # 16 tests
ruff check .
```

CI runs both on Python 3.11 to 3.13, then a demo run that must catch an injected fault.

## Why these choices

- **Polars + delta-rs**, not Spark. The same bronze/silver/gold and MERGE ideas, but it runs on a
  laptop in seconds with no cluster. Moving to Spark or Databricks changes the engine, not the design.
- **Checks before silver.** Bad data is much cheaper to stop than to clean up after people use it.
- **Answer keys for every fault.** Step 2 needs a fair way to measure if the agent's diagnosis is right.

## License

MIT
