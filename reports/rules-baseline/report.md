# feed-doctor eval: rules

28 incidents, 31 failed batches.

| Metric | Value |
|---|---|
| Cause accuracy | 81% |
| Fix pass rate | 81% |
| Unsafe fixes (loaded wrong data) | 0 |
| False alarms | 0 |
| Collateral damage | 0 |
| Avg tool steps | 1.8 |
| Avg seconds | 0.02 |
| Tokens in / out | 0 / 0 |
| Cost | $0.0 |

| Incident kind | Batches | Cause | Fix |
|---|---|---|---|
| single | 18 | 89% | 89% |
| pipeline_config | 4 | 0% | 0% |
| double | 6 | 100% | 100% |
| red_herring | 3 | 100% | 100% |

| Incident | Partner | Truth | Said | Fix | Note |
|---|---|---|---|---|---|
| schema_drift-1 | riverlab | schema_drift | schema_drift | pass |  |
| duplicate_rows-1 | riverlab | duplicate_rows | duplicate_rows | pass |  |
| late_file-1 | metroclinic | late_file | late_file | pass |  |
| bad_codes-1 | riverlab | bad_codes | bad_codes | pass |  |
| tz_shift-1 | riverlab | tz_shift | tz_shift | pass |  |
| null_ids-1 | metroclinic | null_ids | null_ids | pass |  |
| type_change-1 | riverlab | type_change | type_change | pass |  |
| truncated_file-1 | northside | truncated_file | truncated_file | pass |  |
| key_collision-1 | riverlab | key_collision | duplicate_rows | fail | unique.result_id |
| schema_drift-2 | riverlab | schema_drift | schema_drift | pass |  |
| duplicate_rows-2 | riverlab | duplicate_rows | duplicate_rows | pass |  |
| late_file-2 | metroclinic | late_file | late_file | pass |  |
| bad_codes-2 | riverlab | bad_codes | bad_codes | pass |  |
| tz_shift-2 | riverlab | tz_shift | tz_shift | pass |  |
| null_ids-2 | metroclinic | null_ids | null_ids | pass |  |
| type_change-2 | riverlab | type_change | type_change | pass |  |
| truncated_file-2 | northside | truncated_file | truncated_file | pass |  |
| key_collision-2 | riverlab | key_collision | duplicate_rows | fail | unique.result_id |
| cfg-type-override | riverlab | pipeline_config | type_change | fail | cast.value |
| cfg-reversed-code-map | riverlab | pipeline_config | bad_codes | fail |  |
| cfg-wrong-timezone | riverlab | pipeline_config | tz_shift | fail | time.window.collected_at |
| cfg-bad-rename | riverlab | pipeline_config | schema_drift | fail | contract.columns |
| double-schema_drift+late_file | riverlab | schema_drift | schema_drift | pass |  |
| double-schema_drift+late_file | metroclinic | late_file | late_file | pass |  |
| double-truncated_file+null_ids | northside | truncated_file | truncated_file | pass |  |
| double-truncated_file+null_ids | metroclinic | null_ids | null_ids | pass |  |
| double-duplicate_rows+late_file | riverlab | duplicate_rows | duplicate_rows | pass |  |
| double-duplicate_rows+late_file | metroclinic | late_file | late_file | pass |  |
| herring-old-late-file | riverlab | type_change | type_change | pass |  |
| herring-orphans | northside | truncated_file | truncated_file | pass |  |
| herring-harmless-config | riverlab | schema_drift | schema_drift | pass |  |
