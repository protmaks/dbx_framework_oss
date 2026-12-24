# DQ engine: DQX

Each Bronze SCD2 table has a daily job `<source>__<entity> - [dq_bronze]` (key `<source>__<entity>__dq_bronze`)
(`orchestration/dq/bronze/<source>/`) that runs `dbx_framework/dq/dqx/run_dq.py` with three configs:
- `--config`: the Landing load config `catalog/<layer>/lnd_<source>/<entity>/<entity>.json`: the source table, its versions,
  `ignore_changes_in`, `load_type`, shared with the loader;
- `--bronze-config`: the Bronze config `catalog/<layer>/bronze_<source>/<entity>/<entity>.json`: the table, its
  `business_keys` and `casts`, shared with the Bronze build;
- `--dq-config`: the DQ settings `dq/bronze_<source>/<entity>/dqx.json` (see [dq/README.md](../../../dq/README.md)).
  Their keys are read as `dq_<key>` below (`inputs.with_dq_config`).

The checks are DQX rules (`databricks-labs-dqx`) built by `rules.py` from them; the inputs, the load boundary and
the result tables are shared, see [../README.md](../README.md). Rows in `_dq_results` and `_dq_issues` have
`dq_type = DQX`.

The job reads Snowflake, so it runs on the Snowflake cluster `${var.single_d16_snowflake_run_15_4_LTS}`; its
task attaches `${var.dqx_libraries}` (`orchestration/_job_clusters/dqx_libraries.yml`, the pinned DQX version).

| Path | What |
|---|---|
| `rules.py` | the DQX rules per input (`checks`), the `dq_checks` name check; no DQX import |
| `run_dq.py` | job entry point: DQX engine, rule validation, DQX result columns -> outcomes and failed rows |

## Rules

"Live" rows are the rows not `DELETED`. The rules of `load_log` are run by the runner, not by DQX.

| Step | Rule | Function | Fails when |
|---|---|---|---|
| load_log | `bronze_load_boundary` | runner | no successful Bronze build, or its Landing load has no window (ERROR) |
| load_log | `load_freshness` | runner | the boundary is older than `freshness_days` (default 3) |
| 1 counts | `row_counts` | `sql_expression` | a day (per axis and event type) has another number of rows started or closed in Bronze than the source makes, rows started and closed on the same day left out; the failed row names the day |
| 1 counts | `row_counts_same_day` (warn) | `sql_expression` | the same for the rows started and closed on the same day (UTC) |
| 1a diff | `row_diff` (with `diff_days`, warn) | `compare_datasets` | on the days where `row_counts` or `row_counts_same_day` differs (at most `diff_days`, `row_counts` first, largest differences first): a row (business keys and start) on one side only or with another end; the failed rows in `_dq_issues` are those rows |
| 2 bronze | `null_key_part_<col>` | `is_not_null` | a column of `null_key_part_columns` (`dqx.json`) is NULL |
| 2 bronze | `duplicate_rows` | `is_unique` | business keys and `__START_AT` (the MERGE key of the build) repeat; NULL key parts are equal |
| 2 bronze | `invalid_interval` | `sql_expression` | a live row has no `__START_AT` or an `__END_AT` not after it |
| 2 bronze | `invalid_status` | `sql_expression` | `__STATUS` is not ACTIVE for an open row, INACTIVE for a closed one, or DELETED |
| 2 bronze | `overlapping_rows` | `sql_expression` | a live row ends after the next live row of its key starts, or is open while one follows (two open rows) |
| 2 bronze | `schema_drift` | `has_valid_schema` (not strict) | a source column is missing in Bronze or has another type (after the casts) |
| 2 bronze | `deleted_versions` (warn) | `sql_expression` | Bronze holds a row with `__STATUS = 'DELETED'` (removed in the source). Every run reports all of them: `failed_rows` is their number, `_dq_issues` holds up to 100 |
| 3 sample | `sample_rows` | `compare_datasets` | a sampled row is missing on one side or differs in any column but `__STATUS`; the message holds the differences. Rows started and closed on the same day are left out |
| 3a sample_same_day | `sample_rows_same_day` (warn) | `compare_datasets` | the same for the sampled rows started and closed on the same day (UTC) |
| 4 source | `source_null_version_key`, `source_null_version_start` | `sql_expression` | the source has versions without key or start |
| 4 source | `source_duplicate_versions` | `sql_expression` | the source repeats a version key (the loader would keep one silently) |
| 4 source | `source_inverted_interval` (warn) | `sql_expression` | version start is after version end: never valid (some sources write them 1 ns inverted), dropped by Bronze |
| 4 source | `source_zero_length_versions` (warn) | `sql_expression` | version start equals version end: valid (written and replaced at once), dropped by Bronze, reported only |

Extra rules: add DQX rules in metadata format to `checks` of `dq/bronze_<source>/<entity>/dqx.json`; they run
on the Bronze rows (set `"filter": "__STATUS <> 'DELETED'"` for live rows) and need a unique `name`.

```json
"checks": [
  {"name": "report_date_not_in_future", "criticality": "warn", "filter": "__STATUS <> 'DELETED'",
   "check": {"function": "is_not_in_future", "arguments": {"column": "report_date", "offset": 0}}}
]
```

A row started and closed on the same day never fails the comparison with the source, it only warns: it was never the
state at the end of a day. A row that is same-day on one side only (the other side has it open or closed on a later
day) still fails. The rules on Bronze itself (`duplicate_rows`, `invalid_interval`, `invalid_status`,
`overlapping_rows`) stay errors for every row.

For `compare_datasets` the `_dq_issues` message holds the row diff as JSON.

## Local validation

`tests/unit/test_dqx_rules.py` tests the rule plan, the summary of DQX results and the job files with PySpark
only. `tests/unit/test_dqx_checks.py` runs the rules through the DQX engine and is skipped unless
`databricks-labs-dqx` is installed (`requirements-dev.txt`).
