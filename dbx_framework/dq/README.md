# DQ for Bronze SCD2

The checks and DQ settings of every table are in [dq/](../../dq/README.md); this folder is the code that runs them.

The DQ of a Bronze SCD2 table compares Bronze at its last build with the source. Bronze is built from Landing
(`dbx_framework/pipelines/scd2.py`), Landing from the source, so the check covers both hops. This folder holds what
every rule engine shares; each engine has its own subfolder:

| Path | What |
|---|---|
| `runner.py` | load boundary, freshness, period and sample, Snowflake reads, the run loop, writes to `_dq_results` / `_dq_issues` |
| `inputs.py` | the DataFrames checked per step (`dq_inputs`), their order (`INPUT_ORDER`), the DQ config checks |
| `source_queries.py` | the Snowflake queries: the Bronze rows of the source (`islands_sql`), counts, stats, schema, sample bucket, diff |
| `dqx/` | the DQX engine: rules, entry point of the DQ job, see [dqx/README.md](dqx/README.md) |
| `results.py` | the result tables `_dq_results` / `_dq_issues`: schemas, statuses, criticality; shared by every engine |
| `sql/` | the SQL engine of Silver and Gold (`dq_type = SQL`), checks in `dq/<schema>/<object>/*.sql`; see [sql/README.md](sql/README.md) |

The job passes two load configs: the Landing config (`--config`: the source table, its versions, `ignore_changes_in`)
and the Bronze config (`--bronze-config`: the Bronze table, `business_keys`, `casts`). Bronze is built from source
versions, so the Landing must be versioned: `load_type` `delta`, or `full_reload` with `version_key`.

An engine gives `runner.run` its `dq_type`, its rules per input (`plan(config)`) and a function that checks one
input and returns the outcomes and the failed rows. Everything else, and so the result, is the same for every
engine: another engine (e.g. hand-written PySpark checks) goes into its own subfolder with its own `dq_type`, next
to `dqx/`, never into these files.

## Load boundary

The Bronze build logs a `lnd_bronze` row in `_load_log` whose `sources` name the Landing `load_id` it read; that
`src_lnd` load logged the source window it completed (`window_to`). DQ takes the latest successful build, its Landing
load and that `window_to` as the boundary. A failed or running build or Landing load cannot advance it. Without them
DQ writes `bronze_load_boundary = ERROR` and fails: it never guesses completeness from the rows present.

`load_freshness` fails when the boundary is older than `freshness_days` (default 3, a weekend without loads):
a build that stopped would otherwise pass every day on the same old rows.

No time travel: Bronze is read as it is now (`target_version` in `_dq_results` is its version at the start of
the run). Reading at the logged version fails once it is older than `delta.deletedFileRetentionDuration` (7 days),
even for the last version of an unchanged table. Both sides are cut at the boundary instead
(`inputs.bronze_through`), so a build finishing later changes nothing:
- a row started after the boundary is not checked yet;
- an end after the boundary is still open (`__END_AT` NULL);
- a `DELETED` row was removed in the source: it is no row of the source and is left out of the comparison (it is
  reported by `deleted_versions`).

## What is read from Snowflake

Snowflake rebuilds the rows Bronze holds for the source at the boundary (`islands_sql`), the way `scd2.versions_sql`
builds them from Landing: start and end cut to microseconds first (Landing holds Spark timestamps, the connector drops
nanoseconds, so an end a few nanoseconds off the next start is no gap in Bronze), versions with start >= end dropped, versions started after the boundary dropped, an end
after it open, and consecutive versions of a business key with equal tracked columns (not the version columns,
not `ignore_changes_in`) and no gap merged into one row. `tests/unit/test_dq_source_queries.py` runs both on the
same versions and requires equal rows. Nothing is downloaded in bulk:
- counts: Bronze rows per day: started (`START`, by `__START_AT`) and closed (`CLOSE`, by `__END_AT`), by system
  time (`system_day`) and, with a DQ window, by the business date of `dq_window_column` (`report_day`);
  those started and closed on the same day are counted apart too;
- stats: one row of source problem counts in the period;
- schema: the source columns and types (`LIMIT 0`, no rows);
- sample: the rows of the keys of one sample bucket started in the period;
- diff (with `diff_days`): business keys, start and end of the rows on the days where the counts differ.

The rebuild reads the whole history of the source table (the merge of versions needs the previous version of a
key); only its aggregates and the sample leave Snowflake.

The period: job parameters `period_from` / `period_to` (dates, both axes), or the last `dq_window_days` up to
the boundary date; without either, the whole history. Its system-time part ends at the boundary.

The sample: about `dq_sample_rows` rows (default 1000). The rows of the period (the `system_day START` counts)
are split into buckets of that size by `MD5(sample_column as text)`, last 8 hex digits, modulo the number of
buckets, computed the same way in Snowflake and Spark. `sample_column` is a business key (default the first):
a bucket holds whole keys, so their rows are complete on both sides. Each day of the run picks the next bucket
(day number modulo buckets); job parameter `sample_bucket` picks one by hand.

## Steps

The inputs run one after another in this order (`INPUT_ORDER`); each step prints `START` / `DONE` with its
rule statuses in the task output and appends its rows to `_dq_results` and `_dq_issues` as soon as it ends.

| Step | Input DataFrame |
|---|---|
| 1 counts | one row per axis, day and event type: `source_rows`, `target_rows` and, of them, `source_same_day_rows`, `target_same_day_rows` (started and closed on one day) |
| 1a diff | with `dq_diff_days` only: business keys, start and end of every Bronze row started or closed on up to N `system_day` days where the counts differ; reference `source_diff` (the same from Snowflake). No differing day: nothing is read |
| 2 bronze | the Bronze table in the DQ window, `DELETED` rows included, with `__NEXT_START_AT` (start of the next live row of the key); reference `source_schema` (the Bronze columns and types the source makes) |
| 3 sample | the cut Bronze rows of the sample bucket, same-day rows left out; reference `source_sample` (the same rows built in Snowflake, casts applied) |
| 3a sample_same_day | the rows of the bucket started and closed on the same day; reference `source_sample_same_day` |
| 4 source | one row of source problem counts (`stats_query`) |

`dq_window_column` + `dq_window_days` restrict the Bronze rows (step 2) and the `report_day` counts to the last N
days of a business date up to the boundary. The column must belong to `business_keys`.

## Results

Both tables hold every checked table (`target_table`, schema.table) and every kind of DQ run (`dq_type`, one per engine).

- `dbx_framework._dq_results`: one row per rule and run with `status` PASS, FAIL, WARN or
  ERROR (the rule could not run), `failed_rows` and the first message. Rows of the `counts` step also show what
  was compared, PASS included (`inputs.input_totals`): `source_rows` and `target_rows` (Bronze), the rows started
  in the period (`system_day START`), and `metrics`, JSON per axis and event type with `source_rows`,
  `target_rows`, `source_same_day_rows`, `target_same_day_rows`, `days` and `differing_days`. Other steps leave them NULL. `target_table` and `target_version` are
  the Bronze table and its Delta version at the start of the run; `completed_through` is the boundary.
- `dbx_framework._dq_issues`: up to 100 failed rows per rule and run with the message and the row as JSON.

The job fails when a rule with criticality `error` has status FAIL or ERROR; `warn` only reports.

## Local validation

`pytest tests` runs the input, boundary and runner tests (`tests/unit/test_bronze_dq.py`,
`test_dq_source_queries.py`) and the engine tests with PySpark only. Snowflake and the job itself are checked in
dev after deployment.
