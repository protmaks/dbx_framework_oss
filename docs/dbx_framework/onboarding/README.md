# Onboarding a source table

[Documentation](../../README.md) / [Shared functions](../README.md) / Onboarding a source table

From an empty row in the onboarding workbook to a job that loads the table into Landing, Bronze and Silver. For database
tables read by the loader `snowflake_to_table_history`. The examples use the fictional table `SHOP.ORDERS_HIST` of the
source `demo`.

1. [Find the keys in the source](#1-find-the-keys-in-the-source)
2. [Fill in the row](#2-fill-in-the-row)
3. [Check the workbook](#3-check-the-workbook)
4. [Create the files](#4-create-the-files)
5. [Deploy and run in dev](#5-deploy-and-run-in-dev)
6. [Check the result](#6-check-the-result)

The workbook is the main place for the settings of a table: the configs and jobs are generated from its row. It does
not hold Silver models, Gold tables, distributions or column descriptions.

What the load types, Bronze history and DQ do: [architecture.md](../architecture.md).

## 1. Find the keys in the source

Copy [key_search.sql](key_search.sql), put in the names of your table and a candidate key, and run the queries in the
source. They are for a table that keeps its own versions, with a start and an end time.

| Column of the workbook | Query | How to decide |
|---|---|---|
| `business_keys` | Q1, Q2 | the key holds when `duplicate_groups` = 0 and `overlaps` = 0. Otherwise see [below](#when-the-key-has-duplicates) |
| `version_key` | Q2 | the first that fits: `ROW_ID` when `row_id_values` = `versions` and `null_row_id` = 0; the key and `VALID_FROM` when `same_start` = 0; the key, `VALID_FROM` and `VERSION_NO` when `same_start_version_no` = 0 |
| `version_open_end` | Q2 | `open_end_min`: an end at or after it means that the version is still open |
| `dq_null_key_part_columns` | Q1 | the key columns with `null_values` = 0 |
| `ignore_changes_in` | Q3 | the columns of the sets that hold technical columns only (load stamps, calculation ids), and always the flag of the current version. These columns are not in Bronze, so leave out a column that a Silver model reads |
| `casts` | Q0 | ids of type `NUMBER(p,0)` whose values fit into `bigint` |
| `chunk_days` | Q4 | a few million versions per chunk; for `delta` and `append` only |
| `notes` | Q2 | what the next reader should know: `inverted`, `successor_after_gap`, `closed_no_successor` |

What the numbers for `notes` mean:

- `inverted`: versions that do not end after their start. Landing keeps them, Bronze drops them.
- `successor_after_gap`: the next version does not start exactly at the end of the previous one. Bronze joins two equal
  versions only when there is no gap between them.
- `closed_no_successor`: the source deletes a row by closing its last version. In Bronze it is `INACTIVE`. `DELETED`
  marks only the versions that disappeared from the source.

**`load_type` is not in the queries: ask the owner of the source whether rows are ever physically removed.** If they
are, only `full_reload` notices it. If not, `delta` reads less.

### When the key has duplicates

`groups_where_it_differs` in Q1 shows which columns tell the duplicates apart, and Q5 shows the rows themselves.

- **A column that belongs to the object** (a type, a line number, an account) is a missing part of the key. Add it and
  run Q1, Q2 and Q3 again. A key column must never change for an object: a changed key looks like a new object.
- **Only technical columns differ:** the source published one row twice. Do not add them to the key.
- **`same_start` is not 0:** run Q6. With `groups_left` = 0 Bronze still gets one row per key and start. Otherwise the
  table cannot go to Bronze: the DQ rule `duplicate_rows` fails.

### When to stop and ask

- No candidate for `version_key` is unique.
- The key becomes unique only with an amount, a price or a calculation id.
- `null_starts` or `null_ends` is not 0: Bronze drops versions without a start or an end.
- The table has no versions, but its history is needed in Bronze.

## 2. Fill in the row

One workbook describes one source. For a new source copy the template
[src_2_bronze__template.xlsx](src_2_bronze__template.xlsx), change the sheet `settings` and delete the example in row 3
of the sheet `tables`. The names of the sheets, settings and columns must stay as they are: the framework reads them.

In the template, cells that the chosen `load_type` does not use turn grey, and the sheet `legend` explains the statuses
and formats.

### Sheet `settings`

Common to every table of the source:

| Setting | Example | What it is |
|---|---|---|
| `source` | `demo` | name of the source, part of the schemas `lnd_demo` and `bronze_demo` |
| `loader` | `snowflake_to_table_history` | loader in `dbx_framework/loads/` |
| `connector` | `snowflake_spark.json` | file in `config/<env>/connectors/` |
| `schedule_timezone` | `UTC` | time zone of the column `schedule` |
| `default_cluster` | `single_d16_snowflake_run_15_4_LTS` | cluster variable, a file in `orchestration/_job_clusters/` |
| `default_timeout_seconds` | `3600` | timeout of a load job |

### Sheet `tables`

Row 1 holds the names of the columns, every other row is a table. An example for `delta`:

| Column | Example | What it is |
|---|---|---|
| `_status` | `draft` | `draft` until the row is ready, see [the statuses](#statuses) |
| `source_table` | `SHOP.ORDERS_HIST` | `SCHEMA.TABLE`; the database comes from the connector |
| `entity` | `shop__orders_hist` | a formula, do not fill in: the name of the table in every layer |
| `load_type` | `delta` | `delta`, `append` or `full_reload` |
| `source_timezone` | `UTC` | time zone of the times in the source |
| `business_keys` | `order_id, line_id` | from step 1 |
| `version_key` | `order_id, line_id, valid_from` | from step 1 |
| `version_start` | `valid_from` | start of a version; for `append` the time of the event |
| `version_end` | `valid_to` | end of a version |
| `version_open_end` | `9999-01-01 00:00:00.000` | from step 1 |
| `initial_from` | `1900-01-01 00:00:00.000` | where the first load starts, usually before the whole history |
| `lag_minutes` | `30` | how far the load stays behind the current time of the source |
| `overlap_minutes` | `30` | how much of the previous window is read again |
| `chunk_days` | `30` | from step 1; empty: one chunk |
| `dq_null_key_part_columns` | `order_id, line_id` | from step 1 |
| `dq_window_column` | | a business date that is part of the key; DQ then checks only its last days |
| `dq_window_days` | | how many days; filled in together with `dq_window_column` |
| `dq_sample_rows` | | rows DQ compares with the source on every column; empty: 1000 |
| `ignore_changes_in` | `is_current, loaded_at` | from step 1 |
| `casts` | `order_id: bigint, line_id: bigint` | types in Bronze; Landing keeps the types of the source |
| `schedule` | `0 0 6 * * ?` | Quartz cron of the load job; empty: started by hand only |
| `notes` | | decisions and the results of step 1; not read by the framework |
| `silver_model` | `silver_sales.sales_order` | Silver model built after Bronze; empty: none |
| `layers` | `lnd, bronze` | `lnd` or `lnd, bronze`; Silver comes from `silver_model` |
| `cluster` | | empty: `default_cluster` |
| `timeout_seconds` | | empty: `default_timeout_seconds` |
| `dq_diff_days` | | on up to this many days with different counts DQ compares every row; empty: off |

Lists are separated by commas, names of columns are in `snake_case`, times are `YYYY-MM-DD HH:MM:SS.fff`.

Which columns a load type needs:

| Columns | `delta` | `append` | `full_reload` with versions | `full_reload` without versions |
|---|---|---|---|---|
| `source_table`, `source_timezone`, `business_keys` | yes | yes | yes | yes |
| `version_start` | yes | yes | yes | empty |
| `version_key`, `version_end`, `version_open_end` | yes | empty | yes | empty |
| `initial_from`, `lag_minutes`, `overlap_minutes` | yes | yes | empty | empty |
| `chunk_days` | optional | optional | empty | empty |
| `dq_...` | optional | empty | optional | empty |
| `layers` | `lnd` or `lnd, bronze` | `lnd` | `lnd` or `lnd, bronze` | `lnd` |

`append` and `full_reload` without versions stop at Landing, because Bronze is built from the versions of the source.

### Statuses

| `_status` | Meaning |
|---|---|
| `draft` | not ready, the row is not read |
| `new` | ready, the files do not exist yet |
| `created` | the files exist and match the row |
| `disabled` | the files exist, but the jobs are commented out and not deployed |
| `skip` | not a table, for example the row with descriptions |

## 3. Check the workbook

Set `_status` to `new`, save the workbook and run this from the root of the project, with the packages of
`requirements-dev.txt` installed:

```sh
python -m dbx_framework.onboarding path/to/workbook.xlsx --check
```

It writes nothing. Every row except `draft` and `skip` is checked, and a problem is reported with its cell:

```text
sheet tables, row 3, column lag_minutes (L3): must be a whole number, 0 or more, not '30'
```

Here the number was typed as text. Once the cells are right, it also checks that the project has what the workbook
names: the loader, the cluster, the notebook of the Silver model and the connector file in every environment. It does
not open the source, so a wrong name of a column is found only by the first load.

Without problems it lists what step 4 would do: `new` files, and `changed` ones with the difference. The exit code is 1
when there is a problem or a difference.

## 4. Create the files

A new source first needs what the generator does not make: the file `config/<env>/connectors/<connector>` in every
environment ([settings.md](../settings.md)) and two plugins switched on:
[snowflake](../../../dbx_framework/plugins/source/snowflake/README.md) for the load and
[dqx](../../../dbx_framework/plugins/quality/dqx/README.md) for the check of Bronze.

```sh
python -m dbx_framework.onboarding path/to/workbook.xlsx
```

The files of every table, where `<table>` is the `entity` of the row, here `shop__orders_hist`:

| File | When |
|---|---|
| `catalog/01_landing/lnd_<source>/<table>/<table>.json` | always |
| `orchestration/src/<source>/<source>__<table>__src_<layers>.job.yml` | always; `<layers>` is `lnd`, `lnd_bronze` or `lnd_bronze_silver` |
| `catalog/02_bronze/bronze_<source>/<table>/<table>.json` | the table has versions |
| `dq/bronze_<source>/<table>/dqx.json` | the table has versions |
| `orchestration/dq/bronze/<source>/<source>__<table>__dq_bronze.job.yml` | the table has versions; commented out when `layers` is `lnd` |

- **Do not edit these files: change the row and run the command again.** A change made by hand is overwritten, and
  `--check` shows it. What all jobs have in common is in `dbx_framework/onboarding/templates/`.
- For a new source it also creates the DDL of the schemas. These files are created once and never overwritten.
- A Bronze table is built by the notebook of its group: `bronze_<source>__<group>.py` builds the tables `<group>_*`, the
  longest group that fits wins. If none fits, a notebook for the source schema is created once, for example
  `bronze_demo__shop.py`.
- With the status `disabled` the jobs are commented out.
- The file `<table>.pii.json` of a Bronze table is not made here: it holds the decisions of the data owner and has
  [its own command](../governance.md#make-and-complete-the-files). It is not listed as a file without a row either. Needed
  only with the plugin `governance`.
- Nothing is deleted. The files of the source that no row makes are listed at the end. **After a change of `layers` or
  `silver_model` delete the listed old load job:** otherwise two jobs load the same table.
- All DQ jobs run at 13:00 in the time zone `dq_timezone` of `databricks.yml`.

Descriptions of the columns are optional and are not in the workbook: they go into the
[table files](../architecture.md#table-files).

Then check the project. The tests need Java for the local Spark session:

```sh
python -m pytest -q
databricks bundle validate -t <dev target>
```

## 5. Deploy and run in dev

```sh
databricks bundle deploy -t <dev target>
databricks bundle run -t <dev target> demo__shop__orders_hist__src_lnd_bronze_silver
databricks bundle run -t <dev target> demo__shop__orders_hist__dq_bronze
```

- The deploy also runs the DDL job, which creates the schemas of a new source.
- The first load reads the whole history, so it can take much longer than the next ones. If it runs out of time, raise
  `timeout_seconds`; if it runs out of memory, lower `chunk_days` or take a larger `cluster`. With `chunk_days` the
  next run continues after the last finished chunk.
- Run DQ only after a successful load: it compares the source with the Bronze table of that load.
- Schedules are paused until the target sets `schedule_pause_status: UNPAUSED`.

## 6. Check the result

```sql
-- every step of the load
SELECT dataset, step, status, total_rows, window_to, started_at, finished_at, error
FROM dbx_framework._load_log
WHERE dataset LIKE '%shop__orders_hist'
ORDER BY started_at DESC;

-- where the load stopped
SELECT dataset, watermark, updated_at
FROM dbx_framework._load_watermark
WHERE dataset LIKE '%lnd_demo.shop__orders_hist';

-- the checks that did not pass
SELECT checked_at, check_name, status, failed_rows, details
FROM dbx_framework._dq_results
WHERE target_table = 'bronze_demo.shop__orders_hist' AND status <> 'PASS'
ORDER BY checked_at DESC;
```

The table is ready when:

- `_load_log` has `SUCCESS` for `src_lnd` and, with Bronze, for `lnd_bronze`;
- the watermark is close to the current time of the source, minus `lag_minutes`;
- DQ has no `FAIL` and no `ERROR`, and every `WARN` is explained in `notes`.

| Failed check | Where to look |
|---|---|
| `duplicate_rows`, `overlapping_rows` | `business_keys`: a part of the key is missing, back to step 1 |
| `source_duplicate_versions` | `version_key` is not unique |
| `null_key_part_<column>` | the column does not belong in `dq_null_key_part_columns` |
| `schema_drift` | a column of the source is missing in Bronze or has another type, see `casts` |
| `row_counts` | set `dq_diff_days` to see the rows behind the difference |

All rules: [dbx_framework/dq/dqx/README.md](../../../dbx_framework/dq/dqx/README.md).

At the end set `_status` to `created` and write the results of step 1 and the decisions into `notes`.
