# Data quality checks

Every DQ check of the bundle lives here: one folder per checked table, named like the table.

```
dq/
  _template.sql                              template of a SQL check
  bronze_<source>/<table>/dqx.json           Bronze: settings of the DQX checks (source vs Bronze)
  silver_<domain>/<object>/<check>.sql       Silver: SQL checks
  gold_<domain>/<object>/<check>.sql         Gold: SQL checks
```

Each table has its own DQ job, which runs everything in its folder. The layer is in the brackets of the name, as in
the build jobs, so in the Jobs list the DQ job sits next to the job that builds the table
(`sales - [gold]`, `sales__daily_sales - [dq_gold]`):

| Layer | Job file | Job | Engine (tag `dq_engine`) |
|---|---|---|---|
| Bronze | `orchestration/dq/bronze/<source>/<source>__<table>__dq_bronze.job.yml` | `<source>__<table> - [dq_bronze]` | `dqx`, [dbx_framework/dq/dqx](../dbx_framework/dq/dqx/README.md) |
| Silver | `orchestration/dq/silver/<domain>/<domain>__<object>__dq_silver.job.yml` | `<domain>__<object> - [dq_silver]` | `sql`, [dbx_framework/dq/sql](../dbx_framework/dq/sql/README.md) |
| Gold | `orchestration/dq/gold/<domain>/<domain>__<object>__dq_gold.job.yml` | `<domain>__<object> - [dq_gold]` | `sql` |

`<domain>` is the schema without the layer: `silver_sales` -> `sales`, `gold_sales` -> `sales`. Every DQ job has the
tags `type: dq`, `layers: <layer>`, `entity: <table>` and `dq_engine`.

The results of every job go to `dbx_framework._dq_results` (one row per check and run) and `_dq_issues` (failed
rows); `dq_type` is `DQX` or `SQL`.

`tests/unit/test_sql_dq.py` and `tests/unit/test_dqx_rules.py` fail when a folder here has no job, a job points at
another folder, or the folder names no existing table.

## Bronze: `dqx.json`

Landing has no DQ job of its own: the DQ compares the source with Bronze, built from Landing, so it covers both hops. The
DQX rules of a Bronze table (row counts vs the source, one row per key and start, no overlaps, schema drift,
sampled rows, ...) are built by the code from the Landing load config
`catalog/01_landing/lnd_<source>/<table>/<table>.json` (source, versions, `ignore_changes_in`) and the Bronze config
`catalog/02_bronze/bronze_<source>/<table>/<table>.json` (business keys, casts). The source is compared with the rows Bronze holds for it: rows removed in the source
(`__STATUS = 'DELETED'`) are history, left out of the comparison and reported as WARN (rule `deleted_versions`):
they show in `_dq_results` and `_dq_issues` but never fail the job. A difference in rows started and closed on the
same day is a WARN too (rules `row_counts_same_day`, `sample_rows_same_day`). The file here only tunes the rules;
every key is optional:

| Key | What |
|---|---|
| `null_key_part_columns` | columns that must never be NULL (rule `null_key_part_<col>`) |
| `window_column` + `window_days` | check only the last N days of this business date; the column must be in `business_keys` |
| `sample_rows` | Bronze rows compared with Snowflake per run (`sample_rows`), default 1000 |
| `sample_column` | the business key the sample buckets hash, default the first; a string or integer column with many values |
| `diff_days` | on up to N days where `row_counts` or `row_counts_same_day` differs (`row_counts` first, largest differences first), compare every row (business keys, start, end) with Snowflake and write the rows on one side only or with another end to `_dq_issues` (rule `row_diff`, warn). Off by default: it downloads the keys of those days |
| `freshness_days` | days the load boundary may be old before `load_freshness` fails, default 3 |
| `checks` | extra DQX rules in metadata format, run on the Bronze rows, each with a unique `name` |

```json
{
  "null_key_part_columns": ["order_id", "line_no", "order_date"],
  "window_column": "order_date",
  "window_days": 30
}
```

An unknown key fails the job. The rules themselves: [dbx_framework/dq/dqx/README.md](../dbx_framework/dq/dqx/README.md).

## Silver and Gold: SQL checks

One `.sql` file is one check. Copy [`_template.sql`](_template.sql) to `dq/<schema>/<object>/<check_name>.sql`
and fill in its 3 header lines:

```sql
-- check: one open version per order_id
-- expect: duplicates = 0
-- criticality: error
SELECT
  count(*)                                AS cnt,
  count(*) - count(DISTINCT order_id)     AS duplicates
FROM {{catalog}}.silver_sales.sales_order
WHERE __STATUS = 'ACTIVE'
```

| Header | Required | Meaning |
|---|---|---|
| `check` | yes | what is checked, in words; shown in the results |
| `expect` | yes | the condition on the columns of the query that must be **true** for PASS, e.g. `duplicates = 0`, `match_rate >= 0.9`, `cnt > 0`; or `no rows` |
| `criticality` | no | `error` (default): a failure fails the job; `warn`: it is only reported |

`{{catalog}}` is replaced with the catalog of the job.

### What fails

`expect` is evaluated on **every row** the SELECT returns:

| `expect` | SELECT returned | Result |
|---|---|---|
| `duplicates = 0` | `{cnt: 3515, duplicates: 0}` | PASS |
| `duplicates = 0` | `{cnt: 3515, duplicates: 2}` | FAIL (`criticality: error`, the job fails) or WARN (`criticality: warn`) |
| `cnt > 0` | `{cnt: 0}` | FAIL: empty table |
| `match_rate >= 0.9` | `{match_rate: NULL}` | FAIL: NULL is never a pass |
| `no rows` | 0 rows | PASS |
| `no rows` | 3 rows | FAIL, the 3 rows are in `_dq_issues` |
| any | the SELECT cannot run | ERROR, the job fails |

In short: **FAIL when `expect` is not true on some returned row**. `criticality` only decides whether that stops
the job (`error`) or is just reported (`warn`).

Use numbers (`expect: duplicates = 0`) for a quick count; use `no rows` with a query that lists the bad rows when
you need to see which keys broke the rule.

### Trying a check

Open the notebook `dbx_framework/dq/sql/try_check.py` in the workspace, set `catalog`, and `check` to the path of the file, e.g.
`dq/silver_sales/sales_order/unique_order_id.sql`. It prints the check, the expectation, what
the query returned and the result, and writes nothing.

## A new table

1. Create the folder `dq/<schema>/<table>/` with its checks (`dqx.json` for Bronze, `*.sql` for Silver and Gold).
2. Copy a job file of the same layer to its place from the table above, and replace the schema and table in the
   job key, `name`, `entity` and the `--checks` / `--config` / `--bronze-config` / `--dq-config` paths.
3. Set its schedule after the job that builds the table.

A new check in an existing folder needs no job change.

## Results

```sql
SELECT checked_at, dq_type, target_table, check_name, criticality, status, failed_rows, check_function, details, metrics
FROM dbx_framework._dq_results
ORDER BY checked_at DESC, target_table, check_name;

-- the failed rows of a run
SELECT check_name, message, row_data
FROM dbx_framework._dq_issues
WHERE run_id = '<run_id>';
```

For a SQL check, `check_function` is its `expect`, `details` says why it passed or failed
(`... expect duplicates = 0 is false on 1 of 1 rows, first: {...}`) and `metrics` holds what the query returned,
PASS included.
