# DQ engine: SQL checks of Silver and Gold

How to write a check, what fails and how to add a table: [dq/README.md](../../../dq/README.md). This folder holds the
engine only.

| Path | What |
|---|---|
| `run_dq.py` | job entry point: `--checks dq/<schema>/<object>` (or one `.sql` of it); parses the headers, runs every check, writes `_dq_results` / `_dq_issues` with `dq_type = SQL`, fails the task when an `error` check failed |
| `try_check.py` | notebook: runs one check and shows its result, writes nothing |

## How a check is evaluated

1. The header lines before the query give `check`, `expect` (required) and `criticality` (default `error`); a file
   without them is rejected before anything runs.
2. The query runs with `{{catalog}}` filled in.
3. `expect` is added as a column, `coalesce((<expect>), false)`, so NULL is a failure; `expect: no rows` fails
   every row.
4. One row per check goes to `_dq_results`:

| Column | Value |
|---|---|
| `target_table`, `target_version` | `<schema>.<object>` from the folders, its Delta version at check time (NULL for a view) |
| `check_input` | `sql` |
| `check_name` | file name without `.sql` |
| `check_function` | `expect: <condition>` |
| `status` | PASS, FAIL (`error`), WARN (`warn`), ERROR (the query could not run) |
| `failed_rows` | rows where `expect` is false |
| `details` | `<check>: expect <expect> holds, got ...` or `... is false on N of M rows, first: ...`, or the error |
| `metrics` | JSON `{"rows": n, "values": [first rows]}`, PASS included |

5. Up to 100 failed rows per check go to `_dq_issues.row_data` as JSON. The query runs a second time for them,
   only when it failed: serverless has no cache.

Pure Spark SQL, no library: the jobs run on serverless.

## Local validation

`tests/unit/test_sql_dq.py`: header parsing, statuses on local PySpark, the shipped checks and their jobs.
