# Architecture

What the framework does with the data, step by step, and why it does it this way. How to set up a single part is in
the guides linked from each section.

The examples use a fictional source system `demo` with one table, `SHOP.ORDERS_HIST`.

- [The path of the data](#the-path-of-the-data)
- [Folders and names](#folders-and-names)
- [Loading a source](#loading-a-source)
- [Bronze: history and deleted rows](#bronze-history-and-deleted-rows)
- [Table files](#table-files)
- [Silver models](#silver-models)
- [Gold](#gold)
- [Distributions](#distributions)
- [Data quality](#data-quality)
- [Personal data and access](#personal-data-and-access)
- [Jobs](#jobs)
- [Logs and service tables](#logs-and-service-tables)
- [Tags and lineage](#tags-and-lineage)
- [Settings per environment](#settings-per-environment)
- [Plugins](#plugins)

## The path of the data

Every environment (dev, uat, prd) has its own Unity Catalog catalog. Inside it the data goes through four layers:

| Layer | Schema | What is stored | Example |
|---|---|---|---|
| Landing | `lnd_<source>` | the source as it is: its types, its rows, plus four technical columns | `lnd_demo.shop__orders_hist` |
| Bronze | `bronze_<source>` | the history of every row, with our own types | `bronze_demo.shop__orders_hist` |
| Silver | `silver_<domain>` | business models with business names | `silver_sales.sales_order` |
| Gold | `gold_<domain>` | daily snapshots and reports, the source of the files sent out | `gold_sales.daily_sales` |

```text
source system -> Landing -> Bronze -> Silver -> Gold -> file -> recipient
every step    -> logs in the dbx_framework schema
```

Landing and Bronze are separate so that a decision about types, keys or history can be changed later. Landing keeps what the
source gave, so Bronze can be rebuilt from it without reading the source again.

The schema `dbx_framework` holds the service tables. Their names start with `_`.

## Folders and names

```text
catalog/
  01_landing/lnd_demo/shop__orders_hist/       load config and table file
  02_bronze/bronze_demo/shop__orders_hist/     load config and table file
  03_silver/silver_sales/sales_order/          model notebook and table file
  04_gold/gold_sales/daily_sales/              build notebook and table file
  04_gold/gold_sales/distributions/            what is sent to whom
config/base, config/<env>/                     settings
dbx_framework/                                 the framework, nothing about a particular company
dq/<schema>/<table>/                           checks of Silver and Gold
orchestration/                                 jobs
```

- **A layer folder only groups schemas.** It starts with a number, `<number>_<name>`, and is not part of any name in
  Unity Catalog. The code has no list of layers, so another layer needs a new folder and no change in the code
  (`dbx_framework/core/layout.py`).
- **A copy of a source table is named `<source schema>__<source table>`.** Two source schemas can have tables with
  equal names, and their copies never clash.
- **Nothing about a company is written in `dbx_framework/`.** Names of sources, tables, clients and environments live
  in `catalog/` and `config/`. `tests/unit/test_no_hardcode.py` checks it.

## Loading a source

The loader for database tables is `dbx_framework/loads/snowflake_to_table_history.py`. Each table has a JSON config
next to its table file. The config is checked before anything is read: a missing key, a key of another load type or a
wrong table name fails the task.

### Load types

| `load_type` | Source | What happens in Landing |
|---|---|---|
| `delta` | keeps versions of its rows, with the start and end of each version | versions that started or ended in the window are merged by `version_key` |
| `append` | events that never change | new events are added |
| `full_reload` | has to be read in full every time | with version columns: Landing is overwritten with the versions the source has now; without them: every load is added as a snapshot, and keys missing from it get a DELETE event |

A `delta` load cannot see a row that was physically removed from the source: nothing in the window tells about it. If
the source removes rows, use `full_reload`.

### The load window

`delta` and `append` read one window at a time: later than the lower bound, up to and including the upper bound.

- **Upper bound:** the current time of the source minus `lag_minutes`, so rows still being written are left for the
  next run.
- **Lower bound:** the watermark, where the previous load stopped, minus `overlap_minutes`, so rows that came late are
  read again. The first load starts from `initial_from`.
- **`chunk_days`** splits a long window. The watermark is saved after every chunk, so a failed run continues from the
  last finished chunk and not from the beginning.

The watermark is in its own table, `_load_watermark`, and not in the log: cleaning the log must not change what is
loaded next. It never moves back by itself. To load a period again, run the task with `--backfill-from`.

A watermark is true only for the table it was saved for, so the id and the version of the Landing table are saved with it.
A `delta` or `append` load checks them before it reads anything:

| What happened to the Landing table | What the next load does |
|---|---|
| never loaded: no table and no watermark | loads everything from `initial_from` |
| dropped | fails: bring the table back or load it again |
| dropped and brought back with `UNDROP TABLE` | continues from the watermark, changes made meanwhile included |
| dropped and created again, for example by its table file | fails: the new table lacks the old rows |
| content replaced: `RESTORE`, `TRUNCATE`, `CREATE OR REPLACE`, `CLONE` | fails: rows before the watermark may be missing |

To recover after such a failure:

1. The table was dropped by mistake: `UNDROP TABLE <catalog>.<schema>.<table>`, then run the load as usual. Unity
   Catalog keeps a dropped table for 7 days by default.
2. Otherwise run the task once with `--backfill-from` set to the start of the lost period. For a dropped or a new table
   it is `initial_from`: everything is loaded again, as far as the source still has it.

When the row of the table in `_load_watermark` is lost and the Landing table is still there, a `delta` or `append` load
needs no help. It continues from the end of the last successful load in `_load_log`, or from the start of a load that
failed after it, and writes a `WARNING` to the task log. It loads everything from `initial_from` when the log cannot be
trusted: it has no successful load, or the Landing table was created, restored or replaced after that load, or the Delta
history no longer goes back to it. So a cleaned log costs time, not data. To start from another point, use
`--backfill-from`.

A `full_reload` reads the whole source every time, so it loads a dropped table again without asking and writes a
`WARNING` to the task log. Rows deleted from Landing by hand with `DELETE` are not noticed.

**Drop a Landing table and load it again on purpose.** Only what the source still has comes back, so check first that it
keeps the whole history. For `delta` and `append`:

1. Pause the schedule of the job and wait for the current run to end.
2. Drop the table and clear its watermark. The empty watermark tells the load that the table is gone on purpose:

   ```sql
   DROP TABLE <catalog>.<schema>.<table>;

   UPDATE <catalog>.dbx_framework._load_watermark
   SET watermark = NULL, target_id = NULL, target_version = NULL, updated_at = current_timestamp()
   WHERE dataset = '<catalog>.<schema>.<table>';
   ```

3. Run the job as usual and resume the schedule. The load creates the table and starts from `initial_from`. If it is
   interrupted, the next run continues after the last finished chunk.

For a `full_reload` dropping the table is enough, and rarely needed: every run reads the whole source. Keep the Bronze
table: it has the versions the source removed (`DELETED`), and no load brings them back.

**Confirm a recovery with the DQ of the Bronze table.** It compares the source with Bronze, so it covers Landing as well:

1. Wait for the first successful Bronze build after the recovery: the DQ checks the load that build has read.
2. Run the job `<source>__<table> - [dq_bronze]` by hand. If the table has a DQ window (`window_days`), set the job
   parameter `period_from` to the day the data was loaded again from, otherwise only the last days are checked. Leave
   `period_to` empty.
3. In `_dq_results` the rules `row_counts` (nothing missing), `duplicate_rows` (nothing twice) and `sample_rows` (the
   same values, on a sample) have to be `PASS`. Look at `row_counts_same_day` too: a difference in rows that started and
   ended on one day is only a `WARN`.

A table without Bronze has no such check. More: [dbx_framework/dq/README.md](../../dbx_framework/dq/README.md).

### Why a repeated run is safe

Windows overlap and tasks are retried, so the same rows are read more than once. MERGE adds only the versions that are
missing and updates only those that changed. A second run over the same window changes nothing.

### When the source changes

| Change in the source | What the load does |
|---|---|
| new column | adds it to Landing; add it to the table file too, otherwise the next DDL run fails on it |
| removed column | keeps it, new rows have NULL |
| changed type | fails: the Landing table has to be recreated on purpose |
| table is suddenly empty | `full_reload` fails if Landing had rows before, instead of treating all of them as deleted |

### Files and APIs

A source can also come through files: export to a Volume, Auto Loader into Landing, then a stream into Bronze that checks
every batch against the column list of the config and only adds rows. A source with an API is loaded by a notebook. The
layers, the logs and the table files are the same for all of them.

Excel files are loaded by `dbx_framework/loads/excel_to_table.py`. Put each file into a folder with the date of its
export, `<landing_path>/export_date=YYYY-MM-DD/<file>.xlsx`: Auto Loader does not load a file again when it is
overwritten under the same name. The loader reads one sheet row by row into Landing, every value as text, with the row
number of the sheet, so a form with several blocks loads as well as a table; the Silver model takes it apart. A missing
sheet, a value outside the configured columns, an empty sheet or a file outside a date folder stops the load with the
name of the file, and nothing of that batch is written. Correct or delete the file and run the load again.

`tests/fixtures/demo/` is a whole example of this way: from Excel files to a report in a Volume.

## Bronze: history and deleted rows

Bronze keeps one row per version of a source row (SCD2, `dbx_framework/pipelines/scd2.py`):

| `order_id` | `status` | `__START_AT` | `__END_AT` | `__STATUS` |
|---|---|---|---|---|
| 17 | new | 2025-03-01 09:00 | 2025-03-02 14:30 | INACTIVE |
| 17 | paid | 2025-03-02 14:30 | NULL | ACTIVE |
| 18 | new | 2025-03-01 10:00 | 2025-03-05 06:00 | DELETED |

- **Each run builds the versions from Landing again** and applies the difference with one MERGE on the business key and
  `__START_AT`. There is no state to repair after a failure: the next run gives the right result.
- **A deleted row stays.** A version that Landing no longer has gets `__STATUS = 'DELETED'` and keeps its values. If it was
  open, `__END_AT` is the time of the Landing snapshot. If the same version comes back, the mark is removed; a version with
  another start is a new row.
- **Equal versions in a row become one.** A source often writes a new version when only a technical column changed. The
  columns in `ignore_changes_in` do not open a new version.
- **Types are set here,** in `casts` of the Bronze config. Landing keeps the types of the source.
- **An empty Landing table fails the build,** otherwise every row would be marked as deleted.

For the current rows filter by `__STATUS = 'ACTIVE'`. For a moment in the past use `__START_AT <= t` and
`__END_AT > t OR __END_AT IS NULL`.

## Table files

Every table has a file `<table>/<table>.sql` with its columns, descriptions and tags. It is the only place for them:
notebooks and configs do not repeat them. There are two kinds:

| Kind | Who creates the table | What the file controls |
|---|---|---|
| with `CREATE TABLE` | the DDL job | columns, types, NULL or NOT NULL, descriptions, tags |
| descriptions only | the loader or the model | descriptions and tags |

The file is compared with the real table, and only the differences are applied (`dbx_framework/ddl/columns.py`). So a
repeated run does nothing, and a description changed by hand in the UI returns to the one in the file. A change that
would lose data, such as removing a column or narrowing a type, fails and has to be done on purpose.

The files are applied at two moments:

1. After every deploy, by the DDL job.
2. In the job that writes the table, before or after the write but not during it: a changed description is a change of
   the Delta table and can make a parallel write fail.

## Silver models

A Silver model is a notebook with one query, `MODEL_SQL`. The rest is done by `dbx_framework/models.py`: it creates
the object, takes descriptions from the table file and writes the numbers for the log.

- The job decides whether the model is a `view` or a `table` (`materialization`). The query is the same.
- The table keeps a hash of its definition: the query, the table file and the materialization. A view is recreated
  only when the hash changed. A table is filled again on every run and recreated only when the hash changed.
- A model reads one Bronze table and runs at the end of the job that loads it, so Silver is as fresh as Bronze.

## Gold

A Gold domain is built by one job: first the shared daily snapshot, then the tables that read it, in parallel. A table
that is sent out has these columns:

| Column | Meaning |
|---|---|
| `_report_date` | the day of the row |
| `_change_type` | what happened to the row since the last time: `NEW`, `AMENDED` or `DELETED` |
| `_row_hash` | hash of the compared columns; a row with the same hash did not change |
| `_sent_at` | when the row was sent; NULL means not yet |

Building and sending are separate. A Gold job never sends anything, so it can be run again, also for past days
(`from_date`, `to_date`), without the recipients noticing.

## Distributions

A distribution takes the rows with `_sent_at IS NULL`, writes a file, delivers it and marks the rows as sent.

- **Exactly the rows of the file are marked.** The file and the mark use the same version of the Gold table, so a row
  added in between waits for the next run.
- **A failed delivery marks nothing.** The next run sends the same rows again.
- **A day without rows** still sends a file, with the header only: the recipient can tell "no data" from "not sent".
- **What is sent and where it goes are separate files.** `catalog/04_gold/<schema>/distributions/<name>.json` is the
  same everywhere. `config/<env>/distributions/<name>.json` has the recipients or the server of the environment.
- **A test does not have to reach a real recipient.** Where the environment allows it (`allow_volume_delivery`), a run
  can write the file to a Volume only. Such a run marks the rows as sent too, so without the setting it is refused.
- **`attributes`** are names and values of your own, for example `{"region": "EU"}`. The framework gives them no
  meaning, it only puts them into the message and the schedule table.

Setup: [distribution.md](distribution.md), [excel.md](excel.md) and [email.md](email.md).

## Data quality

| Layer | How | What it answers |
|---|---|---|
| Bronze | comparison with the source system | do we have the same rows and values as the source? |
| Silver, Gold | SQL checks, one file per check | do the data follow the business rules? |

**Comparing with a source that keeps changing** needs a common moment. The check finds in the log which Landing load the
Bronze table was built from and where the window of that load ended, and cuts both sides at that time. If the log does
not have it, the check does not guess. The heavy part runs in the source system: only totals and a small sample, a
different one every day, are read from it.

**A SQL check** is a query with a header: what is checked, what is expected, and whether a failure is an `error` or
only a `warn`. A new check is a new file and needs no code.

Checks run in their own jobs, one per table, so a failed check does not stop a load. Results are in `_dq_results`,
examples of the wrong rows in `_dq_issues`.

Setup: [dq/README.md](../../dq/README.md), engines: [dbx_framework/dq/README.md](../../dbx_framework/dq/README.md).

## Personal data and access

A column with personal data has the tag `pii`, and everything else follows from the tag:

- **The data owner decides** about every column of a Bronze table once, in the file `<table>.pii.json` next to its config.
  The loads take only the columns with a decision and tag them from this file. A new column of the source stays in Landing
  until it is classified. In the other layers the tag is in the table file.
- **Policies of Unity Catalog** on the whole catalog hide tagged columns and the rows of other scopes. They are
  evaluated for the user of the query, also through a view, so a new table or view needs no rule of its own.
- **Copies count too.** The columns of the service tables that keep rows are masked, and a deploy fails when somebody
  can read Landing or the files around the policies.

Setup: [governance.md](governance.md).

## Jobs

One source table is one job. It goes as far as the table is needed, usually from the source to Silver:

```text
load Landing -> build Bronze -> Silver models

each step:  log RUNNING -> the step -> log SUCCESS or FAILED
```

- **One table, one job:** a failure of one table does not hold the others, and a table can be run again alone.
- **One run at a time** (`max_concurrent_runs: 1`): two loads of one table would move the same watermark.
- **Log tasks are around the notebook, not inside it.** A notebook killed together with its cluster cannot write that
  it failed, a separate task can. The notebook only returns its numbers.
- **Jobs belong to a system account,** not to the person who deployed them.

### The interface of a step

A job only decides when a step runs, on what compute and after which step. What the step does is in `dbx_framework/` and
`catalog/`, and it gets everything it needs from outside as plain values:

| Step | What runs | What it gets |
|---|---|---|
| loader | `dbx_framework/loads/<loader>.py` | `--config`, `--catalog`, `--run-id`; a loader of a database also `--connector-config`; `table_to_table` also `--connector-env`, whose plugins it uses |
| notebook | `catalog/<layer>/<schema>/<object>/<object>.py` | parameters: `catalog` and its own ones, such as `materialization` or `from_date`; a Bronze notebook also `connector_env` |

A step gives back two things: it succeeds or fails, and its row in `_load_log` says what it did. A loader writes the
numbers into the row itself, a notebook returns them with `dbutils.notebook.exit`.

The log tasks are commands of the same kind, for a loader and for a notebook:

```text
notebook_log.py --status RUNNING                        before the step
notebook_log.py --status SUCCESS --task-run-id <id>     after the step, if it succeeded
notebook_log.py --status FAILED  --task-run-id <id>     after the step, if it failed

each with:  --loader <loader> --dataset <schema>.<table>   or   --notebook <path of the notebook>
            --step <step> --catalog <catalog> --run-id <run id>
```

- **`--run-id`** is any text that is unique for a run. The step and its log tasks get the same one, this is how they
  find one row.
- **`--task-run-id`** is the Databricks run id of the task of the step. The outcome of the step is read by it.
- **The next step depends on the SUCCESS task,** not on the step itself.

The expressions of Databricks Jobs (`{{job.run_id}}`, `{{tasks.<task>.run_id}}`, `run_if`) and the schedule are only in
`orchestration/`. Another scheduler that starts the steps on Databricks has to run the same commands in the same order
and fill in its own values; the loaders, the notebooks and their configs stay as they are. Only Databricks Jobs are
shipped and tested.

`tests/unit/test_notebook_log.py` checks every job: a loader or a notebook of `catalog/` without its log tasks, or with
wrong ones, fails the tests.

## Logs and service tables

| Table in `dbx_framework` | One row is |
|---|---|
| `_load_log` | one step of one run: status, numbers of rows, window, error and the loads it read |
| `_load_watermark` | one Landing table: where its load stopped |
| `_load_file_log` | one file loaded from a Volume |
| `_dq_results` | one check of one run |
| `_dq_issues` | one wrong row found by a check |
| `_distribution_files` | one file of a distribution: recipients, attempts, status |
| `_product_lineage` | one link between a data product and a table it is built from |

A row of `_load_log` is `RUNNING` first and is then replaced by `SUCCESS` or `FAILED`. A row that stays `RUNNING` is a
load that is still running or was killed.

Each row also keeps which loads it read (`sources`). So from a Gold table you can go back to the exact Landing load, even
when the steps ran in different jobs.

## Tags and lineage

Tags (`layer`, `source`, `domain`, `product`) are written once, in the DDL file of the schema. A daily job copies them
to the tables that do not have them yet. Two more jobs complete the picture:

- `dbx_framework/lineage.py` registers the source tables in Unity Catalog, so the lineage graph starts at the source
  system and not at Landing.
- `dbx_framework/product_lineage.py` finds, from the lineage of Unity Catalog, which tables every data product is built
  from.

## Settings per environment

`config/<env>/` is applied on top of `config/base/`: objects are merged, lists are replaced. Values that must differ
between environments, such as a server or recipients, are not allowed in `base`, so dev cannot get the prd ones by
accident. An unknown environment is an error. Passwords are never in files, only the names of secrets.

Setup: [settings.md](settings.md).

## Plugins

Parts that not everyone needs are plugins: connections to sources, export formats, delivery channels, quality engines,
notifications and the protection of personal data. A plugin is a folder `dbx_framework/plugins/<kind>/<name>/`, for
example `delivery/sftp/`, with a description (`plugin.json`) and code (`plugin.py`). It is switched on per environment in
`plugins.json`.

- The description and the settings are checked before the code is imported, so a plugin that is off needs neither its
  libraries nor its settings.
- Plugins can react to events, for example to a failed delivery. An error in such a reaction is logged and does not
  stop the run: otherwise a file already delivered would be sent again.

How to write one: [plugins.md](plugins.md).
