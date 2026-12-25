# Copilot instructions: dbx_framework (Databricks Asset Bundle)

Databricks Asset Bundle `dbx_framework` (`databricks.yml`). It loads sources (databases, files, APIs) through the layers
Landing -> Bronze -> Silver -> Gold in one Unity Catalog catalog per target (dev, uat, prd), plus DQ jobs and framework
jobs. How it works and why: `docs/dbx_framework/architecture.md`.

The examples use a fictional source `demo` with the table `SHOP.ORDERS_HIST` and a business domain `sales`.
`tests/fixtures/demo/` is a whole small project that follows these rules: Excel files of the source `linkedin`, the
domain `marketing`, every job on serverless. Copy from it when the source delivers files.

Follow the naming below exactly: several rules are enforced by `tests/unit/*` and a deviation fails `pytest`.
When a new object does not fit any pattern, copy the closest existing file and ask before inventing a new pattern.

## Vocabulary

| Term | Meaning | Examples |
|---|---|---|
| `<source>` | source system, lower case | `demo` |
| `<domain>` | business domain of Silver and Gold: the schema without the layer, with a second part when a domain has several Gold schemas; the `domain` tag holds the business domain | `sales` (`silver_sales`, `gold_sales`), `sales__reports` (`gold_sales__reports`, tag `domain=sales`) |
| `<src_schema>` | schema in the source, lower case | `shop` |
| `<src_object>` | table or view in the source, lower case, kept as is (`_hist` included) | `orders_hist` |
| `<entity>` | business object of Silver or Gold, singular, snake_case | `sales_order`, `daily_sales` |
| `<layer>` | `lnd`, `bronze`, `silver`, `gold` | |
| `<layer_folder>` | folder of the layer in `catalog/`; it only groups the schemas and is not part of any name in Unity Catalog | `01_landing` (`lnd_*`), `02_bronze` (`bronze_*`), `03_silver` (`silver_*`), `04_gold` (`gold_*`) |

Everything is `snake_case`, lower case. The separator between name parts is a **double underscore** `__`; a single
underscore only joins words inside one part.

## Schemas

| Layer | Schema | Tags (`ALTER SCHEMA ... SET TAGS`) |
|---|---|---|
| Landing | `lnd_<source>` | `layer=lnd`, `source` |
| Bronze | `bronze_<source>` | `layer=bronze`, `source` |
| Silver, per source | `silver_<source>` | `layer=silver`, `source` |
| Silver, business | `silver_<domain>` | `layer=silver_business`, `domain`, `source` |
| Gold | `gold_<domain>` | `layer=gold`, `domain`, `source`, `product` (comma separated when several; `dbx_framework._product_lineage` lists the tables each product is built from) |
| Framework | `dbx_framework` | |

Each schema has its DDL in `catalog/<layer_folder>/<schema>/<schema>.sql`, starting with
`-- Runtime parameter: catalog. This file is safe to run independently.` and `USE CATALOG {{catalog}};`, then
`CREATE SCHEMA IF NOT EXISTS` and `ALTER SCHEMA ... SET TAGS`. Never hard-code a catalog: use `{{catalog}}` in SQL
files, the `catalog` widget in notebooks, `${var.catalog}` in jobs.

## Tables and views

| Layer | Name | Example |
|---|---|---|
| Landing, Bronze (source copy) | `<src_schema>__<src_object>` | `bronze_demo.shop__orders_hist` |
| Silver business | `<entity>` | `silver_sales.sales_order` |
| Silver reference/mapping | `ref_<entity>` | `silver_sales.ref_product_code` |
| Gold daily snapshot | `<entity>_snapshot` | `gold_sales.sales_order_snapshot` |
| Gold report / output | `<entity>` | `gold_sales.daily_sales` |
| Framework tables | `_<name>` in `dbx_framework` | `_load_log`, `_load_watermark`, `_dq_results`, `_dq_issues`, `_distribution_files` |

### Columns

- Business columns: lower case `snake_case` in every layer (`tests/unit/test_column_names.py` rejects mixed case
  aliases). Silver renames source names to readable ones (`deleted_fl` -> `is_deleted`); booleans start with `is_`.
- Framework columns written by loaders in Landing/Bronze: prefix `_dbx_` (`_dbx_event_time`, `_dbx_event_type`,
  `_dbx_load_id`, `_dbx_loaded_at`, `_dbx_key_hash`).
- SCD2 columns of Silver views: upper case `__START_AT`, `__END_AT` and `__STATUS` (`ACTIVE`, `INACTIVE`,
  `DELETED`); there is no `__CURRENT`: open versions are `__STATUS = 'ACTIVE'`. `DELETED` marks
  a version removed in the source (hard delete); the source `deleted_fl` value does not determine the SCD2 status.
  Bronze builds SCD2 with `dbx_framework/pipelines/scd2.py`, never with SQL of its own: it MERGEs the versions of
  the new Landing into its own history, so removals are found by comparison and marked `DELETED`.
- Technical columns of Gold: prefix `_` (`_report_date`, `_change_type`, `_row_hash`, `_sent_at`).
- Every column of a Silver/Gold object has a description in its table file `<object>.sql` (see Table files).

## Folder layout

```
catalog/<layer_folder>/<schema>/<schema>.sql                     schema DDL
catalog/01_landing/lnd_<source>/<table>/<table>.json             Landing load config
catalog/02_bronze/bronze_<source>/<table>/<table>.json           Bronze config
catalog/02_bronze/bronze_<source>/<table>/<table>.pii.json       which columns are personal data (see Personal data)
catalog/02_bronze/bronze_<source>/bronze_<source>__<group>.py    notebook shared by a group of Bronze tables
catalog/03_silver/silver_<domain>/<entity>/<entity>.py           Silver model notebook (MODEL_SQL)
catalog/04_gold/gold_<domain>/<entity>/<entity>.py               Gold notebook
catalog/04_gold/gold_<domain>/distributions/<name>.json          distribution of a Gold table (docs/dbx_framework/distribution.md)
catalog/<layer_folder>/<schema>/<object>/<object>.sql            table file: columns and descriptions (see Table files)
dq/bronze_<source>/<table>/dqx.json                              Bronze DQ settings (DQX, source vs Bronze)
dq/<silver|gold>_<domain>/<entity>/<check>.sql                   Silver/Gold SQL checks, one file = one check
orchestration/<group>/.../<job_key>.job.yml                      jobs (see below)
orchestration/_job_clusters/<cluster>.yml                        cluster specs as bundle variables
dbx_framework/                                                   framework code (loaders, DQ, models, logging)
dbx_framework/core/                                              settings, plugin registry, events, folders of catalog/
dbx_framework/governance/                                        personal data: decisions of the data owners, tags, policies
dbx_framework/plugins/<kind>/<name>/                             one plugin: plugin.json, plugin.py (docs/dbx_framework/plugins.md);
                                                                 <kind>: source, exporter, delivery, quality, notifier, security
config/<dev|uat|prd>/<name>.json                                 settings of the environment (dbx_framework/core/settings.py):
                                                                 connectors/<connector>.json, distributions/<name>.json, email.json,
                                                                 governance.json
config/base/<name>.json                                          settings that do not depend on the environment; never a server,
                                                                 account, secret name or recipient, even when the values are equal
```

Every schema is in the folder of its layer (enforced by `tests/unit/test_layout.py`); the framework does not read a
schema outside the layer folders (`dbx_framework/core/layout.py`). `dq/` has no layer folders.

The folder and the file are named after the object: `catalog/<layer_folder>/<schema>/<object>/<object>.{json,py}`, so
`<schema>.<object>` can be derived from the path (`dbx_framework/observability.py` relies on it).

### Table files

`catalog/<layer_folder>/<schema>/<object>/<object>.sql` is plain SQL that can be run on its own, and every fact is
written once:

```sql
-- Runtime parameter: catalog. This file is safe to run independently.
USE CATALOG {{catalog}};

CREATE TABLE IF NOT EXISTS <schema>.<object> (     -- managed only: <name> <type> [NOT NULL], no comments
  ...
) CLUSTER BY (...);

COMMENT ON TABLE <schema>.<object> IS '...';
ALTER TABLE <schema>.<object> ALTER COLUMN
  <column>  COMMENT '...',
  <column2> COMMENT '...';
ALTER TABLE <schema>.<object> ALTER COLUMN <column> SET TAGS ('pii' = 'none');
```

Only these statements are allowed, a quote in a string is `\'` (`dbx_framework/ddl/columns.py`, `tests/unit/test_columns.py`).
All comments go in one `ALTER` (several columns in one statement need a SQL warehouse or Databricks Runtime 16.3+
to run the file by hand); tags take one statement per column. The framework also puts every changed column in one
`ALTER` and falls back to one statement per column on an older runtime (the Bronze Snowflake clusters run 15.4).

- **managed** (with `CREATE TABLE`): the framework owns the structure. The deploy DDL job creates a missing table and
  adds new columns, widens types, sets nullability, comments and tags. A destructive change (narrowing a type, a
  table column missing in the file) fails and is done by hand. The notebook then has no CREATE of its own.
- **docs** (no `CREATE`): the loader creates the table; only comments and tags are applied. The job that writes the
  table calls `sync_object(spark, catalog, "<schema>.<object>")` after the write.

The framework does not run the file as written: it compares it with `information_schema` and alters only the
differences, so a rerun is a no-op and edits made outside the file are reverted. Run by hand, the file re-applies
every comment but cannot add a column or change a type (`CREATE TABLE IF NOT EXISTS`); do not run it while a load
writes the table. A column without `ALTER ... COMMENT` keeps the comment it has. `_dbx_*`, `__START_AT`, `__END_AT`,
and `__STATUS` get framework comments unless the file describes them.
To start a file from an existing table or view:
`print(export(spark, catalog, "<schema>.<object>"))` (`types=False` for docs).

Silver model views have a file too (docs mode), next to the notebook: `ALTER TABLE` does not work on a view, so the
file uses `COMMENT ON COLUMN <schema>.<view>.<column> IS '...';` per column (SQL warehouse or Databricks Runtime 16.1+
to run it by hand) and `ALTER VIEW ... ALTER COLUMN ... SET TAGS`. `MODEL_SQL` lists the column names only, with no
`COMMENT`: `dbx_framework/models.py` (`with_file`) puts the descriptions of the file into the `CREATE VIEW`, and the file is
part of the definition hash, so a changed description recreates the view on the next run of its job.

Landing table files (`catalog/01_landing/lnd_<source>/<table>/<table>.sql`) are managed and come from the data dictionary of
the source, named in the header of the file (`-- From <path>`): types as the loader reads them (`NUMBER(p,s)` as
`DECIMAL(p,s)`, `TIMESTAMP_NTZ` as `TIMESTAMP`), no `NOT NULL`, the `_dbx_*` columns first and `CLUSTER BY (_dbx_event_time)` as in `ensure_lnd_table`. Landing keeps the
source types, so a type that differs from the table is an error, never widened. Before deploying a new or changed
file, check it against the dev catalog: `run(spark, "<catalog>", check=True)` (`dbx_framework/ddl/columns.py --check`)
logs what it would change and fails on the same errors, changing nothing.

## Jobs

### Job key, file and display name

- Job key = `<prefix>__<action>`; file = `<job_key>.job.yml`; display `name` = `"<prefix> - [<action>]"`.
  Enforced by `tests/unit/test_load_entrypoints.py::test_job_files_are_named_after_their_key_and_names_show_the_action`.
- One job file holds exactly one job.

| Kind | Folder | Job key | Display name |
|---|---|---|---|
| Source load | `orchestration/src/<source>/` | `<source>__<src_schema>__<src_object>__src_<layers>` | `demo__shop__orders_hist - [src_lnd_bronze_silver]` |
| Gold | `orchestration/gold/<domain>/` | `<domain>__gold` (every table of the domain) | `sales - [gold]` |
| Distribution | `orchestration/gold/<domain>/` | `<domain>__<entity>[_<recipient>]__distribution_<email\|sftp\|volume>` | `sales__daily_sales_partner - [distribution_sftp]` |
| DQ Bronze | `orchestration/dq/bronze/<source>/` | `<source>__<src_schema>__<src_object>__dq_bronze` | `demo__shop__orders_hist - [dq_bronze]` |
| DQ Silver | `orchestration/dq/silver/<domain>/` | `<domain>__<entity>__dq_silver` | `sales__sales_order - [dq_silver]` |
| DQ Gold | `orchestration/dq/gold/<domain>/` | `<domain>__<entity>__dq_gold` | `sales__daily_sales - [dq_gold]` |
| Framework | `orchestration/framework/` | `dbx_framework__<action>` | `_dbx_framework - [<action>]` |

`<layers>` of a source load lists the layers it writes, joined by `_`: `src_lnd`, `src_lnd_bronze`,
`src_lnd_bronze_silver`, `src_lnd_silver`.
A Silver model reads exactly one Bronze table and has no job of its own: its tasks (`__log_<entity>_*` and
`silver_<domain>__<entity>`) run at the end of the src job that refreshes that table, after `__log_bronze_SUCCESS`,
on the `file_loading` cluster; the job then gets the `src_lnd_bronze_silver` action (enforced by
`tests/unit/test_models.py`). A model with several sources needs its own job: ask first.
A Gold domain has one build job: its shared snapshot first, then every table built from it in parallel, each after
`__log_<snapshot>_SUCCESS`, all with the job parameters `from_date`, `to_date`; a notebook never runs another job.
Files and emails are never sent by the build job: each delivery has its own `distribution_<channel>` job (tag
`type: distribution`) on its own schedule, which sends the rows the builds left pending (`_sent_at IS NULL`).

### Tags (every job)

| Tag | Value |
|---|---|
| `type` | the action (`src_lnd_bronze`, `src_lnd_bronze_silver`, `gold`) or `dq` / `framework` |
| `source` | `<source>` (omit on framework jobs and Silver/Gold DQ) |
| `entity` | `<src_schema>__<src_object>` for src/Bronze DQ, `<entity>` otherwise |
| `layers` | comma separated layers it touches: `src,lnd,bronze`, `src,lnd,bronze,silver`, `gold`, `bronze` |
| `dq_engine` | DQ jobs only: `dqx` (Bronze) or `sql` (Silver/Gold) |

### Task keys

- Load / build task: `<schema>__<object>` of the object it writes (`lnd_demo__shop__orders_hist`,
  `silver_sales__sales_order`, `gold_sales__daily_sales`).
- Log tasks around a notebook: `__log_<object>_RUNNING`, `__log_<object>_SUCCESS` (`run_if: ALL_SUCCESS`),
  `__log_<object>_FAILED` (`run_if: AT_LEAST_ONE_FAILED`), all calling `dbx_framework/notebook_log.py` with `--step`
  `src_lnd` | `lnd_bronze` | `business_silver` | `business_gold`. In src jobs the Bronze ones are `__log_bronze_*`.
- The Landing loader task of a src job is wrapped the same way by `__log_lnd_RUNNING`, `__log_lnd_SUCCESS`,
  `__log_lnd_FAILED` with `--loader snowflake_to_table_history --dataset lnd_<source>.<table> --step src_lnd`
  instead of `--notebook`; `__log_bronze_RUNNING` depends on `__log_lnd_SUCCESS`.
- DQ task: `run_dq`. Framework task: the action name (`set_table_tags`).

### Required job settings (copy from an existing job of the same kind)

- `max_concurrent_runs: 1`, `timeout_seconds`.
- `permissions: [{service_principal_name: ${var.owner_service_principal}, level: IS_OWNER}]` with the standard
  owner comment (enforced by `tests/unit/test_owners.py`).
- `email_notifications.on_failure: ${var.failure_emails}`.
- `schedule.pause_status: ${var.schedule_pause_status}`; a comment above the schedule says when and why it runs
  and what it waits for.
- Clusters: `job_cluster_key` `file_loading` (src loads), `processing` (Gold), `dq`; `new_cluster` is a variable
  from `orchestration/_job_clusters/` named `single_<vm>_<photon|standard|snowflake>_run_<dbr>_LTS`. Serverless jobs
  use `environments: [{environment_key: default, spec: {environment_version: "3"}}]`.
- Paths: `python_file` / `notebook_path` relative to the job file (`../../../dbx_framework/...`); config paths in
  parameters absolute via `${workspace.file_path}/...`.
- Job parameters are `snake_case` and default to `""` (empty = automatic window).

## Notebooks and code

- Databricks notebooks start with `# Databricks notebook source`; cells are split by `# COMMAND ----------` and
  titled `# DBTITLE 1,<title>` (`imports`, `widgets`, `parameters`, `MODEL_SQL - <schema>.<entity>`).
- Widgets: `catalog` is always the first, its default is the dev catalog (no default in the notebooks of
  `dbx_framework/`); every widget value is printed.
- Import framework code with `sys.path.insert(0, os.path.abspath("../../../.."))` then `from dbx_framework... import ...`.
  The path leads from the folder of the notebook to the bundle root: `"../../.."` in the shared Bronze notebook
  `bronze_<source>__<group>.py`, which is one folder higher.
- The load log is one table per catalog, `{catalog}.dbx_framework._load_log`: `load_run`, `write_load_log` and
  `latest_loads` take `catalog`, never a log table parameter or variable.
- Silver model notebooks hold one plain string `MODEL_SQL` with one `CREATE OR REPLACE VIEW <schema>.<entity> (...)`
  that names the columns without comments; `dbx_framework/models.py` applies it with the descriptions of `<entity>.sql`
  (`materialization`: `view` or `table`).

## Personal data

See `docs/dbx_framework/governance.md`. Short version:
- Bronze: the data owner decides once per column, in `<table>.pii.json` next to the config (`owner`, `approved_on`, and for
  every column `status`: `NEW`, `not_personal`, `personal_<kind>`). The loads leave a `NEW` column in Landing. The file sets
  the tag `pii`, so never set it in the table file of a Bronze table.
- Make and complete these files with `python -m dbx_framework.governance.pii_file` only. Never choose a status yourself:
  leave the new lines `NEW` and ask for the decision of the data owner.
- Landing, Silver and Gold: a column with personal data gets `SET TAGS ('pii' = '<kind>')` in its table file, in every table
  that stores it: `email`, `phone`, `name`, `address`, `national_id`, `other`; `none` when it only looks like it. Views get
  no tag.
- The column that decides who sees a row gets the tag `row_scope`.
- Never write a policy, a mask or a filter by hand: `dbx_framework/governance/policies.py` makes them from the tags and
  `config/<env>/governance.json`.
- It is the plugin `governance`, switched in `plugins.json`. Ask for it with `governance_of(env)`, which returns `None`
  when it is off; never import `dbx_framework.governance` outside the plugin.
- Every Bronze job passes the environment: `--connector-env` for `table_to_table`, `connector_env` for a notebook.

## Data quality

See `dq/README.md`. Short version:
- Folder `dq/<schema>/<object>/` per checked object, one DQ job per object (enforced by `tests/unit/test_sql_dq.py`
  and `tests/unit/test_dqx_rules.py`).
- SQL check file name = check name in `snake_case`, saying what must hold: `unique_order_per_day.sql`,
  `required_columns.sql`, `match_rate.sql`.
- Each SQL check starts with the headers `-- check:`, `-- expect:`, `-- criticality: error|warn` (copy
  `dq/_template.sql`) and reads only its own object via `{{catalog}}.<schema>.<object>`.

## Adding a new source table (checklist)

Files 1 to 5 of a table in an onboarding workbook are made by `python -m dbx_framework.onboarding <workbook.xlsx>`
(`docs/dbx_framework/onboarding/README.md`). Never edit them by hand: change the row of the workbook, or the templates in
`dbx_framework/onboarding/templates/` for all tables, and run it again.

1. `catalog/01_landing/lnd_<source>/<src_schema>__<src_object>/<src_schema>__<src_object>.json`
2. `catalog/02_bronze/bronze_<source>/<src_schema>__<src_object>/<src_schema>__<src_object>.json`
3. `orchestration/src/<source>/<source>__<src_schema>__<src_object>__src_lnd_bronze.job.yml`
4. `dq/bronze_<source>/<src_schema>__<src_object>/dqx.json`
5. `orchestration/dq/bronze/<source>/<source>__<src_schema>__<src_object>__dq_bronze.job.yml`
6. Run `pytest` and `databricks bundle validate -t <dev target>`.

## Adding a source of files (checklist)

There is no generator for files: copy `linkedin` / `post_analytics` of `tests/fixtures/demo/`. The source has no schema
of its own, so the table and the job are named without `<src_schema>__`: `lnd_<source>.<table>`,
`<source>__<table>__src_<layers>`.

1. `catalog/01_landing/lnd_<source>/lnd_<source>.sql`: the schema and the Volume the files land in, `lnd_<source>.files`.
2. `catalog/01_landing/lnd_<source>/<table>/<table>.json`: `"loader": "excel_to_table"`, `landing_path`
   `/Volumes/{catalog}/lnd_<source>/files/<table>`, `columns`, `target_table`; next to it the table file (managed).
   Each file lands in `<landing_path>/export_date=YYYY-MM-DD/`. Parquet files are loaded by `volume_to_table` from
   `<landing_path>/ingestion_date=YYYY-MM-DD/hour=HH/`, without `columns`.
3. `catalog/02_bronze/bronze_<source>/<table>/<table>.json`: `"loader": "table_to_table"`, `source_table`, `target_table`
   and `contract`, the columns Bronze accepts; next to it the table file (managed) and, with the plugin `governance`,
   `<table>.pii.json` (see Personal data). Bronze only adds rows, there is no SCD2 and no DQX: the Silver model takes the
   newest file.
4. `orchestration/src/<source>/<source>__<table>__src_<layers>.job.yml`: the log tasks pass `--loader` and `--dataset` for both
   loaders, and `table_to_table` gets `--connector-env ${var.connector_env}`. The serverless environment names `openpyxl` in the version of `dbx_framework/plugins/exporter/excel_export/plugin.json`.
5. Run `pytest` and `databricks bundle validate -t <dev target>`.

## General rules

- Comments and docs in English; comments explain why, not what.
- Do not add new top level folders, new name separators or new prefixes without asking.
- To disable a job, comment out every line and put `# Disabled: not deployed for now. Uncomment every line to deploy it again.` on top.
- Temporary workarounds are marked `TEMP` with a comment that says when to remove them.
- Never commit secrets; connection settings live in `config/<env>/`, secrets in secret scopes.
