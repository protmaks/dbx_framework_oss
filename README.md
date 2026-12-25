# dbx_framework

A framework for data pipelines on Databricks, deployed as a Databricks Asset Bundle. It loads tables from a source,
keeps their history, checks them, builds business models and reports, and sends the results by email, SFTP or to a
Volume. Tables and jobs are described by files in the repository, so every change is a reviewed diff.

```text
source system -> Landing -> Bronze -> Silver -> Gold -> file -> recipient
```

| Layer | What it holds |
|---|---|
| Landing | the source as it is, plus technical columns |
| Bronze | the history of every row (SCD2), deleted rows included |
| Silver | business models with business names |
| Gold | daily snapshots and reports |

## What is inside

- **Loads that can be repeated.** A second run over the same window changes nothing. The watermark is saved after every
  finished part, so a failed load continues from there.
- **Onboarding from a workbook.** One row in Excel describes a source table, a generator makes its settings and jobs.
- **Data quality.** Bronze is compared with the source (DQX), Silver and Gold are checked with SQL files.
- **Personal data.** The data owner classifies every column once, a new one stays out of Bronze until then. Columns with
  personal data are masked and rows filtered by Unity Catalog policies. A plugin, so it can be switched off.
- **Distributions.** A table goes to a recipient as CSV or Excel, and every delivery is logged.
- **Plugins.** Snowflake, DQX, Excel, email, SFTP and Volume are separate folders, switched on per environment.
- **Logs, tags and lineage** in service tables of the schema `dbx_framework`.

Ready loaders exist for Snowflake tables and for Parquet and Excel files in a Volume. A source with an API is
loaded by a notebook.

## Start

The repository holds a small example project: statistics of LinkedIn posts, from Excel files to a daily report. All its
data is fictional, and it needs no cluster and no secret.

```text
Excel files in a Volume -> lnd_linkedin -> bronze_linkedin -> silver_marketing -> gold_marketing -> report in a Volume
```

### What you need

- A Databricks workspace with Unity Catalog and serverless jobs, and a catalog for the example.
- A service principal: it owns the jobs. Only a workspace admin can give a job to another owner, so deploy as one.
- `ALL PRIVILEGES` and `MANAGE` on the catalog, for you and for the service principal.
- The [Databricks CLI](https://docs.databricks.com/dev-tools/cli/index.html), logged in to the workspace.
- Python 3.11 and, for the tests, Java 17.

### 1. Check and deploy

In [databricks.yml](databricks.yml), target `dev`, set your `catalog`, the application ID of the service principal
(`owner_service_principal`) and the address for failed jobs (`failure_emails`). Then:

```sh
pip install -r requirements-dev.txt
python -m pytest -q
databricks bundle validate -t dev
databricks bundle deploy -t dev
```

The deploy ends with the job `dbx_framework__ddl`: it creates the schemas, the Volumes and the tables.

### 2. Load the files

The script makes four Excel files, exports of two days. Replace `demo_dev` here and below with your catalog.

```sh
python sample_data/make_files.py --target /tmp/linkedin
databricks fs cp -r /tmp/linkedin dbfs:/Volumes/demo_dev/lnd_linkedin/files/post_analytics
databricks bundle run -t dev linkedin__post_analytics__src_lnd_bronze_silver
```

`demo_dev.silver_marketing.linkedin_post` now has four rows, one per post and export day.

### 3. Check, build and send

```sh
databricks bundle run -t dev marketing__linkedin_post__dq_silver
databricks bundle run -t dev marketing__gold
databricks bundle run -t dev marketing__post_daily__distribution_volume
databricks fs ls dbfs:/Volumes/demo_dev/dbx_framework/distribution/gold_marketing/post_daily/post_daily
```

The last command shows the report, `LinkedIn_posts_<date>_<time>.xlsx`, with four rows. A second run of the distribution
writes the header only: rows that were sent are not sent again.

The runs are in `dbx_framework._load_log`, the results of the checks in `_dq_results`, the deliveries in
`_distribution_files`. The jobs have daily schedules, paused until a target sets `schedule_pause_status: UNPAUSED`.

### 4. The same tables as a declarative pipeline

Bronze and Silver of the example are also built by a Lakeflow Spark Declarative Pipeline (SDP), from the same files:

```text
Excel files in a Volume -> bronze_linkedin.post_analytics_sdp -> silver_marketing.linkedin_post_sdp
                           streaming table                       materialized view
```

The [resource](orchestration/src/linkedin/linkedin__post_analytics__sdp.pipeline.yml) is deployed with the jobs, the code
is in [pipelines/linkedin](pipelines/linkedin/). Start an update, no job is needed:

```sh
databricks bundle run -t dev linkedin__post_analytics__sdp
```

`demo_dev.silver_marketing.linkedin_post_sdp` has four rows, the same as the view of the job. This query finds no rows:

```sql
(SELECT * FROM demo_dev.silver_marketing.linkedin_post EXCEPT SELECT * FROM demo_dev.silver_marketing.linkedin_post_sdp)
UNION ALL
(SELECT * FROM demo_dev.silver_marketing.linkedin_post_sdp EXCEPT SELECT * FROM demo_dev.silver_marketing.linkedin_post)
```

A file that cannot be read fails the update, and nothing of its batch is written. To see it, load a broken one:

```sh
echo "not a workbook" > /tmp/broken.xlsx
databricks fs cp /tmp/broken.xlsx dbfs:/Volumes/demo_dev/lnd_linkedin/files/post_analytics/export_date=2026-01-07/broken.xlsx
databricks bundle run -t dev linkedin__post_analytics__sdp
```

The error names the file. Delete it and start the next update: it succeeds, and the query above still finds no rows.

```sh
databricks fs rm dbfs:/Volumes/demo_dev/lnd_linkedin/files/post_analytics/export_date=2026-01-07/broken.xlsx
databricks bundle run -t dev linkedin__post_analytics__sdp
```

What the pipeline does not do: its updates are in the event log of the pipeline, not in `_load_log`, and it does not check
that the columns of Bronze are classified and does not tag them. Load personal data with the job.

## Your own project

Put your files in place of the ones of the example:

1. `config/base/` for the settings every environment shares, `config/<env>/` for the rest:
   [settings](docs/dbx_framework/settings.md). `config/base/plugins.json` switches the
   [plugins](docs/dbx_framework/plugins.md) on.
2. `catalog/<layer>/<schema>/`, `orchestration/` and `dq/`: schemas, tables, jobs and checks, named by the
   [rules for new files](.github/copilot-instructions.md). Keep `orchestration/framework/` and
   `orchestration/_job_clusters/`. The code of declarative pipelines is in `pipelines/<source>/`, one file per table.
3. For a Snowflake table the [onboarding guide](docs/dbx_framework/onboarding/README.md) leads from an empty row of a
   workbook to a working job, and the generator makes most of the files. Its Bronze DQ jobs run on a cluster you name in
   `databricks.yml`:

```yaml
variables:
  dq_cluster_id:
    description: ID of a running cluster for the Bronze DQ jobs
```

The tests check the files of the project too: names, owners, settings, jobs. Run them after every change. The example
they use stays in `tests/fixtures/demo/`.

## Documentation

- [Architecture](docs/dbx_framework/architecture.md): how it works and why, start here.
- [Personal data and access](docs/dbx_framework/governance.md): classify the columns of Bronze; masks and row filters
  are off until you create the tags and groups.
- [All guides](docs/README.md)
- [Rules for new files](.github/copilot-instructions.md): names, folders and job settings, for people and coding
  assistants.

## License

[MIT](LICENSE)
