# Distribution log

[Documentation](../README.md) / [Shared functions](README.md) / Distribution log

A job that generates a file and delivers it records one row per file and job run
in `<catalog>.dbx_framework._distribution_files`:

| Channel plugin | `channel` | Its own columns |
|---|---|---|
| [`email`](../../dbx_framework/plugins/delivery/email/README.md) | `EMAIL` | `sender`, `to_recipients`, `cc_recipients`, `subject`, `message_id` |
| [`sftp`](../../dbx_framework/plugins/delivery/sftp/README.md) | `SFTP` | `sftp_host`, `remote_path` |
| [`volume`](../../dbx_framework/plugins/delivery/volume/README.md) | `VOLUME` | `volume_path` (also set by `archive`) |

Every channel writes to the same table: the columns of the other channels stay NULL.

## The shared notebook

`dbx_framework/run_distribution.py` delivers the pending rows (`_sent_at IS NULL`) of a Gold table through any
[channel plugin](plugins.md) and stamps them. A new recipient needs a config and a job, no code.

| Parameter | Value |
|---|---|
| `catalog`, `job_name`, `run_id` | as in every distribution job |
| `env` | `${var.connector_env}`: `dev`, `uat` or `prd` |
| `config` | common config from the root of the bundle, `catalog/04_gold/<schema>/distributions/<name>.json` |
| `delivery_mode` | the channel of the config, or `volume` (default) to deliver to the Volume only, where `config/<env>/distribution.json` sets `"allow_volume_delivery": true`. Leave it out in production: rows copied to the Volume are stamped as sent |
| `volume_folder` | Volume folder for `volume` and for `archive` |

The config is the common file with `config/<env>/distributions/<name>.json` on top (`<name>` is the name of the common
file, or its `channel_config` when several distributions share a channel):

| Key | Required | Meaning |
|---|---|---|
| `type` | yes | name of the channel plugin, which adds its own keys (`host`, `to`, ...) |
| `product`, `display_name`, `source_table` | yes | recorded in the log; `display_name` is the name for people and the folder in the Volume, `source_table` is `<schema>.<table>` |
| `row_key` | yes | column that identifies a row together with `_report_date`, `_change_type` and `_row_hash` |
| `file_name` | yes | `.csv` or `.xlsx`, with the time of the run in `timezone`: `Daily_sales_{date:%Y%m%d}.csv` |
| `filter` | no | column and value of the rows to deliver, `{"partner": "PARTNER_A"}`; all rows by default |
| `reporting_date` | no | `run_day` (default), `last_pending_day` (of the rows in the file) or `last_table_day` |
| `timezone` | no | time of the recipient, `Europe/London`; `UTC` by default. The file name, the message and the day of the run follow it; set the same one in the schedule of the job |
| `distribution_name` | no | name in the log, `display_name` by default |
| `attributes` | no | names and texts of the product itself, `{"region": "EU"}`: placeholders of the message and columns of the schedule table |
| `archive` | no | `true` also copies the file to the Volume before the delivery |

An email also has `subject`, `body` (HTML) and an optional `title`, a heading with the report date above the body. They
may use `{date}`, `{report_date}`, `{rows}` and every name in `attributes`, `{region}` for the example above.

The delivery schedule table is optional: `config/base/distribution_schedule.json` names the table, the folder of the
common configs and, in `columns`, the column of the table for each config key (`attributes.region` for an attribute). The
DDL job fills it (`dbx_framework/distribution_schedule.py`).

Two distributions of one table must not share rows: `_sent_at` is one stamp per row, so the second one would never see
what the first one sent.

An SFTP job installs `paramiko` with `dependencies: ${var.sftp_libraries}` in its environment.

## Your own delivery

Code that does not fit the shared notebook delivers through the same plugins and gets the same log and retries:

```python
from dbx_framework.core.plugins import load_plugins
from dbx_framework.distribution_log import file_distribution

channel = load_plugins("dev").get("email", "delivery")
with file_distribution(
    spark, catalog,
    reporting_date="2026-12-10",
    product="Sales",
    distribution_name="daily_sales",
    job_name=job_name,                   # {{job.name}}
    run_id=run_id,                       # {{job.run_id}}
) as dist:
    dist.generate("gold_sales.daily_sales", "/tmp/daily_sales.xlsx", sheet_name="Sales")
    dist.deliver("email", channel, {
        "sender": "reports@example.com", "to": ["recipient@example.com"],
        "subject": "Daily sales", "body": body,
    }, secret=lambda scope, key: dbutils.secrets.get(scope=scope, key=key))
```

The third argument is the config of the channel; its keys are in the README of the plugin (table above).

## Generating the file

`dist.generate(table, path, sheet_name="Sheet1")` exports the table with
`export_table_to_excel` ([Excel and CSV](excel.md)): `.csv` or `.xlsx` by the
extension of `path`. It records the file name, its size, the number of data rows
(header excluded) and `generated_at`. A file made by other code (several sheets,
`add_mail_attachments`) is recorded with `dist.file_generated(path, row_count)`.

## What is recorded

- The row is written at the start (`RUNNING`), after the file is generated,
  after every failed delivery attempt and at the end (`SENT` with `sent_at`, or
  `FAILED` with `error`). `updated_at` is the time of the last write, so a
  `RUNNING` row with an old `updated_at` is a killed run.
- A failure in the block is logged and raised again; a block that ends without a
  delivery is logged as `FAILED`. An error after a successful delivery keeps `SENT`.
- Transient failures are retried, `retries=3` attempts in total, waiting
  `retry_delay` seconds (30, for the `archive` copy 10) times the attempt number: for email a lost
  connection or a 4xx answer, for SFTP a refused, lost or timed out connection,
  for a Volume an I/O error. Refused recipients, 5xx answers, wrong credentials or
  host key, a missing folder and missing permissions fail at once.
  `attempts` counts them.
- The row key is `reporting_date`, `product`, `distribution_name`, `run_id`: a
  retried task of the same job run updates its row and keeps counting `attempts`.
  Deliver one file to one channel per block.
