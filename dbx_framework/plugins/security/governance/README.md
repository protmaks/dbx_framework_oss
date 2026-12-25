# governance

Lets only the columns into Bronze that their data owner classified, tags and masks personal data and filters rows. Kind:
`security`. How it works and how to set it up: [Personal data and access](../../../../docs/dbx_framework/governance.md).

## On or off

In `config/base/plugins.json` for the whole project, in `config/<env>/plugins.json` for one environment:

```json
{"enabled": {"governance": false}}
```

Switched off, the loads bring every column to Bronze, the deploy sets no tags from the files and makes no policies, and the
job `_dbx_framework - [pii_review]` ends at once. The files `<table>.pii.json` and the tags `pii` may stay, nothing reads
them.

A policy that exists stays when the plugin is switched off, so nobody sees more than before by accident. To open the data
too, remove it: `DROP POLICY mask_pii ON CATALOG <catalog>;`, the same for `filter_rows`.

## Settings

`governance.json`, both parts optional and off by default:

| Key | Content |
|---|---|
| `access_policies` | who sees personal data and which rows |
| `classification` | Data Classification of Databricks |

## Use

```python
from dbx_framework.core.plugins import governance_of

governance = governance_of("dev")  # None when it is switched off
if governance:
    allowed = governance.classified_columns("bronze_demo.shop__orders_hist")  # raises without its .pii.json file
    columns = [column for column in df.columns if column.lower() in allowed]
    # the table has these columns already, but the new rows are not written yet
    governance.tag_columns(spark, "dev", "bronze_demo.shop__orders_hist", columns)
```

- `classified_columns` and `tag_columns` are for the loads: which columns may go to Bronze, and their tags before the first
  row. `table_to_table` gets the environment as `--connector-env`, the Bronze notebook as the parameter `connector_env`;
  without it they fail instead of loading unprotected data.
- `protect`, `tag_tables` and `check_access` are for the deploy (`dbx_framework/ddl/run_ddl.py`), in this order: the
  policies, the tags of the Bronze tables that exist, and at the end the search for ways around the policies.

The code is in `dbx_framework/governance/`. Nothing else in the framework imports it.
