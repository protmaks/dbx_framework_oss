# Personal data and access

[Documentation](../README.md) / [Shared functions](README.md) / Personal data and access

The owner of the data decides which columns are personal data, once per column. The framework does not guess: a column of
a source that nobody decided on stays out of Bronze. The decision becomes the tag `pii` of the column, and the masks
follow the tag.

| Part | What it does | When |
|---|---|---|
| classification, `governance/pii_file.py` | keeps the decisions of the data owner in a file next to the Bronze table | when a table or a column is new |
| tags, `governance/pii_tags.py` | sets the tag `pii` of the Bronze columns from these files | before a load writes, and at every deploy |
| policies, `governance/policies.py` | hide tagged columns and the rows of other scopes | at every query |
| Data Classification, `governance/classification.py` | Databricks reads every table and reports what nobody tagged | in the background, as a rule within a day |

All of it is the plugin [`governance`](../../dbx_framework/plugins/security/governance/README.md). With the plugin on, every Bronze
table that is loaded needs its file. The policies and Data Classification are off until `config/<env>/governance.json`
switches them on, because they need things only an account admin can create.

## Without personal data

A project that does not need this switches the plugin off in `config/base/plugins.json`, or for one environment in
`config/<env>/plugins.json`:

```json
{"enabled": {"governance": false}}
```

Then every column goes to Bronze, and the deploy sets no tags from the files and makes no policies. The files
`<table>.pii.json` and the tags `pii` may stay. Policies that exist stay too: [remove them](#switch-it-off) if the data
should be open.

To switch it on in a project that already has Bronze tables, classify their columns first: a load stops when its table
has no file or holds a column nobody decided on.

The loads read the switch of their environment, so every Bronze job passes it: `--connector-env` for `table_to_table`,
the parameter `connector_env` for a Bronze notebook. Without it the load fails.

## The tags

| Tag | Value | Meaning |
|---|---|---|
| `pii` | `email`, `phone`, `name`, `address`, `national_id`, `other` | personal data, masked |
| `pii` | `none` | somebody decided: not personal data, not masked, not reported again |
| `row_scope` | any | the column decides who sees the row, for example a region |

The policies follow a tag only when it is **governed**. An account admin creates both once per account:

```sql
CREATE GOVERNED TAG pii VALUES ('email', 'phone', 'name', 'address', 'national_id', 'other', 'none');
CREATE GOVERNED TAG row_scope;
```

Look at the account first: from that moment every tag `pii` in it, in other catalogs too, takes these values only. The
identity of the jobs needs `ASSIGN` on both tags.

- **Tag tables, not views.** A view shows what its tables allow to the user of the query, so it needs no tag. A policy
  on a view itself needs Databricks Runtime 19 or above.
- **Tag every table that stores the value,** Landing and Gold too. Tags do not follow the data into the next table.
- **Bronze gets its tags from the file of the data owner,** see [Classification](#classification). The other layers get
  them from their table files:

  ```sql
  ALTER TABLE silver_sales.customer ALTER COLUMN contact SET TAGS ('pii' = 'email');
  ```

- A tag can take a few minutes to work. Put it into the table file before the data comes. The loads of Bronze tag a new
  table or column while it is still empty and write right after that, so a user who may read it can see the first rows
  unmasked for these minutes. Give the rights on a new table with personal data later.

## Classification

Every Bronze table has a file `<table>.pii.json` next to its config, with one line per column of the source:

```json
{
  "owner": "sales_data_owner",
  "approved_on": "2026-12-25",
  "columns": [
    {"name": "order_id", "status": "not_personal"},
    {"name": "entered_by", "status": "personal_name"},
    {"name": "zip_code", "status": "NEW"}
  ]
}
```

| Key | Content |
|---|---|
| `owner` | who answers for the decisions about this table |
| `approved_on` | the day of the last decision, `null` until the first one |
| `status` | the decision about the column |

| `status` | Meaning | Tag `pii` |
|---|---|---|
| `NEW` | not decided yet: the column stays out of Bronze | not set |
| `not_personal` | not personal data | `none` |
| `personal_email`, `personal_phone`, `personal_name`, `personal_address`, `personal_national_id`, `personal_other` | personal data of this kind | the kind, for example `email` |

A decision counts for every environment.

### Make and complete the files

A command writes the list, the data owner only fills in the lines with the status `NEW`:

```bash
python -m dbx_framework.governance.pii_file --owner sales_data_owner         # every Bronze table
python -m dbx_framework.governance.pii_file bronze_demo.shop__orders_hist    # one that has its file already
python -m dbx_framework.governance.pii_file --check                          # writes nothing, fails if a column is missing
```

- It takes the columns from the `contract` of the Bronze config, or without one from the table file `<table>.sql`. A table
  with neither is skipped.
- `--owner` is for the tables that have no file yet. For tables of several owners, name the tables of each.
- A column that came later is added at the end as `NEW`. No line is changed or removed, also when the source drops the
  column, so no decision is asked for twice.

### A new table

1. Describe its columns in the contract or in the table file.
2. Run the command with `--owner`.
3. The data owner sets every `status` and `approved_on`.
4. Open the pull request with the file and deploy it before the first load.

### A new column of the source

1. A Bronze table with versions is loaded without the column. Every run names it in a warning and in the output of the
   notebook, until it is classified. The values wait in Landing.
2. Add the column to the table file and run the command: it is in the list as `NEW`.
3. The data owner decides, the change is deployed.
4. The next load adds the column to Bronze, tags it and fills it for every version that is still in Landing.

A `table_to_table` load reads the columns of its contract only, so a new column goes through the contract first.

### What stops a load

| Situation | What to do |
|---|---|
| the table has no file, or the file has a mistake | create it with the command, or correct the line the error names |
| a business key is `NEW` | classify it: Bronze has no rows without its keys |
| a column of a `contract` is `NEW` | classify it: the rows stay in Landing until then |
| a column Bronze already holds is `NEW` or not in the file | classify it: left out, it would keep old values |
| the target of `table_to_table` does not exist | put `CREATE TABLE` into its table file and deploy: a table is tagged before it gets rows |

The pull request shows most of it earlier: `tests/unit/test_plugin_governance.py` fails when a table of an active job has no
file, lacks a column in it, or has a `NEW` business key or contract column.

### A decision that changes

Change the `status` and `approved_on` and deploy: the deploy sets the tags of every Bronze table that exists. Only the
file sets the tag `pii` in Bronze. A table file `.sql` that sets it too fails the pull request and the deploy.

A column that goes back to `NEW` keeps its tag, and the next load stops: Bronze already holds it.

## Policies

`config/<env>/governance.json`:

```json
{
  "access_policies": {
    "enabled": true,
    "full_access": ["data_engineers"],
    "pii_readers": ["pii_readers"],
    "all_rows_readers": ["head_office"],
    "row_scopes": {"EU": ["sales_eu"], "US": ["sales_us", "sales_global"]}
  }
}
```

| Key | Who | Personal data | Rows |
|---|---|---|---|
| `full_access` | the jobs and the people who run them; the service principal of the target is always added | shown | all |
| `pii_readers` | groups | shown | of their scopes |
| `all_rows_readers` | groups | NULL | all |
| `row_scopes` | value of the column: groups | NULL | of their scopes |
| nobody of these | everybody else | NULL | none in a table with `row_scope`, all in the others |

The deploy creates two policies on the catalog, `mask_pii` and `filter_rows`. Without `row_scopes` there is no
`filter_rows`.

The groups are account groups. An account admin or the identity provider creates them, the framework only names them.

| Change | Works |
|---|---|
| a user joins or leaves a group | without a deploy: membership is read at every query |
| another group in `governance.json` | after a deploy, which replaces the policies. With `run_ddl_on_deploy` set to `false`, only after the next run of the DDL job |
| `row_scopes` emptied, `"enabled": false`, plugin off | not at all for policies that exist: [remove them](#switch-it-off) |

**The jobs must have full access.** A job under the policies reads NULL and writes NULL into the next layer for good. The
deploy stops when its own identity has no full access. In a `dev` target the jobs run as the developer: put the group of
the developers into `full_access`.

Compute: the policies work on serverless and on Databricks Runtime 16.4 or above. An older cluster is refused, except for
principals with full access. Try the clusters of `orchestration/_job_clusters/` in dev first.

### Ways around the policies

A mask protects a column, not a copy of its value. The framework closes the ways it knows:

- `_dq_issues`, `_dq_results` and `_load_log` keep rows and messages with values: these columns get the tag `pii`.
- Landing and the files in the Volumes of Landing and `dbx_framework` cannot be protected by a tag. The deploy fails
  with a list when anybody but `full_access` can read them. It revokes nothing. The privilege often comes from a `SELECT` on
  the whole catalog: give it on the schemas of Silver and Gold instead.
- Files sent by a [distribution](distribution.md) hold real values: the recipient is a decision of its config.

### Check it

With two users, one in `pii_readers` and one in no group:

1. Both read a tagged column from the table and from a view on it: a value and NULL.
2. Both read a table with `row_scope`: the rows of the scope and none.
3. Remove the first user from the group and repeat: both get the same.
4. Both try Landing, a Volume and `_dq_issues.row_data`: refused, refused, NULL.

### Switch it off

`"enabled": false` changes nothing that exists, so a wrong setting never opens the data. Remove a policy on purpose:
`DROP POLICY mask_pii ON CATALOG <catalog>;`. Drop the policy before the governed tag it names: without the tag every
query fails. The same goes for `filter_rows` after `row_scopes` was emptied.

## Data Classification

```json
{
  "classification": {"enabled": true, "auto_tag": [], "excluded_schemas": []}
}
```

The deploy switches it on for the catalog. The job `_dbx_framework - [pii_review]` fails every morning with the columns
where Databricks is sure and which have no tag. Tag them in the table file, a Bronze column in its `<table>.pii.json`. A
column with a decision is not listed, also when Databricks disagrees with it. It needs:

- `MANAGE` on the catalog for the identity of the jobs, and `SELECT` on `system.data_classification.results`, which
  only account admins have at first. That table holds sample values, so give it to nobody else.
- serverless compute. The scans are billed, see `billing_origin_product = 'DATA_CLASSIFICATION'` in
  `system.billing.usage`.

Start with an empty `auto_tag` and look at the findings. Then list the kinds you trust, such as
`class.email_address`: Databricks sets these tags itself, and `mask_pii` hides the columns as well. Setting them needs
`APPLY TAG` on the catalog and `ASSIGN` on the tag.
