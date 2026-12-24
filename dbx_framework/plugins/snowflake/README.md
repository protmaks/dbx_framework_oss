# snowflake

Reads from Snowflake with the Spark connector. Kind: `source`. The Bronze DQ and the loaders
`snowflake_to_table_history` and `snowflake_to_volume` read through it.

## Settings

The plugin has no settings file of its own. It reads the connector config the job passes,
`config/<env>/connectors/snowflake_spark.json`, set by every environment for itself:

| Key | Required | Meaning |
|---|---|---|
| `type` | yes | `snowflake_spark` |
| `sf_url`, `sf_account`, `sf_warehouse`, `database` | yes | account, warehouse and database |
| `key_vault` | yes | names of the secrets: `user`, `private_key`, `private_key_password` |
| `secret_scope` | yes | secret scope that holds the secrets of `key_vault` |
| `schema` | no | default schema of the queries |

## Use

```python
from dbx_framework.core.plugins import connect_source

read = connect_source("snowflake", spark, "/Workspace/.../files/config/dev/connectors/snowflake_spark.json")
df = read("SELECT COUNT(*) AS N FROM SHOP.ORDERS_HIST")
```

- `connect_source` takes the environment from the path of the connector config; the plugin must be enabled there.
- `connect` reads the login from the secret scope once; `read(query)` runs the query inside Snowflake and returns a
  DataFrame.
- The cluster needs the Snowflake connector for Spark. `cryptography` is imported only by `connect`, so jobs that do
  not read Snowflake do not need it.

The connection is made by `dbx_framework/connections/snowflake_connection.py`.
