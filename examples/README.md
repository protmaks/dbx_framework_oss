# Parts of the framework in another project

[Documentation](../docs/README.md) / Standalone parts

Two small projects. Each installs the framework with pip and uses one part of it, without the other part and without the
`catalog/`, `config/` and `orchestration/` folders of a whole project.

| Example | Part of the framework | Installed with it | Provided by the cluster |
|---|---|---|---|
| [standalone_reader](standalone_reader/) | `dbx_framework.plugins.source.snowflake.plugin`: `Snowflake` | `cryptography` | Spark, `databricks-sdk`, the Snowflake connector for Spark |
| [standalone_validator](standalone_validator/) | `dbx_framework.dq.sql.run_dq`: `find_checks`, `run_check`, `report` | nothing | Spark |

Copy the folder of an example to start a project of your own, and replace the path in its `requirements.txt` with the
address of the repository. Python 3.11 or newer.

## Validator

Runs on your machine, needs Java 17:

```sh
cd examples/standalone_validator
python3.11 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python check_orders.py --sample
```

It makes a table of three rows and checks it: `unique_order_id` passes, `amount_not_negative` finds one row and warns.

On Databricks install the framework only, without `pyspark`, and pass `--catalog <name>`: the script then reads the
table `<name>.silver_sales.sales_order` and writes nothing. How a check file is written:
[dq/README.md](../dq/README.md).

## Reader

Runs on a Databricks cluster that has the Snowflake connector for Spark:

1. Install `requirements.txt` on the cluster.
2. Set the account, the secret scope and the names of the secrets in `connector.json`: the keys are in the
   [README of the plugin](../dbx_framework/plugins/source/snowflake/README.md#settings). The file never holds a secret itself.
3. Set `QUERY` in `read_orders.py` and run the file.

## Tests

Each example has a test that runs in an environment of its own, in GitHub Actions the jobs `standalone_reader` and
`standalone_validator` of [tests.yml](../.github/workflows/tests.yml). It fails when a library of another part is
installed, or when the example loads a module of the framework it did not need before.

In a new virtual environment, not in the one of `requirements-dev.txt`:

```sh
cd examples/standalone_reader
pip install -r requirements.txt "pytest>=8.0,<9.0"
python -m pytest -q
```

The test of the reader has a stand-in for Spark and for the secret scope: it does not connect to Snowflake. The test of
the validator runs a local Spark session, so it needs Java 17.

## What does not work this way

The Snowflake loaders, the distributions and the DQX checks switch plugins on by the `config/` folder next to the code of
the framework, so they need a whole project: see [Architecture](../docs/dbx_framework/architecture.md).
