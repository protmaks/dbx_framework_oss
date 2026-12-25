"""Command line shared by the load modules in dbx_framework/loads.

Every load module is its own spark_python_task entry point (python_file: dbx_framework/loads/<loader>.py),
so the Job task itself shows which code runs. The task passes the dataset config
catalog/<layer>/<schema>/<table>/<table>.json; its "loader" key must name the same module (or list it, when one
config serves several tasks), so a config wired to the wrong task fails before any data is read.
Keys each loader reads from the config:
  snowflake_to_table_history:     the stage config itself (stage lnd, see dbx_framework/config/configs.py)
  snowflake_to_volume:            source_table, landing_path
  volume_to_table:                landing_path, target_table;
                                  optional file_format (default parquet), autoloader_options, file_log_table
  excel_to_table:                 landing_path, target_table, columns (names of the sheet columns from A on);
                                  optional sheet_name (default the first sheet), autoloader_options, file_log_table
  table_to_table:                 source_table, target_table, contract
String values may use {catalog} and {run_id}. Each load writes its outcome to dbx_framework._load_log, see
dbx_framework/observability.py.
Streaming loaders keep their state in the checkpoint folder of their target table, see checkpoint_path().
"""
import argparse

from dbx_framework.config.configs import read_json


CHECKPOINT_ROOT = "dbx_framework/checkpoints"


def parse_args(argv=None, connector=False, backfill=False, dq=False, environment=False):
    """Arguments of a load task; connector adds the Snowflake-only argument, dq the DQ ones, environment the one of a
    loader that asks for a plugin."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True, help="catalog/<layer>/<schema>/<table>/<table>.json")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--run-id", required=True)
    if connector:
        parser.add_argument("--connector-config", required=True)
    if environment:
        parser.add_argument("--connector-env", required=True, help="dev, uat or prd: config/<env>/plugins.json")
    if backfill:
        parser.add_argument("--backfill-from", default="", help="rewind history watermark before this timestamp")
    if dq:
        parser.add_argument("--bronze-config", required=True,
                            help="catalog/<layer>/<bronze schema>/<table>/<table>.json: the Bronze table checked")
        parser.add_argument("--dq-config", default="", help="dq/<bronze schema>/<table>/dqx.json: the DQ settings")
        parser.add_argument("--period-from", default="", help="first day (YYYY-MM-DD) of the counts and the sample")
        parser.add_argument("--period-to", default="", help="last day (YYYY-MM-DD); empty: the DQ window")
        parser.add_argument("--sample-bucket", default="", help="sample bucket to compare; empty: the day's bucket")
    return parser.parse_args(argv)


def read_load_config(args, loader):
    """Read the dataset config and fail fast when it belongs to another loader."""
    config = read_json(args.config)
    loaders = config.get("loader")
    if loader not in (loaders if isinstance(loaders, list) else [loaders]):
        raise ValueError(
            f"Load config {args.config} is for loader {loaders!r}, but this task runs {loader}"
        )
    return config


def resolve(config, key, args):
    """Read a config value and fill in the {catalog} and {run_id} placeholders."""
    return config[key].format(catalog=args.catalog, run_id=args.run_id)


def checkpoint_path(config, args):
    """Checkpoint folder of the flow writing config target_table: one flow per target table.

    <layer_schema>.<source_schema>__<table> -> /Volumes/<catalog>/dbx_framework/checkpoints/<layer_schema>/<source_schema>/<table>.
    Renaming the target table therefore starts the flow from an empty checkpoint, that is a full reload.
    """
    schema, table = config["target_table"].split(".")
    return f"/Volumes/{args.catalog}/{CHECKPOINT_ROOT}/{schema}/{table.replace('__', '/', 1)}"
