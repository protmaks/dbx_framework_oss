"""External lineage in Unity Catalog: the source table of each Landing table, so the lineage graph starts at the source.

UC lineage covers UC catalog only: a read through the Spark Snowflake connector is not captured. Each Landing config
(catalog/<layer>/lnd_<source>/<entity>/<entity>.json) of a database loader gives one source table, registered as an
external metadata object of the metastore (name <system>__<database>__<schema>__<table>), and one relationship
from it to <catalog>.<target_table>. Idempotent: an existing object is updated, an existing relationship kept.
A Landing table that does not exist yet is skipped; it gets its relationship on a run after its first load.
Needs CREATE EXTERNAL METADATA on the metastore (and MODIFY on the Landing tables) for the job identity.
Calls the REST API through the SDK api_client, so any SDK version of the runtime works.
Job: orchestration/framework/dbx_framework__external_lineage.job.yml.
"""
import argparse
from pathlib import Path
import sys

# Run as a spark_python_task script: put the bundle root on the path so `dbx_framework.*` resolves.
# Databricks runs the file through exec() without `__file__`; the script path is then argv[0].
ROOT = Path(globals().get("__file__", sys.argv[0])).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from dbx_framework.config.configs import read_json  # noqa: E402
from dbx_framework.core import layout  # noqa: E402
from dbx_framework.core.settings import read_settings  # noqa: E402
from dbx_framework.observability import log  # noqa: E402


METADATA_API = "/api/2.0/lineage-tracking/external-metadata"
LINEAGE_API = "/api/2.0/lineage-tracking/external-lineage"
# Loader -> (UC system_type, connector config file in config/<env>/connectors/). A loader not listed has no
# database source (file flows) and gets no external lineage.
SOURCE_SYSTEMS = {
    "snowflake_to_table_history": ("SNOWFLAKE", "snowflake_spark.json"),
}
# Fields of an existing external metadata object that a run overwrites.
UPDATE_MASK = "url,description,properties"


def source_catalog(root, connector_env):
    """[(external metadata dict, target_table)] for every Landing config of a database loader."""
    found = []
    for path in layout.object_files(root, ".json"):
        if not path.parent.parent.name.startswith("lnd_"):
            continue
        config = read_json(path)
        if config.get("loader") not in SOURCE_SYSTEMS:
            continue
        system_type, connector_file = SOURCE_SYSTEMS[config["loader"]]
        connector = read_settings(Path(root, "config", connector_env, "connectors", connector_file))
        source = f"{connector['database']}.{config['source_table']}"
        name = f"{system_type}__{source}".lower().replace(".", "__")
        metadata = {
            "name": name,
            "system_type": system_type,
            "entity_type": "table",
            "url": f"https://{connector['sf_url']}",
            "description": f"{source}, loaded into {config['target_table']} by {config['loader']}",
            "properties": {
                "source_table": source, "account": connector["sf_account"], "loader": config["loader"],
                "lnd_config": Path(path).relative_to(root).as_posix(),
            },
        }
        found.append((metadata, config["target_table"]))
    return found


def register(api, sources, catalog, table_exists):
    """Create or update each external metadata object and its relationship to the Landing table.

    api: the SDK ApiClient (do(method, path, query=, body=)); table_exists(full_name) -> bool.
    Returns the relationships created or kept: [(metadata name, full table name)].
    """
    from databricks.sdk.errors import AlreadyExists, ResourceAlreadyExists

    exists = (AlreadyExists, ResourceAlreadyExists)
    linked = []
    for metadata, target_table in sources:
        try:
            api.do("POST", METADATA_API, body=metadata)
            log(f"Created external metadata {metadata['name']}")
        except exists:
            api.do("PATCH", f"{METADATA_API}/{metadata['name']}", query={"update_mask": UPDATE_MASK}, body=metadata)
        table = f"{catalog}.{target_table}"
        if not table_exists(table):
            log(f"Skipped {metadata['name']} -> {table}: the table does not exist yet")
            continue
        relationship = {
            "source": {"external_metadata": {"name": metadata["name"]}},
            "target": {"table": {"name": table}},
        }
        try:
            api.do("POST", LINEAGE_API, body=relationship)
            log(f"Linked {metadata['name']} -> {table}")
        except exists:
            pass
        linked.append((metadata["name"], table))
    log(f"{len(sources)} sources, {len(linked)} linked to {catalog}")
    return linked


def parse_args(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--connector-env", required=True, help="dev, uat or prd: config/<env>/connectors/")
    return parser.parse_args(argv)


def main(argv=None):
    from pyspark.sql import SparkSession

    from dbx_framework.connections.workspace_client import workspace_client

    args = parse_args(argv)
    spark = SparkSession.builder.getOrCreate()
    register(workspace_client().api_client, source_catalog(ROOT, args.connector_env), args.catalog,
             spark.catalog.tableExists)


if __name__ == "__main__":
    main()
