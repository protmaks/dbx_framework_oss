"""Runs the DDL of the bundle in one catalog: dbx_framework/ddl/ddl_dbx_framework.sql first, then every
catalog/<layer>/<schema>/<schema>.sql by the name of the schema. Every file is idempotent (IF NOT EXISTS), so a rerun
is a no-op and a new schema needs only its DDL file. {{catalog}} in a file is replaced with --catalog.
Then the table files catalog/<layer>/<schema>/<object>/<object>.sql (dbx_framework/ddl/columns.py): not run as written,
but compared with the catalog, so managed tables are created and only differing comments and tags are altered.
With the plugin governance on, the access policies and Data Classification of config/<env>/governance.json are applied too.
Business models (notebooks catalog/<layer>/<schema>/<model>/<model>.py) are not applied here: each runs in its own job
(dbx_framework/models.py), as a view recreated only when its MODEL_SQL changed, or as a table.
Job: orchestration/framework/dbx_framework__ddl.job.yml, started after every `bundle deploy` by the postdeploy hook in databricks.yml.
"""
import argparse
from pathlib import Path
import re
import sys

# Run as a spark_python_task script: put the bundle root on the path so `dbx_framework.*` resolves.
# Databricks runs the file through exec() without `__file__`; the script path is then argv[0].
ROOT = Path(globals().get("__file__", sys.argv[0])).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from dbx_framework.core import layout  # noqa: E402
from dbx_framework.core.plugins import governance_of  # noqa: E402
from dbx_framework.observability import log  # noqa: E402


FRAMEWORK_DDL = "dbx_framework/ddl/ddl_dbx_framework.sql"
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
# A statement ends with ';' at the end of a line; ';' inside a comment or a line does not split.
_STATEMENT_END = re.compile(r";[ \t]*$", re.MULTILINE)
DISTRIBUTION_FILE_COLUMNS = {
    "volume_path": "Volume folder where the file was archived",
    "source_table": "Gold source table",
    "display_name": "Name of the distribution for people (display_name of its config)",
}
# Name: (type, comment), as in ddl_dbx_framework.sql.
WATERMARK_COLUMNS = {
    "target_id": ("STRING", "Delta id of the target table the watermark was confirmed for; NULL: not checked "
                            "(full_reload, after a reset or a backfill)"),
    "target_version": ("BIGINT", "Delta version of the target table when the watermark was confirmed"),
}


def ddl_files(root):
    """Framework DDL first: schema DDL may rely on it; then the schema files in name order."""
    return [root / FRAMEWORK_DDL] + layout.schema_files(root)


def statements(text, catalog):
    """SQL statements of a DDL file without comment lines, {{catalog}} filled in."""
    if not _IDENTIFIER.match(catalog):
        raise ValueError(f"Unsafe catalog: {catalog!r}")
    body = "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("--"))
    body = body.replace("{{catalog}}", catalog)
    return [s.strip() for s in _STATEMENT_END.split(body) if s.strip()]


def _add_missing_columns(spark, table, wanted):
    """Add the columns of wanted, {name: (type, comment)}, that the table lacks."""
    columns = {field.name.lower() for field in spark.table(table).schema.fields}
    if set(wanted) <= columns:
        return

    from dbx_framework.ddl.columns import sql_string

    for name, (data_type, comment) in wanted.items():
        if name not in columns:
            spark.sql(
                f"ALTER TABLE {table} ADD COLUMNS (`{name}` {data_type} COMMENT {sql_string(comment)})"
            )


def ensure_distribution_file_columns(spark, catalog):
    """Add delivery-log columns missing from an older framework table."""
    _add_missing_columns(spark, f"{catalog}.dbx_framework._distribution_files",
                         {name: ("STRING", comment) for name, comment in DISTRIBUTION_FILE_COLUMNS.items()})


def ensure_watermark_columns(spark, catalog):
    """Add the columns that tie a watermark to its target table to an older state table."""
    _add_missing_columns(spark, f"{catalog}.dbx_framework._load_watermark", WATERMARK_COLUMNS)


def run(spark, catalog, owner_service_principal, *, distribution_env, root=ROOT):
    for path in ddl_files(root):
        for sql in statements(path.read_text(encoding="utf-8"), catalog):
            spark.sql(sql)
        if path == root / FRAMEWORK_DDL:
            ensure_distribution_file_columns(spark, catalog)
            ensure_watermark_columns(spark, catalog)
        log(f"Applied {path.relative_to(root).as_posix()} to {catalog}")
    # Imported here: columns imports statements from this module.
    from dbx_framework.ddl import columns

    governance = governance_of(distribution_env, root)
    if governance:
        # Before the tags: a column that gets the tag pii is masked from that moment.
        governance.protect(spark, catalog, owner_service_principal)
    columns.run(spark, catalog, root)
    if governance:
        # After the table files: they create tables and columns, still empty.
        governance.tag_tables(spark, catalog, root)

    from dbx_framework.distribution_schedule import sync_schedule

    if not re.fullmatch(r"[A-Za-z0-9_-]+", owner_service_principal):
        raise ValueError(f"Unsafe owner_service_principal: {owner_service_principal!r}")
    spark.sql(
        f"ALTER VOLUME {catalog}.dbx_framework.distribution OWNER TO `{owner_service_principal}`"
    )

    sync_schedule(spark, catalog, root, distribution_env)

    if governance:
        # Last: it fails the deploy, everything else is in place by then.
        governance.check_access(spark, catalog, owner_service_principal)


def parse_args(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--connector-env", required=True)
    parser.add_argument("--owner-service-principal", required=True)
    return parser.parse_args(argv)


def main(argv=None):
    from pyspark.sql import SparkSession

    args = parse_args(argv)
    run(
        SparkSession.builder.getOrCreate(),
        args.catalog,
        args.owner_service_principal,
        distribution_env=args.connector_env,
    )


if __name__ == "__main__":
    main()
