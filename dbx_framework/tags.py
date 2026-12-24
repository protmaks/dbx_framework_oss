"""Unity Catalog tags of tables: the tags of their schema (set in catalog/<layer>/<schema>/<schema>.sql) plus entity.

UC tables do not inherit schema tags, so each table gets a copy; the schema DDL stays the only place where layer,
source and domain are defined. Covers every schema of the catalog tagged with layer and alters only tables whose
tags are missing or differ, so a rerun is a no-op. Entity is the table name; <x>_current of a pipeline gets the
entity of <x>. Tables starting with __ (pipeline internals) are skipped.
Job: orchestration/framework/dbx_framework__set_table_tags.job.yml, python_file dbx_framework/tags.py --catalog <catalog>.
"""
import argparse
from pathlib import Path
import re
import sys

# Run as a spark_python_task script: put the bundle root on the path so `dbx_framework.*` resolves.
# Databricks runs the file through exec() without `__file__`; the script path is then argv[0].
sys.path.insert(0, str(Path(globals().get("__file__", sys.argv[0])).resolve().parents[1]))

from dbx_framework.observability import log  # noqa: E402


LAYER_TAG = "layer"
CURRENT_SUFFIX = "_current"
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_TAG_VALUE = re.compile(r"^[A-Za-z0-9_.,:/\- ]*$")
# information_schema.tables.table_type -> object keyword of ALTER ... SET TAGS.
ALTER_KEYWORD = {
    "MANAGED": "TABLE",
    "EXTERNAL": "TABLE",
    "STREAMING_TABLE": "STREAMING TABLE",
    "MATERIALIZED_VIEW": "MATERIALIZED VIEW",
    "VIEW": "VIEW",
}


def check_identifier(value):
    if not _IDENTIFIER.match(value):
        raise ValueError(f"Unsafe identifier: {value!r}")
    return value


def check_tag(name, value):
    if not _IDENTIFIER.match(name) or not _TAG_VALUE.match(value):
        raise ValueError(f"Unsafe tag: {name!r} = {value!r}")


def entity_of(table, tables_of_schema):
    """<x>_current published next to <x> belongs to entity <x>; any other table is its own entity."""
    base = table[: -len(CURRENT_SUFFIX)]
    return base if table.endswith(CURRENT_SUFFIX) and base in tables_of_schema else table


def set_tags_sql(table_type, table, tags):
    """ALTER statement setting tags on catalog.schema.table of the given information_schema table_type."""
    if table_type not in ALTER_KEYWORD:
        raise ValueError(f"Cannot tag {table}: unsupported table type {table_type}")
    for part in table.split("."):
        check_identifier(part)
    for name, value in tags.items():
        check_tag(name, value)
    pairs = ", ".join(f"'{name}' = '{value}'" for name, value in sorted(tags.items()))
    return f"ALTER {ALTER_KEYWORD[table_type]} {table} SET TAGS ({pairs})"


def plan_tags(schema_tags, tables, table_tags):
    """Tables to tag: [(schema, table, table_type, tags)].

    schema_tags: {schema: {tag: value}}, only schemas with a layer tag are considered;
    tables: [(schema, table, table_type)]; table_tags: {(schema, table): {tag: value}} currently set.
    """
    names = {}
    for schema, table, _ in tables:
        names.setdefault(schema, set()).add(table)
    plan = []
    for schema, table, table_type in sorted(tables):
        if LAYER_TAG not in schema_tags.get(schema, {}) or table.startswith("__"):
            continue
        tags = {**schema_tags[schema], "entity": entity_of(table, names[schema])}
        current = table_tags.get((schema, table), {})
        if any(current.get(k) != v for k, v in tags.items()):
            plan.append((schema, table, table_type, tags))
    return plan


def run(spark, catalog):
    catalog = check_identifier(catalog)
    info = f"{catalog}.information_schema"
    schema_tags = {}
    for r in spark.sql(f"SELECT schema_name, tag_name, tag_value FROM {info}.schema_tags").collect():
        schema_tags.setdefault(r["schema_name"], {})[r["tag_name"]] = r["tag_value"]
    schemas = sorted(s for s, tags in schema_tags.items() if LAYER_TAG in tags)
    if not schemas:
        log(f"No schema of {catalog} has a {LAYER_TAG} tag: nothing to tag")
        return []
    in_list = ", ".join(f"'{check_identifier(s)}'" for s in schemas)
    tables = [
        (r["table_schema"], r["table_name"], r["table_type"])
        for r in spark.sql(
            f"SELECT table_schema, table_name, table_type FROM {info}.tables WHERE table_schema IN ({in_list})"
        ).collect()
    ]
    table_tags = {}
    for r in spark.sql(
        f"SELECT schema_name, table_name, tag_name, tag_value FROM {info}.table_tags WHERE schema_name IN ({in_list})"
    ).collect():
        table_tags.setdefault((r["schema_name"], r["table_name"]), {})[r["tag_name"]] = r["tag_value"]

    plan = plan_tags(schema_tags, tables, table_tags)
    for schema, table, table_type, tags in plan:
        spark.sql(set_tags_sql(table_type, f"{catalog}.{schema}.{table}", tags))
        log(f"Tagged {catalog}.{schema}.{table}: {tags}")
    log(f"Schemas {schemas}: {len(tables)} tables, {len(plan)} tagged")
    return plan


def parse_args(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    return parser.parse_args(argv)


def main(argv=None):
    from pyspark.sql import SparkSession

    args = parse_args(argv)
    run(SparkSession.builder.getOrCreate(), args.catalog)


if __name__ == "__main__":
    main()
