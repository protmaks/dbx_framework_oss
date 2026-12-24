"""Product lineage: every table of the catalog a Gold table of a product is built from, in dbx_framework._product_lineage.

The product of a Gold table is its product tag, copied from the Gold schema DDL (catalog/<layer>/<schema>/<schema>.sql,
ALTER SCHEMA ... SET TAGS ('product' = ...)) to the tables by dbx_framework/tags.py. A table without the tag yet
(new or recreated, before the next tag run) gets the product of its schema. A table of several products has them
comma separated.
The graph is system.access.table_lineage of the last --days days, walked upstream from each Gold table by full
names (catalog.schema.table): the walk may pass through another catalog, only the tables of the catalog are listed.
Edges are selected by full name only, not by the source_table_catalog / target_table_catalog columns. The walk stops at the dbx_framework schema: Gold notebooks read _load_log, which every
job writes, so through it every table of the catalog would look like a source. Tables starting with __ (pipeline
internals) are walked through but not listed. Lineage keeps edges of dropped tables for --days days, so an edge from
or to a table of the catalog missing from information_schema.tables is dropped before the walk: a dropped table is
neither listed nor walked through (tables of other catalogs and __ internals are not checked). type is the kind of
each listed table from information_schema.tables (TABLE for managed and external tables, else VIEW,
MATERIALIZED_VIEW, STREAMING_TABLE, ...). The table is recreated from the framework DDL on every run (CREATE OR
REPLACE), so a changed definition applies without a migration.
Job: orchestration/framework/dbx_framework__product_lineage.job.yml, python_file dbx_framework/product_lineage.py --catalog <catalog>.
"""
import argparse
from pathlib import Path
import sys

# Run as a spark_python_task script: put the bundle root on the path so `dbx_framework.*` resolves.
# Databricks runs the file through exec() without `__file__`; the script path is then argv[0].
sys.path.insert(0, str(Path(globals().get("__file__", sys.argv[0])).resolve().parents[1]))

from dbx_framework.observability import log  # noqa: E402
from dbx_framework.tags import LAYER_TAG, check_identifier  # noqa: E402


PRODUCT_TAG = "product"
GOLD_LAYER = "gold"
TARGET = "dbx_framework._product_lineage"
# Schemas the walk does not enter: framework state read and written by every job, and catalog metadata.
STOP_SCHEMAS = {"dbx_framework", "information_schema"}
DEFAULT_DAYS = 90
# information_schema.tables.table_type of a plain Delta or external table; other types are kept as they are.
PLAIN_TABLE_TYPES = {"MANAGED", "EXTERNAL"}


def products_of(value):
    """'Sales, Stock' -> ['Sales', 'Stock']."""
    return [p.strip() for p in (value or "").split(",") if p.strip()]


def gold_products(schema_tags, table_tags, tables=()):
    """{schema.table: [product]} of the tables of Gold schemas with a product: the table's product tag, else the
    product tag of its schema (a new or recreated table has no tags until the next set_table_tags run).

    schema_tags: {schema: {tag: value}}; table_tags: {(schema, table): {tag: value}}; tables: [(schema, table)] of
    the catalog.
    """
    found = {}
    for schema, table in sorted(set(table_tags) | set(tables)):
        tags = schema_tags.get(schema, {})
        if tags.get(LAYER_TAG) != GOLD_LAYER or table.startswith("__"):
            continue
        products = products_of(table_tags.get((schema, table), {}).get(PRODUCT_TAG)) or products_of(tags.get(PRODUCT_TAG))
        if products:
            found[f"{schema}.{table}"] = products
    return found


def schema_of(name):
    """'dev.silver_sales.sales_order' or 'silver_sales.sales_order' -> 'silver_sales'."""
    return name.split(".")[-2]


def upstream(gold, edges):
    """Rows (product, gold_table, table_name, depth): the Gold table itself at depth 0, then every table it is built
    from with the shortest number of lineage steps. Names are schema.table or catalog.schema.table, the same form in
    gold and edges.

    gold: {name: [product]}; edges: [(source, target)].
    """
    sources = {}
    for src, tgt in edges:
        sources.setdefault(tgt, set()).add(src)
    rows = []
    for gold_table, products in sorted(gold.items()):
        depth = {gold_table: 0}
        frontier = [gold_table]
        while frontier:
            following = []
            for table in frontier:
                for src in sorted(sources.get(table, ())):
                    if src in depth or schema_of(src) in STOP_SCHEMAS:
                        continue
                    depth[src] = depth[table] + 1
                    following.append(src)
            frontier = following
        for table, d in sorted(depth.items(), key=lambda item: (item[1], item[0])):
            if table.split(".")[-1].startswith("__"):
                continue
            rows += [(product, gold_table, table, d) for product in products]
    return sorted(rows)


def in_catalog(rows, catalog):
    """Rows of upstream() on full names -> the rows whose table is in the catalog, names as schema.table."""
    prefix = f"{catalog}."
    return sorted(
        (p, g[len(prefix):], t[len(prefix):], d) for p, g, t, d in rows if g.startswith(prefix) and t.startswith(prefix)
    )


def object_types(rows):
    """[(schema, table, table_type)] of information_schema.tables -> {schema.table: type}.

    MANAGED and EXTERNAL -> TABLE; VIEW, MATERIALIZED_VIEW, STREAMING_TABLE, FOREIGN, ... unchanged.
    """
    return {
        f"{schema}.{table}".lower(): "TABLE" if (kind or "").upper() in PLAIN_TABLE_TYPES else kind
        for schema, table, kind in rows
    }


def existing_edges(edges, catalog, existing):
    """Edges whose ends in the catalog both exist: lineage keeps edges of dropped tables for its whole window.

    edges: [(source, target)] of lowercase full names; existing: {catalog.schema.table} of information_schema.tables.
    Names of other catalogs and pipeline internals (__...) are not in information_schema.tables and are kept.
    """
    prefix = f"{catalog}."

    def alive(name):
        return not name.startswith(prefix) or name.split(".")[-1].startswith("__") or name in existing

    return [(src, tgt) for src, tgt in edges if alive(src) and alive(tgt)]


def table_ddl(catalog):
    """The statements of the framework DDL that create TARGET, after its USE CATALOG, as CREATE OR REPLACE: the table
    keeps one definition and every run starts from an empty table of that definition."""
    from dbx_framework.ddl.run_ddl import FRAMEWORK_DDL, ROOT, statements

    sqls = statements((ROOT / FRAMEWORK_DDL).read_text(encoding="utf-8"), catalog)
    create = f"CREATE TABLE IF NOT EXISTS {TARGET}"
    return [s.replace(create, f"CREATE OR REPLACE TABLE {TARGET}", 1)
            for s in sqls if s.upper().startswith("USE CATALOG ") or TARGET in s]


def recreate_table(spark, catalog):
    """Recreates TARGET from the framework DDL: new or changed columns and comments apply on the next run."""
    for sql in table_ddl(catalog):
        spark.sql(sql)


def run(spark, catalog, days=DEFAULT_DAYS):
    catalog = check_identifier(catalog)
    days = int(days)
    info = f"{catalog}.information_schema"
    schema_tags = {}
    for r in spark.sql(f"SELECT schema_name, tag_name, tag_value FROM {info}.schema_tags").collect():
        schema_tags.setdefault(r["schema_name"], {})[r["tag_name"]] = r["tag_value"]
    table_tags = {}
    for r in spark.sql(
        f"SELECT schema_name, table_name, tag_name, tag_value FROM {info}.table_tags WHERE tag_name = '{PRODUCT_TAG}'"
    ).collect():
        table_tags.setdefault((r["schema_name"], r["table_name"]), {})[r["tag_name"]] = r["tag_value"]
    table_rows = spark.sql(f"SELECT table_schema, table_name, table_type FROM {info}.tables").collect()
    tables = [(r["table_schema"], r["table_name"]) for r in table_rows]
    gold = gold_products(schema_tags, table_tags, tables)
    if not gold:
        gold_schemas = {s: t for s, t in schema_tags.items() if t.get(LAYER_TAG) == GOLD_LAYER}
        counts = {s: sum(1 for schema, _ in tables if schema == s) for s in gold_schemas}
        log(f"No Gold table of {catalog} has a {PRODUCT_TAG} tag, on the table or its schema: {TARGET} is emptied. "
            f"Schemas with {LAYER_TAG}={GOLD_LAYER} and their tags: {gold_schemas}; tables per Gold schema in "
            f"{info}.tables: {counts}. A schema without {PRODUCT_TAG}: run _dbx_framework - [ddl].")

    # Full names in every catalog: the walk may pass through another catalog; in_catalog keeps the tables of this one.
    all_edges = [
        (r["src"].lower(), r["tgt"].lower())
        for r in spark.sql(f"""
            SELECT DISTINCT source_table_full_name AS src, target_table_full_name AS tgt
            FROM system.access.table_lineage
            WHERE source_table_full_name IS NOT NULL
              AND target_table_full_name IS NOT NULL
              AND source_table_full_name <> target_table_full_name
              AND event_date >= current_date() - INTERVAL {days} DAYS
        """).collect()
    ]
    existing = {f"{catalog}.{schema}.{table}".lower() for schema, table in tables}
    edges = existing_edges(all_edges, catalog, existing)
    if len(edges) < len(all_edges):
        log(f"{len(all_edges) - len(edges)} lineage edges from or to dropped tables of {catalog} ignored")
    gold_full = {f"{catalog}.{g}": products for g, products in gold.items()}
    into_gold = sum(1 for _, tgt in edges if tgt in gold_full)
    if gold and not into_gold:
        log(f"No lineage edge of {days} days ends at a Gold table of {catalog}: only the Gold tables are listed. "
            f"Check that the run identity reads system.access.table_lineage and that the Gold jobs ran.")
    rows = in_catalog(upstream(gold_full, edges), catalog)

    layers = [(f"{s}.", tags.get(LAYER_TAG)) for s, tags in schema_tags.items()]
    types = object_types((r["table_schema"], r["table_name"], r["table_type"]) for r in table_rows)
    data = [(p, g, t, types.get(t.lower()), next((layer for s, layer in layers if t.startswith(s)), None), d)
            for p, g, t, d in rows]
    spark.createDataFrame(
        data, "product STRING, gold_table STRING, table_name STRING, type STRING, layer STRING, depth INT"
    ).createOrReplaceTempView("product_lineage")
    # Recreated after the reads: a failed read leaves the previous rows in place.
    recreate_table(spark, catalog)
    spark.sql(f"""
        INSERT INTO {catalog}.{TARGET} (product, gold_table, table_name, type, layer, depth, refreshed_at)
        SELECT product, gold_table, table_name, type, layer, depth, current_timestamp() AS refreshed_at
        FROM product_lineage
    """)
    products = sorted({p for p, *_ in rows})
    log(f"{len(gold)} Gold tables of products {products}, {len(edges)} lineage edges of {days} days "
        f"({into_gold} into the Gold tables): {len(rows)} rows in {catalog}.{TARGET}")
    return rows


def parse_args(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--days", type=int, default=DEFAULT_DAYS, help="lineage events of the last days to use")
    return parser.parse_args(argv)


def main(argv=None):
    from pyspark.sql import SparkSession

    args = parse_args(argv)
    run(SparkSession.builder.getOrCreate(), args.catalog, args.days)


if __name__ == "__main__":
    main()
