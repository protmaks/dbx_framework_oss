"""Product lineage walks upstream from the tagged Gold tables; the product tag of the Gold schemas matches the
distributions."""
import json
import re
from types import SimpleNamespace

from dbx_framework.core.layout import schema_files
from dbx_framework.product_lineage import (
    TARGET, existing_edges, gold_products, in_catalog, object_types, products_of, recreate_table, table_ddl, upstream,
)
from tests.conftest import ROOT


SCHEMA_TAGS = {
    "gold_sales": {"layer": "gold", "product": "Sales"},
    "silver_sales": {"layer": "silver_business"},
}


def test_products_are_comma_separated():
    assert products_of(" Sales, Positions ,") == ["Sales", "Positions"]
    assert products_of(None) == []


def test_only_gold_tables_with_a_product_are_roots():
    table_tags = {
        ("gold_sales", "daily_sales"): {"product": "Sales"},
        ("gold_sales", "shared"): {"product": "Sales,Positions"},
        ("gold_sales", "__internal"): {"product": "Sales"},
        ("silver_sales", "sales_order"): {"product": "Sales"},
    }
    assert gold_products(SCHEMA_TAGS, table_tags) == {
        "gold_sales.shared": ["Sales", "Positions"],
        "gold_sales.daily_sales": ["Sales"],
    }


def test_gold_table_without_tags_gets_the_product_of_its_schema():
    tables = [
        ("gold_sales", "daily_sales"),   # recreated: no table tags until the next tag run
        ("gold_sales", "__internal"),
        ("silver_sales", "sales_order"),
    ]
    table_tags = {("gold_sales", "shared"): {"product": "Sales,Positions"}}
    assert gold_products(SCHEMA_TAGS, table_tags, tables) == {
        "gold_sales.shared": ["Sales", "Positions"],
        "gold_sales.daily_sales": ["Sales"],
    }


def test_walk_keeps_shortest_depth_and_stops_at_the_framework_schema():
    edges = [
        ("gold_sales.daily_orders", "gold_sales.daily_sales"),
        ("silver_sales.sales_order", "gold_sales.daily_orders"),
        ("silver_sales.sales_order", "gold_sales.daily_sales"),
        ("bronze_demo.orders_hist", "silver_sales.sales_order"),
        ("lnd_demo.orders_hist", "bronze_demo.__apply_changes_storage_orders_hist"),
        ("bronze_demo.__apply_changes_storage_orders_hist", "bronze_demo.orders_hist"),
        # A cycle must not loop.
        ("silver_sales.sales_order", "bronze_demo.orders_hist"),
        # Every job writes _load_log; through it everything would feed the Gold table.
        ("dbx_framework._load_log", "gold_sales.daily_orders"),
        ("silver_sales.unrelated", "dbx_framework._load_log"),
        # Downstream of the Gold table: not a source.
        ("gold_sales.daily_sales", "dbx_framework._dq_results"),
    ]
    rows = upstream({"gold_sales.daily_sales": ["Sales"]}, edges)
    assert [(t, d) for _, _, t, d in rows] == sorted([
        ("bronze_demo.orders_hist", 2),
        ("gold_sales.daily_orders", 1),
        ("gold_sales.daily_sales", 0),
        ("silver_sales.sales_order", 1),
        ("lnd_demo.orders_hist", 4),
    ])


def test_walk_on_full_names_passes_through_other_catalogs_and_lists_the_catalog_only():
    gold = {"main.gold_sales.daily_sales": ["Sales"]}
    edges = [
        ("main.gold_sales.daily_orders", "main.gold_sales.daily_sales"),
        ("main.silver_sales.sales_order", "main.gold_sales.daily_orders"),
        ("main.bronze_demo.shop__orders_hist", "main.silver_sales.sales_order"),
        ("main.bronze_demo_bkp.shop__orders_hist",
         "main.bronze_demo.shop__orders_hist"),
        # Through another catalog: walked, but only the tables of main are listed.
        ("shared.staging.orders", "main.silver_sales.sales_order"),
        ("main.lnd_demo.orders", "shared.staging.orders"),
        ("main.dbx_framework._load_log", "main.gold_sales.daily_orders"),
    ]
    rows = in_catalog(upstream(gold, edges), "main")
    assert [(g, t, d) for _, g, t, d in rows] == sorted([
        ("gold_sales.daily_sales", "bronze_demo.shop__orders_hist", 3),
        ("gold_sales.daily_sales", "bronze_demo_bkp.shop__orders_hist", 4),
        ("gold_sales.daily_sales", "gold_sales.daily_orders", 1),
        ("gold_sales.daily_sales", "gold_sales.daily_sales", 0),
        ("gold_sales.daily_sales", "silver_sales.sales_order", 2),
        ("gold_sales.daily_sales", "lnd_demo.orders", 4),
    ])


def test_gold_table_without_lineage_is_listed_once_per_product():
    assert upstream({"g.t": ["A", "B"]}, []) == [("A", "g.t", "g.t", 0), ("B", "g.t", "g.t", 0)]


def schema_tags_in_ddl(schema):
    [path] = [p for p in schema_files(ROOT) if p.stem == schema]
    text = path.read_text(encoding="utf-8")
    match = re.search(rf"ALTER SCHEMA {schema} SET TAGS \(([^)]*)\)", text)
    return dict(re.findall(r"'([^']+)'\s*=\s*'([^']*)'", match.group(1))) if match else {}


def test_every_gold_schema_has_a_product():
    paths = sorted((ROOT / "catalog").glob("*/gold_*/gold_*.sql"))
    assert paths
    for path in paths:
        assert products_of(schema_tags_in_ddl(path.stem).get("product")), path


def test_distributed_tables_belong_to_the_product_of_the_distribution():
    paths = sorted((ROOT / "catalog").glob("*/gold_*/distributions/*.json"))
    assert paths
    for path in paths:
        config = json.loads(path.read_text(encoding="utf-8"))
        schema = config["source_table"].split(".")[0]
        assert config["product"] in products_of(schema_tags_in_ddl(schema).get("product")), path


def test_table_is_recreated_from_the_framework_ddl():
    sqls = table_ddl("main")
    assert sqls[0] == "USE CATALOG main"
    assert sqls[1].startswith(f"CREATE OR REPLACE TABLE {TARGET} (")
    assert "  type STRING COMMENT '" in sqls[1]
    assert sqls[2].startswith(f"COMMENT ON TABLE {TARGET} IS")
    assert len(sqls) == 3


def test_object_types_name_plain_tables_table_and_keep_the_other_types():
    rows = [
        ("Silver_Sales", "Sales_Order", "MANAGED"),
        ("lnd_demo", "orders", "EXTERNAL"),
        ("gold_sales", "daily_sales_v", "VIEW"),
        ("gold_sales", "mv", "MATERIALIZED_VIEW"),
        ("bronze_demo", "orders_hist", "STREAMING_TABLE"),
    ]
    assert object_types(rows) == {
        "silver_sales.sales_order": "TABLE",
        "lnd_demo.orders": "TABLE",
        "gold_sales.daily_sales_v": "VIEW",
        "gold_sales.mv": "MATERIALIZED_VIEW",
        "bronze_demo.orders_hist": "STREAMING_TABLE",
    }


def test_dropped_tables_are_neither_listed_nor_walked_through():
    existing = {
        "main.lnd_demo.orders_hist",
        "main.gold_sales.daily_sales",
        "main.silver_sales.sales_order",
        "main.bronze_demo.orders_hist",
    }
    edges = [
        ("main.silver_sales.sales_order", "main.gold_sales.daily_sales"),
        ("main.bronze_demo.orders_hist", "main.silver_sales.sales_order"),
        # Dropped since: its edges stay in table_lineage for the whole window.
        ("main.silver_old.sales_order", "main.gold_sales.daily_sales"),
        ("main.bronze_demo.old_hist", "main.silver_old.sales_order"),
        # Not checked: another catalog and a pipeline internal.
        ("shared.staging.orders", "main.bronze_demo.orders_hist"),
        ("main.lnd_demo.orders_hist", "main.bronze_demo.__apply_changes_storage_orders_hist"),
    ]
    kept = existing_edges(edges, "main", existing)
    assert kept == [edges[0], edges[1], edges[4], edges[5]]
    rows = in_catalog(upstream({"main.gold_sales.daily_sales": ["Sales"]}, kept), "main")
    assert [t for _, _, t, _ in rows] == [
        "bronze_demo.orders_hist", "gold_sales.daily_sales", "silver_sales.sales_order",
    ]


def test_recreate_runs_the_ddl_every_time():
    calls = []
    recreate_table(SimpleNamespace(sql=calls.append), "main")
    assert calls == table_ddl("main")
