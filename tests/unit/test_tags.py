"""Table tags copy the schema tags and add entity; only missing or different tags are set."""
import pytest

from dbx_framework.tags import entity_of, plan_tags, set_tags_sql


SCHEMA_TAGS = {
    "bronze_demo": {"layer": "silver_source", "source": "demo"},
    "dbx_framework": {"owner": "platform"},
}
TABLES = [
    ("bronze_demo", "shop__orders_hist", "STREAMING_TABLE"),
    ("bronze_demo", "shop__orders_hist_current", "MATERIALIZED_VIEW"),
    ("bronze_demo", "__apply_changes_storage_x", "MANAGED"),
    ("dbx_framework", "_load_log", "MANAGED"),
]


def test_current_slice_belongs_to_its_entity():
    names = {"a", "a_current", "b_current"}
    assert entity_of("a_current", names) == "a"
    assert entity_of("b_current", names) == "b_current"


def test_untagged_tables_of_layer_schemas_are_planned():
    plan = plan_tags(SCHEMA_TAGS, TABLES, {})
    assert [(t, tags) for _, t, _, tags in plan] == [
        ("shop__orders_hist",
         {"layer": "silver_source", "source": "demo", "entity": "shop__orders_hist"}),
        ("shop__orders_hist_current",
         {"layer": "silver_source", "source": "demo", "entity": "shop__orders_hist"}),
    ]


def test_tagged_tables_are_skipped_and_changed_ones_retagged():
    entity = "shop__orders_hist"
    done = {"layer": "silver_source", "source": "demo", "entity": entity}
    table_tags = {
        ("bronze_demo", entity): {**done, "extra": "kept"},
        ("bronze_demo", f"{entity}_current"): {**done, "layer": "old"},
    }
    plan = plan_tags(SCHEMA_TAGS, TABLES, table_tags)
    assert [t for _, t, _, _ in plan] == [f"{entity}_current"]


@pytest.mark.parametrize("table_type, keyword", [
    ("MANAGED", "TABLE"), ("STREAMING_TABLE", "STREAMING TABLE"), ("MATERIALIZED_VIEW", "MATERIALIZED VIEW"),
])
def test_statement_matches_table_type(table_type, keyword):
    sql = set_tags_sql(table_type, "c.bronze_demo.t", {"layer": "silver_source", "entity": "t"})
    assert sql == f"ALTER {keyword} c.bronze_demo.t SET TAGS ('entity' = 't', 'layer' = 'silver_source')"


def test_unsafe_values_fail():
    with pytest.raises(ValueError):
        set_tags_sql("MANAGED", "c.s.t", {"layer": "x'; DROP"})
    with pytest.raises(ValueError):
        set_tags_sql("MANAGED", "c.s.t;", {"layer": "x"})
