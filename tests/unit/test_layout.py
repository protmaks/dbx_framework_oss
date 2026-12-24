"""The folders of catalog/: a schema is found by its name in the layer folders, and is in the folder of its layer."""
import json

import pytest

from dbx_framework import lineage
from dbx_framework.core import layout
from dbx_framework.ddl import columns, run_ddl
from tests.conftest import ROOT


# The schemas a layer folder holds, by the first word of their name.
LAYERS = {"lnd": "01_landing", "bronze": "02_bronze", "silver": "03_silver", "gold": "04_gold"}
SCHEMAS = ("lnd_demo", "bronze_demo", "silver_sales", "gold_sales")


@pytest.fixture
def project(tmp_path):
    """A project with one schema in every layer; (root, folder of a schema)."""
    def folder(schema):
        return tmp_path / "catalog" / LAYERS[schema.split("_")[0]] / schema

    def write(schema, path, text=""):
        path = folder(schema) / path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")

    for schema in SCHEMAS:
        write(schema, f"{schema}.sql")
        (folder(schema).parent / "__pycache__").mkdir()  # the same name in every layer
    # Outside the layer folders: left in the workspace by an older deploy. The first has the name of a real schema.
    for old in ("silver_sales", "lnd_old"):
        for name, suffix in ((old, ".sql"), ("t", ".sql"), ("t", ".json"), ("t", ".py")):
            path = tmp_path / "catalog" / old / ("" if name == old else name) / f"{name}{suffix}"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("", encoding="utf-8")
    write("lnd_demo", "shop__orders_hist/shop__orders_hist.json", json.dumps({
        "loader": "snowflake_to_table_history", "source_table": "SHOP.ORDERS_HIST",
        "target_table": "lnd_demo.shop__orders_hist"}))
    write("bronze_demo", "shop__orders_hist/shop__orders_hist.json", "{}")
    write("bronze_demo", "shop__orders_hist/shop__orders_hist.sql")
    write("bronze_demo", "bronze_demo__shop.py")  # a notebook shared by the tables of the schema
    write("silver_sales", "sales_order/sales_order.sql")
    write("silver_sales", "sales_order/sales_order.py")
    write("silver_sales", "sales_order/notes.sql")
    write("gold_sales", "daily_sales/daily_sales.sql")
    write("gold_sales", "distributions/daily_sales_partner_sftp.json", "{}")
    return tmp_path, folder


def test_schemas_are_listed_by_name_whatever_their_layer(project):
    root, folder = project
    names = sorted(SCHEMAS)
    assert layout.schema_dirs(root) == [folder(name) for name in names]
    assert run_ddl.ddl_files(root) == [
        root / run_ddl.FRAMEWORK_DDL, *(folder(name) / f"{name}.sql" for name in names)]


def test_the_files_of_the_tables(project):
    root, folder = project
    found = columns.files(root)
    assert [columns.object_name(path) for path in found] == [
        "bronze_demo.shop__orders_hist", "gold_sales.daily_sales", "silver_sales.sales_order"]
    for path in found:
        assert columns.file_of(columns.object_name(path), root) == path
        assert layout.object_of(path.as_posix()) == columns.object_name(path)
    assert layout.object_files(root, ".py") == [folder("silver_sales") / "sales_order" / "sales_order.py"]


def test_a_missing_table_or_schema_has_no_file(project):
    root, _ = project
    assert not columns.file_of("silver_sales.other", root).exists()
    assert not columns.file_of("silver_other.other", root).exists()
    assert columns.sync_object(None, "main", "silver_other.other", root) is None


def test_the_sources_are_read_from_the_lnd_schemas_only(project):
    root, folder = project
    (root / "config" / "dev" / "connectors").mkdir(parents=True)
    (root / "config" / "dev" / "connectors" / "snowflake_spark.json").write_text(json.dumps(
        {"database": "DEMO", "sf_url": "demo.example.com", "sf_account": "demo"}), encoding="utf-8")
    [(metadata, target)] = lineage.source_catalog(root, "dev")
    assert (metadata["name"], target) == ("snowflake__demo__shop__orders_hist", "lnd_demo.shop__orders_hist")
    path = folder("lnd_demo") / "shop__orders_hist" / "shop__orders_hist.json"
    assert metadata["properties"]["lnd_config"] == path.relative_to(root).as_posix()


def test_a_schema_in_two_folders_is_an_error(tmp_path):
    for folder in ("02_bronze/silver_sales", "03_silver/silver_sales"):
        (tmp_path / "catalog" / folder).mkdir(parents=True)
    with pytest.raises(ValueError, match="Schema silver_sales is in two folders"):
        layout.schema_dirs(tmp_path)


@pytest.mark.parametrize("path, name", [
    ("/Workspace/b/files/catalog/03_silver/silver_sales/sales_order/sales_order.py", "silver_sales.sales_order"),
    ("catalog/03_silver/silver_sales/sales_order/sales_order", "silver_sales.sales_order"),
    ("catalog/silver_sales/sales_order/sales_order", None),  # no layer
    ("/Workspace/b/files/catalog/silver_sales/sales_order/sales_order.py", None),
    ("/Workspace/b/files/catalog/03_silver/silver_sales/silver_sales.sql", None),
    ("catalog/03_silver/silver_sales/sales_order/other.py", None),
    ("catalog/03_silver/silver_sales/silver_sales.sql", None),
    ("catalog/02_bronze/bronze_demo/bronze_demo__shop.py", None),
    ("catalog/layer/silver_sales/sales_order/sales_order.py", None),  # not a layer: no number
    ("dq/03_silver/silver_sales/sales_order/sales_order.sql", None),
    ("silver_sales/sales_order/sales_order.py", None),
    ("sales_order.py", None),
    ("", None),
])
def test_the_table_of_a_path(path, name):
    assert layout.object_of(path) == name


def test_every_schema_of_the_bundle_is_in_the_folder_of_its_layer():
    # The folders themselves, not schema_dirs(): it skips a schema outside the layers, and its DDL would never run.
    def folders(path):
        return [p for p in path.iterdir() if p.is_dir() and not p.name.startswith((".", "__"))]

    layers = folders(ROOT / "catalog")
    assert layers and {p.name for p in layers} <= set(LAYERS.values()), "catalog/ holds the layer folders only"
    wrong = [f"{layer.name}/{schema.name}" for layer in layers for schema in folders(layer)
             if LAYERS.get(schema.name.split("_")[0]) != layer.name]
    assert not wrong, f"Move to the folder of the layer: {wrong}"


def test_every_schema_of_the_bundle_has_its_ddl():
    folders = layout.schema_dirs(ROOT)
    assert folders and [path.parent for path in layout.schema_files(ROOT)] == folders
