"""External lineage: one source object per Landing config of a database loader, linked to its Landing table."""
import json

import pytest

from dbx_framework import lineage


LND = "lnd_demo.shop__orders_hist"
NAME = "snowflake__demodb__shop__orders_hist"


class FakeApi:
    """Records the REST calls; a POST of an object that exists raises AlreadyExists, as the API does."""

    def __init__(self):
        self.calls, self.existing = [], set()

    def do(self, method, path, query=None, body=None):
        from databricks.sdk.errors import AlreadyExists

        self.calls.append((method, path, query, body))
        if method == "POST":
            key = body.get("name") or (body["source"]["external_metadata"]["name"], body["target"]["table"]["name"])
            if key in self.existing:
                raise AlreadyExists("exists")
            self.existing.add(key)


@pytest.fixture
def sources(tmp_path):
    """The sources of a project with one table of a database, one of a file flow and one Bronze table."""
    def write(path, settings):
        path = tmp_path / path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(settings), encoding="utf-8")

    table = {"loader": "snowflake_to_table_history", "source_table": "SHOP.ORDERS_HIST", "target_table": LND}
    write("catalog/01_landing/lnd_demo/shop__orders_hist/shop__orders_hist.json", table)
    write("catalog/01_landing/lnd_demo/files/files.json", {"loader": "volume_to_table"})
    write("catalog/02_bronze/bronze_demo/shop__orders_hist/shop__orders_hist.json", table)
    write("config/dev/connectors/snowflake_spark.json", {
        "database": "DEMODB", "sf_url": "demo.example.com", "sf_account": "demo-account"})
    return lineage.source_catalog(tmp_path, "dev")


def test_only_a_lnd_table_of_a_database_loader_has_a_source(sources):
    [(metadata, target)] = sources
    assert (metadata["name"], target) == (NAME, LND)
    assert (metadata["system_type"], metadata["entity_type"]) == ("SNOWFLAKE", "table")
    assert metadata["url"] == "https://demo.example.com"
    assert metadata["properties"] == {
        "source_table": "DEMODB.SHOP.ORDERS_HIST", "account": "demo-account", "loader": "snowflake_to_table_history",
        "lnd_config": "catalog/01_landing/lnd_demo/shop__orders_hist/shop__orders_hist.json"}


def test_register_creates_object_and_relationship(sources):
    pytest.importorskip("databricks.sdk")
    api = FakeApi()
    assert lineage.register(api, sources, "main", lambda table: True) == [(NAME, f"main.{LND}")]
    assert [(c[0], c[1]) for c in api.calls] == [("POST", lineage.METADATA_API), ("POST", lineage.LINEAGE_API)]


def test_a_second_run_updates_the_object_and_keeps_the_relationship(sources):
    pytest.importorskip("databricks.sdk")
    api = FakeApi()
    lineage.register(api, sources, "main", lambda table: True)
    api.calls.clear()
    assert lineage.register(api, sources, "main", lambda table: True) == [(NAME, f"main.{LND}")]
    assert [(c[0], c[1]) for c in api.calls] == [
        ("POST", lineage.METADATA_API), ("PATCH", f"{lineage.METADATA_API}/{NAME}"), ("POST", lineage.LINEAGE_API)]
    assert api.calls[1][2] == {"update_mask": lineage.UPDATE_MASK}


def test_a_lnd_table_that_does_not_exist_yet_gets_no_relationship(sources):
    pytest.importorskip("databricks.sdk")
    api = FakeApi()
    assert lineage.register(api, sources, "main", lambda table: False) == []
    assert [c[1] for c in api.calls] == [lineage.METADATA_API]
