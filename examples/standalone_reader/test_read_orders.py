"""The reader works from the installed package, with its own libraries only.

Runs in an environment made for it (job standalone_reader of .github/workflows/tests.yml), not with the tests of the
framework: there every library is installed and the source folder is on the path. How to run it: examples/README.md.
"""
import base64
from importlib.util import find_spec
import json
from pathlib import Path
import sys
from types import ModuleType
from unittest import mock

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
import pytest

import dbx_framework
import read_orders


REPOSITORY = Path(__file__).resolve().parents[2]
# Libraries of the other parts of the framework.
UNRELATED = ("pyspark", "databricks", "pandas", "openpyxl", "paramiko", "requests", "yaml")
# Everything of the framework the reader may load. A new line here is a new dependency of the reader.
MODULES = {
    "dbx_framework", "dbx_framework.config", "dbx_framework.config.connectors", "dbx_framework.connections",
    "dbx_framework.connections.snowflake_connection", "dbx_framework.core", "dbx_framework.core.settings",
    "dbx_framework.plugins", "dbx_framework.plugins.source", "dbx_framework.plugins.source.snowflake",
    "dbx_framework.plugins.source.snowflake.plugin",
}


@pytest.fixture
def secrets(monkeypatch):
    """A secret scope with a login made for the test, in place of the one of the cluster; returns the private key."""
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem = key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                            serialization.BestAvailableEncryption(b"key-password")).decode()
    config = json.loads(read_orders.CONNECTOR.read_text(encoding="utf-8"))
    names = config["key_vault"]
    stored = {(config["secret_scope"], names["user"]): "demo-user", (config["secret_scope"], names["private_key"]): pem,
              (config["secret_scope"], names["private_key_password"]): "key-password"}
    runtime = ModuleType("databricks.sdk.runtime")
    runtime.dbutils = mock.Mock()
    runtime.dbutils.secrets.get.side_effect = lambda scope, key: stored[scope, key]
    for name, module in {"databricks": ModuleType("databricks"), "databricks.sdk": ModuleType("databricks.sdk"),
                         "databricks.sdk.runtime": runtime}.items():
        monkeypatch.setitem(sys.modules, name, module)
    return key


def test_the_framework_is_installed_and_not_read_from_the_repository():
    assert Path(dbx_framework.__file__).resolve().parent != REPOSITORY / "dbx_framework"


def test_no_library_of_another_part_is_installed():
    assert [name for name in UNRELATED if find_spec(name)] == []


def test_it_reads_with_the_login_of_the_secret_scope_and_loads_nothing_else(secrets):
    spark = mock.MagicMock()
    rows = read_orders.read_orders(spark)

    spark.read.format.assert_called_once_with("snowflake")
    options = spark.read.format.return_value.options
    body = secrets.private_bytes(serialization.Encoding.DER, serialization.PrivateFormat.PKCS8,
                                 serialization.NoEncryption())
    assert options.call_args.kwargs == {
        "sfURL": "demo.example.com", "sfAccount": "demo-account", "sfWarehouse": "DEMO_WH", "sfDatabase": "DEMODB",
        "sfUser": "demo-user", "pem_private_key": base64.b64encode(body).decode()}
    query = options.return_value.option
    query.assert_called_once_with("query", read_orders.QUERY)
    assert rows is query.return_value.load.return_value

    assert {name for name in sys.modules if name.split(".")[0] == "dbx_framework"} <= MODULES
