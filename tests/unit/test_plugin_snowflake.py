"""The snowflake plugin reads with the settings of its environment and loads its libraries only when it connects."""
import json
import subprocess
import sys
from unittest import mock

import pytest

pytest.importorskip("pyspark")

from dbx_framework.connections import snowflake_connection  # noqa: E402
from dbx_framework.core import plugins  # noqa: E402
from dbx_framework.core.plugins import PluginError, Registry, load_plugins  # noqa: E402
from dbx_framework.plugins.source.snowflake.plugin import Snowflake  # noqa: E402
from tests.conftest import ROOT  # noqa: E402


CONNECTOR = "config/dev/connectors/snowflake_spark.json"


def test_it_connects_with_the_settings_of_the_connector_and_reads_the_login_once(all_plugins):
    dbutils, spark = mock.MagicMock(), mock.MagicMock()
    dbutils.secrets.get.side_effect = lambda scope, key: f"{scope}/{key}"
    with mock.patch.object(snowflake_connection, "_dbutils", return_value=dbutils), \
         mock.patch.object(snowflake_connection, "_private_key", return_value="PEM") as private_key:
        read = load_plugins("dev", root=all_plugins).get("snowflake", "source").connect(spark, all_plugins / CONNECTOR)
        first, second = read("SELECT 1"), read("SELECT 2")
    options = spark.read.format.return_value.options
    assert options.call_args.kwargs == {
        "sfURL": "demo.example.com", "sfAccount": "demo-account", "sfWarehouse": "DEMO_WH", "sfDatabase": "DEMODB",
        "sfUser": "demo-scope/login", "pem_private_key": "PEM"}
    [login] = private_key.call_args_list  # once per connection, not per query
    assert login.args[1:] == ("pem", "pem-password")
    query = options.return_value.option
    assert [c.args for c in query.call_args_list] == [("query", "SELECT 1"), ("query", "SELECT 2")]
    assert first is second is query.return_value.load.return_value


@pytest.mark.parametrize("scope", [{}, {"secret_scope": ""}, {"secret_scope": " "}, {"secret_scope": None}])
def test_without_a_secret_scope_it_does_not_connect(scope, all_plugins, tmp_path):
    settings = json.loads((all_plugins / CONNECTOR).read_text(encoding="utf-8"))
    del settings["secret_scope"]
    path = tmp_path / "connector.json"
    path.write_text(json.dumps({**settings, **scope}), encoding="utf-8")
    with mock.patch.object(snowflake_connection, "_dbutils") as dbutils, \
         pytest.raises(ValueError, match="connector.json has no secret_scope: set the name of the secret scope"):
        Snowflake().connect(mock.Mock(), path)
    dbutils.assert_not_called()


def test_settings_of_another_type_are_rejected(tmp_path):
    path = tmp_path / "connector.json"
    path.write_text(json.dumps({"type": "sqlserver", "connection": "c"}), encoding="utf-8")
    with pytest.raises(ValueError, match="expected 'snowflake_spark'"):
        Snowflake().connect(mock.Mock(), path)


def test_loading_the_plugins_does_not_import_cryptography(all_plugins):
    # Every job loads the enabled plugins, the distributions too.
    code = ("import sys\nfrom dbx_framework.core.plugins import load_plugins\n"
            f"load_plugins('dev', root={str(all_plugins)!r})\n"
            "print([m for m in sys.modules if m.startswith('cryptography')])")
    done = subprocess.run([sys.executable, "-c", code], cwd=ROOT, capture_output=True, text=True, check=True)
    assert done.stdout.splitlines()[-1] == "[]"


def test_a_job_reads_through_the_plugin_of_the_environment_of_its_connector_config(monkeypatch):
    registry = mock.Mock()
    load = mock.Mock(return_value=registry)
    monkeypatch.setattr(plugins, "load_plugins", load)
    path = "/Workspace/Users/x/files/config/uat/connectors/snowflake_spark.json"
    assert plugins.connect_source("snowflake", "spark", path) is registry.get.return_value.connect.return_value
    load.assert_called_once_with("uat")
    registry.get.assert_called_once_with("snowflake", "source")
    registry.get.return_value.connect.assert_called_once_with("spark", path)


def test_a_job_says_when_the_plugin_is_off_or_the_environment_is_unknown(monkeypatch):
    monkeypatch.setattr(plugins, "load_plugins", lambda env: Registry())
    with pytest.raises(PluginError, match="'snowflake' is not enabled"):
        plugins.connect_source("snowflake", "spark", ROOT / CONNECTOR)
    with pytest.raises(PluginError, match="not in a folder config/<env>"):
        plugins.connect_source("snowflake", "spark", "/tmp/snowflake_spark.json")
