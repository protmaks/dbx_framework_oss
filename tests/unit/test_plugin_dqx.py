"""The dqx plugin runs the Bronze DQ, and the DQ job takes it from the plugins of its environment."""
import json
import subprocess
import sys
from unittest import mock

import pytest

pytest.importorskip("pyspark")

from dbx_framework.core import plugins  # noqa: E402
from dbx_framework.core.plugins import PluginError, Registry, read_manifest  # noqa: E402
from dbx_framework.dq.dqx import run_dq  # noqa: E402
from dbx_framework.plugins.quality.dqx.plugin import Dqx  # noqa: E402
from tests.conftest import ROOT  # noqa: E402
from tests.unit.test_bronze_dq import dq_args, run_without_boundary  # noqa: E402


CONNECTOR = str(ROOT / "config" / "dev" / "connectors" / "snowflake_spark.json")


def test_the_manifest_names_the_library_the_dq_jobs_install():
    yaml = pytest.importorskip("yaml")
    path = ROOT / "orchestration" / "_job_clusters" / "dqx_libraries.yml"
    libraries = yaml.safe_load(path.read_text(encoding="utf-8"))["variables"]["dqx_libraries"]["default"]
    manifest = read_manifest(ROOT / "dbx_framework" / "plugins" / "quality" / "dqx")
    assert list(manifest.libraries) == [library["pypi"]["package"] for library in libraries]


def test_it_loads_with_the_snowflake_plugin_switched_off(tmp_path):
    (tmp_path / "config" / "dev").mkdir(parents=True)
    (tmp_path / "config" / "dev" / "plugins.json").write_text('{"enabled": {"dqx": true}}', encoding="utf-8")
    code = ("import sys\nfrom dbx_framework.core.plugins import load_plugins\n"
            f"names = load_plugins('dev', root={str(tmp_path)!r}).names('quality')\n"
            "import dbx_framework.dq.dqx.run_dq\n"
            "print(names, [m for m in sys.modules if m.startswith(('dbx_framework.plugins.source', 'cryptography'))\n"
            "              or m == 'dbx_framework.connections.snowflake_connection'])")
    done = subprocess.run([sys.executable, "-c", code], cwd=ROOT, capture_output=True, text=True, check=True)
    assert done.stdout.splitlines()[-1] == "['dqx'] []"


def test_loading_the_plugins_does_not_import_the_rules(all_plugins):
    # Every job loads the enabled plugins, the distributions too.
    code = ("import sys\nfrom dbx_framework.core.plugins import load_plugins\n"
            f"load_plugins('dev', root={str(all_plugins)!r})\n"
            "print([m for m in sys.modules if m.startswith(('dbx_framework.dq', 'databricks.labs'))])")
    done = subprocess.run([sys.executable, "-c", code], cwd=ROOT, capture_output=True, text=True, check=True)
    assert done.stdout.splitlines()[-1] == "[]"


def test_check_runs_and_persists_the_dq(monkeypatch, tmp_path):
    engine = mock.MagicMock()
    engine.validate_checks.return_value.has_errors = False
    monkeypatch.setattr(run_dq, "make_engine", lambda spark: engine)
    failed, session, _ = run_without_boundary(monkeypatch, tmp_path, lambda args, spark: Dqx().check(spark, args))
    assert failed == {"bronze_load_boundary": "ERROR"}
    rows, _ = session.createDataFrame.call_args.args
    assert rows[0][2] == "DQX"


def job(monkeypatch, tmp_path, failed):
    """Run the DQ job with a check that returns these failed rules; returns the check and the events it caused."""
    registry, seen = Registry(), []
    check = mock.Mock(return_value=([], failed))
    registry.add(read_manifest(ROOT / "dbx_framework" / "plugins" / "quality" / "dqx"), mock.Mock(check=check))
    registry.events.on("check_failed", lambda details: seen.append(dict(details)))
    monkeypatch.setattr(plugins, "load_plugins", {"dev": registry}.__getitem__)
    monkeypatch.setattr(run_dq, "SparkSession", mock.MagicMock())
    error = None
    try:
        run_dq.main(dq_args(tmp_path, "--connector-config", CONNECTOR))
    except RuntimeError as exc:
        error = str(exc)
    return check, seen, error


def test_the_job_passes_when_every_rule_passed(monkeypatch, tmp_path):
    check, seen, error = job(monkeypatch, tmp_path, {})
    [(spark, args)] = [call.args for call in check.call_args_list]
    assert spark is run_dq.SparkSession.builder.getOrCreate.return_value
    assert (args.run_id, args.connector_config) == ("dq1", CONNECTOR)
    assert (seen, error) == ([], None)


def test_the_job_reports_the_failed_rules_and_fails(monkeypatch, tmp_path):
    _, seen, error = job(monkeypatch, tmp_path, {"row_counts": "FAIL"})
    assert seen == [{"table": "bronze_x.s__t", "failed": {"row_counts": "FAIL"}, "catalog": "cat", "run_id": "dq1"}]
    assert error == "DQ failed: {'row_counts': 'FAIL'}"


def test_the_job_says_when_the_plugin_is_switched_off(monkeypatch, tmp_path):
    monkeypatch.setattr(plugins, "load_plugins", lambda env: Registry())
    with pytest.raises(PluginError, match="'dqx' is not enabled"):
        run_dq.main(dq_args(tmp_path, "--connector-config", CONNECTOR))


def test_every_dq_job_passes_a_connector_config_of_its_environment():
    yaml = pytest.importorskip("yaml")
    found = 0
    for path in (ROOT / "orchestration" / "dq" / "bronze").rglob("*.job.yml"):
        for item in ((yaml.safe_load(path.read_text(encoding="utf-8")) or {}).get("resources", {})
                     .get("jobs", {}).values()):
            params = item["tasks"][0]["spark_python_task"]["parameters"]
            assert "${workspace.file_path}/config/${var.connector_env}/connectors/snowflake_spark.json" in params, path
            found += 1
    if found:  # a project whose sources are not in Snowflake has no such jobs and may switch the plugin off
        assert json.loads((ROOT / "config" / "base" / "plugins.json").read_text(encoding="utf-8"))["enabled"]["dqx"]
