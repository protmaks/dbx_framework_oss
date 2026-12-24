"""Tests for the load task entry points and the shipped load configs."""
import importlib
from pathlib import Path

import pytest


pytest.importorskip("pyspark")

from dbx_framework.loads import cli  # noqa: E402
from dbx_framework.loads.table_to_table import contract_schema  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
LOADER_KEYS = {
    "snowflake_to_table_history": ("target_table",),
    "snowflake_to_volume": ("source_table", "landing_path"),
    "volume_to_table": ("landing_path", "target_table"),
    "excel_to_table": ("landing_path", "target_table", "columns"),
    "table_to_table": ("source_table", "target_table", "contract"),
}
STREAMING_LOADERS = {"volume_to_table", "excel_to_table", "table_to_table"}


def _load_tasks():
    """Yield (loader module name, arguments) of every shipped Job task that runs a dbx_framework/loads module."""
    yaml = pytest.importorskip("yaml")
    for path in sorted((ROOT / "orchestration").rglob("*.job.yml")):
        # A disabled job file is all comments.
        resources = (yaml.safe_load(path.read_text(encoding="utf-8")) or {}).get("resources", {})
        for job in resources.get("jobs", {}).values():
            for task in job["tasks"]:
                python_file = task.get("spark_python_task", {}).get("python_file", "")
                if "/dbx_framework/loads/" in python_file:
                    argv = [str(a).replace("${workspace.file_path}", str(ROOT)) for a in task["spark_python_task"]["parameters"]]
                    yield Path(python_file).stem, argv


def test_shipped_load_tasks_are_valid():
    tasks = list(_load_tasks())
    # Every shipped loader is known; a framework loader may have no dataset yet (file based flows).
    assert {loader for loader, _ in tasks} <= set(LOADER_KEYS)
    for loader, argv in tasks:
        args = importlib.import_module(f"dbx_framework.loads.{loader}").parse_args(argv)
        config = cli.read_load_config(args, loader)
        assert all(k in config for k in LOADER_KEYS[loader]), args.config
        if "contract" in config:
            assert contract_schema(config["contract"]).fields


def test_config_of_another_loader_is_rejected(tmp_path):
    config = tmp_path / "x.json"
    config.write_text('{"loader": "volume_to_table"}', encoding="utf-8")
    args = cli.parse_args(["--config", str(config), "--catalog", "c", "--run-id", "1"])
    with pytest.raises(ValueError, match="is for loader 'volume_to_table', but this task runs snowflake_to_volume"):
        cli.read_load_config(args, "snowflake_to_volume")


def test_config_may_serve_several_loaders(tmp_path):
    config = tmp_path / "x.json"
    config.write_text('{"loader": ["snowflake_to_volume", "volume_to_table"]}', encoding="utf-8")
    args = cli.parse_args(["--config", str(config), "--catalog", "c", "--run-id", "1"])
    assert cli.read_load_config(args, "volume_to_table")["loader"] == ["snowflake_to_volume", "volume_to_table"]
    with pytest.raises(ValueError, match="but this task runs table_to_table"):
        cli.read_load_config(args, "table_to_table")


def test_every_flow_has_its_own_checkpoint():
    paths = []
    for loader, argv in _load_tasks():
        args = importlib.import_module(f"dbx_framework.loads.{loader}").parse_args(argv)
        if loader in STREAMING_LOADERS:
            paths.append(cli.checkpoint_path(cli.read_load_config(args, loader), args))
    assert len(paths) == len(set(paths))


def test_checkpoint_path_follows_target_table():
    args = cli.parse_args(["--config", "c.json", "--catalog", "main", "--run-id", "42"])
    assert cli.checkpoint_path({"target_table": "lnd_demo.shop__orders_hist"}, args) == (
        "/Volumes/main/dbx_framework/checkpoints/lnd_demo/shop/orders_hist"
    )
    assert cli.checkpoint_path({"target_table": "lnd_demo.plain"}, args) == (
        "/Volumes/main/dbx_framework/checkpoints/lnd_demo/plain"
    )


def test_resolve_fills_placeholders():
    args = cli.parse_args(["--config", "c.json", "--catalog", "main", "--run-id", "42"])
    config = {"target_path": "/Volumes/{catalog}/lnd/x/{run_id}"}
    assert cli.resolve(config, "target_path", args) == "/Volumes/main/lnd/x/42"


def test_snowflake_loaders_require_connector():
    from dbx_framework.loads import snowflake_to_volume

    with pytest.raises(SystemExit):
        snowflake_to_volume.parse_args(["--config", "c.json", "--catalog", "c", "--run-id", "1"])


def test_history_loader_accepts_explicit_state_backfill():
    from dbx_framework.loads import snowflake_to_table_history

    args = snowflake_to_table_history.parse_args([
        "--config", "c.json", "--catalog", "c", "--run-id", "1", "--connector-config", "sf.json",
        "--backfill-from", "2020-01-01 00:00:00.000",
    ])
    assert args.backfill_from == "2020-01-01 00:00:00.000"


def test_job_files_are_named_after_their_key_and_names_show_the_action():
    yaml = pytest.importorskip("yaml")
    for path in sorted((ROOT / "orchestration").rglob("*.job.yml")):
        for key, job in (yaml.safe_load(path.read_text(encoding="utf-8")) or {}).get("resources", {}).get("jobs", {}).items():
            assert path.name == f"{key}.job.yml", path
            prefix, action = key.rsplit("__", 1)
            # Framework jobs are listed first in the workspace: their display name starts with "_".
            mark = "_" if path.parent.name == "framework" else ""
            assert job["name"] == f"{mark}{prefix} - [{action}]", path
