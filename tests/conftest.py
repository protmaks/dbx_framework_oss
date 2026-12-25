"""Shared test setup: the jobs of the project, a fictional project with every plugin, the whole example project, a local
Spark session."""
import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def job_tasks():
    """(job file, task) of every job in orchestration/; needs pyyaml. A disabled job file is all comments."""
    import yaml
    for path in (ROOT / "orchestration").rglob("*.job.yml"):
        resources = (yaml.safe_load(path.read_text(encoding="utf-8")) or {}).get("resources", {})
        for job in resources.get("jobs", {}).values():
            for task in job["tasks"]:
                yield path, task


@pytest.fixture(scope="session")
def all_plugins(tmp_path_factory):
    """The root of a fictional project whose dev has every plugin of the framework switched on, whatever this project
    uses: load_plugins("dev", root=all_plugins). Read only."""
    root = tmp_path_factory.mktemp("all_plugins")
    names = [path.parent.name for path in (ROOT / "dbx_framework" / "plugins").glob("*/*/plugin.json")]
    files = {
        "plugins.json": {"enabled": dict.fromkeys(names, True)},
        "email.json": {"smtp_server": "smtp.example.com", "smtp_port": 25, "starttls": False, "use_ssl": False},
        "connectors/snowflake_spark.json": {
            "type": "snowflake_spark", "sf_url": "demo.example.com", "sf_account": "demo-account",
            "sf_warehouse": "DEMO_WH", "database": "DEMODB", "secret_scope": "demo-scope",
            "key_vault": {"user": "login", "private_key": "pem", "private_key_password": "pem-password"}},
    }
    for name, settings in files.items():
        path = root / "config" / "dev" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(settings), encoding="utf-8")
    return root


@pytest.fixture(scope="session")
def demo_project(tmp_path_factory):
    """The root of a whole project: the framework, its tests and the example tests/fixtures/demo, laid out as a real one.
    Read only: copy it to change something."""
    root = tmp_path_factory.mktemp("demo_project")
    for place in ("dbx_framework", "orchestration/framework", "tests/unit"):
        shutil.copytree(ROOT / place, root / place, ignore=shutil.ignore_patterns("__pycache__"))
    shutil.copy(ROOT / "tests" / "conftest.py", root / "tests")
    shutil.copytree(ROOT / "tests" / "fixtures" / "demo", root, dirs_exist_ok=True)
    return root


def run_project_checks(project, checks):
    """Run tests of tests/unit in a copy of a project, on the files of that copy; checks: {test file: [test names]}."""
    names = [f"tests/unit/{file}::{name}" for file, found in checks.items() for name in found]
    return subprocess.run([sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", *names],
                          cwd=project, capture_output=True, text=True)


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    pyspark = pytest.importorskip("pyspark")
    session = (
        pyspark.sql.SparkSession.builder.master("local[1]")
        .appName("dbx-framework-tests")
        # The folders of the databases the tests create; by default spark-warehouse/ where pytest was started.
        .config("spark.sql.warehouse.dir", tmp_path_factory.mktemp("spark-warehouse").as_uri())
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()
