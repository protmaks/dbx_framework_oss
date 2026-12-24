"""The SQL checks work from the installed package, with Spark only.

Runs in an environment made for it (job standalone_validator of .github/workflows/tests.yml), not with the tests of the
framework: there every library is installed and the source folder is on the path. How to run it: examples/README.md.
"""
from importlib.util import find_spec
from pathlib import Path
import subprocess
import sys

import pytest

import check_orders
import dbx_framework


REPOSITORY = Path(__file__).resolve().parents[2]
SCRIPT = Path(check_orders.__file__).resolve()
# Libraries of the other parts of the framework.
UNRELATED = ("cryptography", "databricks", "pandas", "openpyxl", "paramiko", "requests", "yaml")
# Everything of the framework the checks may load. A new line here is a new dependency of the validator.
MODULES = {
    "dbx_framework", "dbx_framework.core", "dbx_framework.core.layout", "dbx_framework.dq", "dbx_framework.dq.results",
    "dbx_framework.dq.sql", "dbx_framework.dq.sql.run_dq", "dbx_framework.observability",
}


def run_script(folder, *arguments):
    """The script as a user runs it, started in the folder: Spark may leave files there."""
    return subprocess.run([sys.executable, str(SCRIPT), *arguments], cwd=folder, capture_output=True, text=True)


def statuses(output):
    """{check: status} of the printed report."""
    lines = [line.split() for line in output.splitlines() if ".sales_order." in line and " [" in line]
    return {words[1].split(".")[-1]: words[0] for words in lines if words[0] in ("PASS", "WARN", "FAIL", "ERROR")}


@pytest.fixture
def spark(tmp_path):
    session = check_orders.sample_session(tmp_path)
    yield session
    session.stop()


def test_the_framework_is_installed_and_not_read_from_the_repository():
    assert Path(dbx_framework.__file__).resolve().parent != REPOSITORY / "dbx_framework"


def test_no_library_of_another_part_is_installed():
    assert [name for name in UNRELATED if find_spec(name)] == []


def test_the_sample_passes_with_a_warning(tmp_path):
    done = run_script(tmp_path, "--sample")
    assert statuses(done.stdout) == {"unique_order_id": "PASS", "amount_not_negative": "WARN"}, done.stderr
    assert done.returncode == 0


def test_a_missing_table_is_an_error(tmp_path):
    done = run_script(tmp_path, "--catalog", check_orders.SAMPLE_CATALOG)
    assert statuses(done.stdout) == {"unique_order_id": "ERROR", "amount_not_negative": "ERROR"}, done.stderr
    assert done.returncode == 1


def test_a_duplicate_is_found_and_nothing_else_of_the_framework_is_loaded(spark):
    spark.sql("INSERT INTO silver_sales.sales_order VALUES (1, 10.0)")
    found = check_orders.check_orders(spark, check_orders.SAMPLE_CATALOG)
    assert found == {"unique_order_id": "FAIL", "amount_not_negative": "WARN"}
    assert {name for name in sys.modules if name.split(".")[0] == "dbx_framework"} <= MODULES
