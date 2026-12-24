"""The excel_export plugin writes the same files as the shared function the distributions use."""
import pandas as pd
import pytest

from dbx_framework.core.plugins import load_plugins
from dbx_framework.excel_functions import OPENPYXL, export_table_to_excel


class Frame:
    def __init__(self, **values):
        self.data = pd.DataFrame(values)

    def toPandas(self):
        return self.data


class Spark:
    tables = {"db.one": Frame(value=[1, 2], name=["a", None]), "db.two": Frame(other=["x"])}

    def table(self, name):
        return self.tables[name]


@pytest.fixture(params=["dev", "uat", "prd"])
def registry(request):
    return load_plugins(request.param)


@pytest.fixture
def exporter(all_plugins):
    return load_plugins("dev", root=all_plugins).get("excel_export", "exporter")


def test_it_is_switched_on_in_every_environment(registry):
    assert "excel_export" in registry.names("exporter")


def test_several_tables_go_to_the_sheets_of_one_workbook(exporter, tmp_path):
    path = tmp_path / "report.xlsx"
    assert exporter.export([("db.one", "One"), ("db.two", "Two")], path, spark=Spark()) == [2, 1]
    with pd.ExcelFile(path) as workbook:
        assert workbook.sheet_names == ["One", "Two"]
        assert pd.read_excel(workbook, sheet_name="Two")["other"].tolist() == ["x"]


def test_csv_is_byte_for_byte_the_file_of_the_shared_function(exporter, tmp_path):
    assert exporter.export([("db.one", "ignored")], tmp_path / "plugin.csv", spark=Spark()) == [2]
    export_table_to_excel("db.one", tmp_path / "shared.csv", spark=Spark())
    assert (tmp_path / "plugin.csv").read_bytes() == (tmp_path / "shared.csv").read_bytes()


def test_xlsx_holds_the_data_of_the_shared_function(exporter, tmp_path):
    exporter.export([("db.one", "Sheet1")], tmp_path / "plugin.xlsx", spark=Spark())
    export_table_to_excel("db.one", tmp_path / "shared.xlsx", spark=Spark())
    plugin, shared = (pd.read_excel(tmp_path / f"{name}.xlsx", sheet_name=None) for name in ("plugin", "shared"))
    assert list(plugin) == list(shared) == ["Sheet1"]
    pd.testing.assert_frame_equal(plugin["Sheet1"], shared["Sheet1"])


@pytest.mark.parametrize("tables, name, message", [
    ([("db.one", "One")], "report.txt", "must end with .xlsx or .csv"),
    ([("db.one", "One"), ("db.two", "Two")], "report.csv", "only one table"),
])
def test_a_wrong_request_writes_no_file(exporter, tmp_path, tables, name, message):
    with pytest.raises(ValueError, match=message):
        exporter.export(tables, tmp_path / name, spark=Spark())
    assert not list(tmp_path.iterdir())


def test_the_manifest_names_the_openpyxl_version_the_code_installs(all_plugins):
    assert load_plugins("dev", root=all_plugins).manifests["excel_export"].libraries == (OPENPYXL,)
