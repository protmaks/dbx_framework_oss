"""Tests for the Excel flow Volume -> Landing. Auto Loader exists only in Databricks: a Spark file stream stands in for it."""
from datetime import date, datetime
from io import BytesIO
import json
import os
import subprocess
import sys
from unittest import mock

import pytest


pytest.importorskip("pyspark")
openpyxl = pytest.importorskip("openpyxl")

from pyspark import cloudpickle  # noqa: E402

from dbx_framework import observability  # noqa: E402
from dbx_framework.loads import excel_to_table as loader  # noqa: E402
from dbx_framework.loads.table_to_table import CARRIED_TO_BRONZE, contract_schema, normalize_to_contract  # noqa: E402
from dbx_framework.loads.volume_to_table import EMPTY_LANDING_ERROR, LND_TECHNICAL, file_log_rows  # noqa: E402

COLUMNS = ["column_a", "column_b", "column_c"]
FORM = [["Impressions", "1,234"], [], ["Category", "Value", "%"], ["Country", "Atlantis", "<1%"]]
FORM_ROWS = [
    ("1", "Impressions", "1,234", None), ("3", "Category", "Value", "%"), ("4", "Country", "Atlantis", "<1%"),
]
PATH = "/Volumes/c/lnd_demo/files/export_date=2026-01-05/a.xlsx"


def excel(rows, sheet="Export", **more_sheets):
    book = openpyxl.Workbook()
    book.active.title = sheet
    for name, content in {sheet: rows, **more_sheets}.items():
        target = book[name] if name in book.sheetnames else book.create_sheet(name)
        for number, row in enumerate(content, start=1):
            for column, value in enumerate(row, start=1):
                target.cell(number, column, value)
    file = BytesIO()
    book.save(file)
    return file.getvalue()


def test_a_form_is_read_as_it_is_with_the_row_numbers_of_the_sheet():
    assert loader.read_sheet(excel(FORM), PATH, COLUMNS) == FORM_ROWS


def test_every_value_becomes_text():
    [row] = loader.read_sheet(excel([[7, 0.5, datetime(2026, 1, 5)]]), PATH, COLUMNS)
    assert row == ("1", "7", "0.5", "2026-01-05 00:00:00")


def test_the_first_sheet_is_read_unless_the_config_names_one():
    content = excel([["first"]], other=[["second"]])
    assert loader.read_sheet(content, PATH, COLUMNS)[0][1] == "first"
    assert loader.read_sheet(content, PATH, COLUMNS, "other")[0][1] == "second"


@pytest.mark.parametrize(("content", "sheet_name", "message"), [
    (excel(FORM), "Posts", r"no sheet 'Posts', the file has \['Export'\]"),
    (excel([["a"], ["a", "b", "c", "new"]]), None, "row 2 of sheet 'Export' has values outside the 3 configured columns"),
    (excel([]), None, "sheet 'Export' has no rows"),
    (b"not a workbook", None, "cannot be read as .xlsx"),
])
def test_a_wrong_file_stops_the_load_with_its_name(content, sheet_name, message):
    with pytest.raises(ValueError, match=message) as error:
        loader.read_sheet(content, PATH, COLUMNS, sheet_name)
    assert str(error.value).startswith(f"{PATH}: ")


def test_the_export_date_comes_from_the_folder():
    assert loader.export_date(PATH) == date(2026, 1, 5)


@pytest.mark.parametrize("path", [
    "/landing/a.xlsx", "/landing/export_date=/a.xlsx", "/landing/export_date=20260105/a.xlsx",
    "/landing/export_date=2026-13-01/a.xlsx", "/landing/export_date=2026-01-05.xlsx",
])
def test_a_file_outside_a_date_folder_stops_the_load(path):
    with pytest.raises(ValueError, match="is not in a folder export_date=YYYY-MM-DD") as error:
        loader.export_date(path)
    assert path in str(error.value)


@pytest.mark.parametrize("columns", [[], ["a", "a"], ["A"], ["row_number"], ["_source_file"], ["a b"]])
def test_wrong_column_names_stop_before_reading(columns):
    spark = mock.MagicMock()
    with pytest.raises(ValueError, match="columns must be unique snake_case names"):
        loader.run(spark, "/landing", "c.lnd_demo.x", columns, "/checkpoint", "1", "c", "c.f.log")
    assert not spark.mock_calls


def test_auto_loader_options_have_defaults_and_can_be_overridden():
    spark = mock.MagicMock()
    reader = spark.readStream.format.return_value
    reader.option.return_value = reader
    loader.new_files(spark, "/landing", {"cloudFiles.maxFilesPerTrigger": "5"})
    spark.readStream.format.assert_called_once_with("cloudFiles")
    assert dict(call.args for call in reader.option.call_args_list) == {
        "cloudFiles.format": "binaryFile", "cloudFiles.maxFilesPerTrigger": "5", "pathGlobFilter": "*.xlsx",
        "ignoreMissingFiles": "true",
    }
    reader.load.assert_called_once_with("/landing")


@pytest.fixture
def flow(spark, tmp_path, monkeypatch):
    """The loader on local folders and parquet tables: flow.put(...) lands a file, flow.run(run_id) is one job run."""
    catalog, target, log_table = "spark_catalog", "spark_catalog.lnd_excel.posts", "spark_catalog.lnd_excel.file_log"
    landing, logged = tmp_path / "landing", []
    landing.mkdir()

    def append(df, batch_id, dataset, target_table, file_log_table):
        df.write.format("parquet").mode("append").saveAsTable(target_table)
        file_log_rows(df, dataset, target_table, batch_id).write.format("parquet").mode("append").saveAsTable(file_log_table)
        for table in (target_table, file_log_table):
            # The batch has its own session; unlike Delta, a parquet table keeps an old file list in the other one.
            spark.catalog.refreshTable(table)

    def files(spark, landing_path, options=None):
        schema = "path string, modificationTime timestamp, length long, content binary"
        return (spark.readStream.format("binaryFile").schema(schema).option("recursiveFileLookup", "true")
                .option("pathGlobFilter", "*.xlsx").load(landing_path))

    monkeypatch.setattr(loader, "append_batch", append)
    monkeypatch.setattr(loader, "new_files", files)
    monkeypatch.setattr(loader, "table_version", lambda spark, table: 1)
    monkeypatch.setattr(observability, "write_load_log", lambda spark, catalog, record: logged.append(dict(record)))

    class Flow:
        def put(self, day, name, rows):
            path = landing / f"export_date={day}" / name
            path.parent.mkdir(exist_ok=True)
            path.write_bytes(excel(rows))
            return path

        def run(self, run_id):
            loader.run(spark, str(landing), target, COLUMNS, str(tmp_path / "checkpoint"), run_id, catalog, log_table)
            return logged[-1]

        def rows(self, table=target):
            return spark.table(table).collect()

        def file_log(self):
            return self.rows(log_table)

    spark.sql("CREATE DATABASE lnd_excel")
    yield Flow()
    spark.sql("DROP DATABASE lnd_excel CASCADE")


def test_each_run_loads_only_new_files_and_logs_them(flow):
    flow.put("2026-01-05", "post_1 (1).xlsx", FORM)
    record = flow.run("run-1")
    assert (record["status"], record["inserted_rows"], record["target_version"]) == ("SUCCESS", 3, 1)
    assert sorted(tuple(r)[:4] for r in flow.rows()) == FORM_ROWS

    assert flow.run("run-2")["inserted_rows"] == 0  # nothing new

    flow.put("2026-01-06", "post_1 (1).xlsx", [["Impressions", "2,000"]])  # the same name on the next day
    assert flow.run("run-3")["inserted_rows"] == 1
    assert sorted((str(r["_ingestion_date"]), r["column_b"], r["_load_id"]) for r in flow.rows()) == [
        ("2026-01-05", "1,234", "run-1"), ("2026-01-05", "Atlantis", "run-1"), ("2026-01-05", "Value", "run-1"),
        ("2026-01-06", "2,000", "run-3"),
    ]
    assert sorted((str(r["ingestion_date"]), r["row_count"], r["ingestion_hour"]) for r in flow.file_log()) == [
        ("2026-01-05", 3, None), ("2026-01-06", 1, None),
    ]


def test_one_wrong_file_leaves_the_batch_unwritten_until_it_is_gone(spark, flow):
    flow.put("2026-01-05", "good.xlsx", FORM)
    wrong = flow.put("2026-01-05", "wrong.xlsx", [["a", "b", "c", "new"]])
    with pytest.raises(Exception, match="wrong.xlsx: row 1"):
        flow.run("run-1")
    assert not spark.catalog.tableExists("spark_catalog.lnd_excel.posts")

    wrong.write_bytes(excel([["fixed"]]))
    assert flow.run("run-2")["inserted_rows"] == 4


def test_bronze_accepts_the_lnd_columns(spark, flow):
    flow.put("2026-01-05", "post_1.xlsx", FORM)
    flow.run("run-1")
    lnd = spark.table("spark_catalog.lnd_excel.posts")
    assert set(lnd.columns) == {"row_number", *COLUMNS, *LND_TECHNICAL}

    contract = contract_schema([{"name": "row_number", "type": "integer", "nullable": False},
                                *[{"name": name, "type": "string"} for name in COLUMNS]])
    bronze = normalize_to_contract(lnd.drop(*set(LND_TECHNICAL) - set(CARRIED_TO_BRONZE)), contract, "x", CARRIED_TO_BRONZE)
    assert sorted(r["row_number"] for r in bronze.collect()) == [1, 3, 4]


def test_the_batch_runs_in_a_process_without_the_bundle(tmp_path, monkeypatch):
    """foreachBatch on serverless: the function comes pickled, dbx_framework cannot be imported there."""
    monkeypatch.setattr(loader, "load_run", mock.Mock(side_effect=InterruptedError))
    with pytest.raises(InterruptedError):  # what run() prepares before the stream starts
        loader.run(None, "/landing", "c.lnd_demo.x", COLUMNS, "/checkpoint", "run-1", "c", "c.f.log")
    monkeypatch.undo()
    file = {"path": PATH, "length": 1, "modificationTime": datetime(2026, 1, 5), "content": excel(FORM)}
    (tmp_path / "batch.pkl").write_bytes(cloudpickle.dumps((loader.load_batch, file, COLUMNS)))
    script = """
import importlib.util, pickle, sys
from unittest import mock
assert importlib.util.find_spec("dbx_framework") is None
load_batch, file, columns = pickle.load(open("batch.pkl", "rb"))
batch = mock.MagicMock()
batch.collect.return_value = [file]
batch.sparkSession.createDataFrame.side_effect = lambda rows, schema: sys.exit(f"{len(rows)} rows")
load_batch(batch, 0, columns, None, "lnd_demo.x", "c.lnd_demo.x", "c.f.log", "run-1")
"""
    result = subprocess.run([sys.executable, "-c", script], cwd=tmp_path, capture_output=True, text=True,
                            env={k: v for k, v in os.environ.items() if k != "PYTHONPATH"})
    assert result.stderr.strip() == "3 rows"


def test_the_first_run_before_any_file_is_not_an_error(flow, monkeypatch):
    monkeypatch.setattr(loader, "new_files", mock.Mock(side_effect=RuntimeError(f"[{EMPTY_LANDING_ERROR}] no files")))
    record = flow.run("run-1")
    assert (record["status"], record["inserted_rows"]) == ("SUCCESS", 0)


def test_main_reads_the_config(tmp_path, monkeypatch):
    config = tmp_path / "posts.json"
    config.write_text(json.dumps({
        "loader": "excel_to_table", "landing_path": "/Volumes/{catalog}/lnd_demo/files", "columns": COLUMNS,
        "target_table": "lnd_demo.posts"}), encoding="utf-8")
    run = mock.Mock()
    monkeypatch.setattr(loader, "run", run)
    monkeypatch.setattr(loader, "SparkSession", mock.MagicMock())
    loader.main(["--config", str(config), "--catalog", "cat", "--run-id", "42"])
    assert run.call_args.kwargs == {
        "landing_path": "/Volumes/cat/lnd_demo/files", "target_table": "cat.lnd_demo.posts", "columns": COLUMNS,
        "checkpoint_path": "/Volumes/cat/dbx_framework/checkpoints/lnd_demo/posts", "run_id": "42", "catalog": "cat",
        "file_log_table": "cat.dbx_framework._load_file_log", "sheet_name": None, "options": None,
    }
