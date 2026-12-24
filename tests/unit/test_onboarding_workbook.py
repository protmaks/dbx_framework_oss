"""The onboarding workbook: what a row becomes, and how a wrong cell is reported."""
from datetime import datetime

import pytest

openpyxl = pytest.importorskip("openpyxl")
pytest.importorskip("pyspark")

from dbx_framework.onboarding.workbook import COLUMNS, WorkbookError, read_workbook  # noqa: E402


SETTINGS = {
    "source": "demo", "loader": "snowflake_to_table_history", "connector": "snowflake_spark.json",
    "schedule_timezone": "UTC", "default_cluster": "small", "default_timeout_seconds": 3600,
}
VERSIONS = {"version_key": "row_id", "version_start": "valid_from", "version_end": "valid_to",
            "version_open_end": "9999-01-01 00:00:00.000"}
WINDOW = {"initial_from": "1900-01-01 00:00:00.000", "lag_minutes": 30, "overlap_minutes": 0}
FULL_RELOAD = {"_status": "new", "source_table": "SHOP.ORDERS_HIST", "load_type": "full_reload",
               "source_timezone": "UTC", "business_keys": "order_id, line_id", "layers": "lnd"}
DELTA = {**FULL_RELOAD, **VERSIONS, **WINDOW, "load_type": "delta", "layers": "lnd, bronze"}


@pytest.fixture
def write(tmp_path):
    """Save a workbook of the rows, from row 2 of the sheet tables; returns its path."""
    def save(*rows, settings=SETTINGS, columns=tuple(COLUMNS)):
        book = openpyxl.Workbook()
        tables = book.active
        tables.title = "tables"
        tables.append(columns)
        for row in rows:
            tables.append([row.get(name) for name in columns])
        sheet = book.create_sheet("settings")
        for line in [("setting", "value"), *settings.items()]:
            sheet.append(line)
        path = tmp_path / "source.xlsx"
        book.save(path)
        return path
    return save


def problems(path):
    with pytest.raises(WorkbookError) as error:
        read_workbook(path)
    return error.value.problems


def cell(name, row=2):
    """'load_type (C2)': a column as a problem names it."""
    return f"{name} ({openpyxl.utils.get_column_letter(list(COLUMNS).index(name) + 1)}{row})"


def test_a_row_becomes_the_configs_of_its_table(write):
    row = {**DELTA, "version_key": "order_id, valid_from", "chunk_days": 5.0, "ignore_changes_in": "loaded_at",
           "casts": "order_id: bigint, amount: decimal(38,10)", "dq_null_key_part_columns": "order_id",
           "dq_sample_rows": 1000, "dq_diff_days": 3, "schedule": "0 0 6 * * ?", "silver_model": "silver_sales.sales_order"}
    book = read_workbook(write(row))
    [table] = book.tables
    assert book.settings == SETTINGS
    assert table.lnd == {
        "loader": "snowflake_to_table_history", "load_type": "delta", "source_table": "SHOP.ORDERS_HIST",
        "target_table": "lnd_demo.shop__orders_hist", "dataset": "lnd_demo.shop__orders_hist",
        "source_timezone": "UTC", "business_keys": ["order_id", "line_id"], **VERSIONS,
        "version_key": ["order_id", "valid_from"], **WINDOW, "chunk_days": 5, "ignore_changes_in": ["loaded_at"],
    }
    assert table.bronze == {
        "source_table": "lnd_demo.shop__orders_hist", "target_table": "bronze_demo.shop__orders_hist",
        "business_keys": ["order_id", "line_id"], "casts": {"order_id": "bigint", "amount": "decimal(38,10)"},
        "ignore_changes_in": ["loaded_at"],
    }
    assert table.dq == {"null_key_part_columns": ["order_id"], "diff_days": 3}  # 1000 rows are the default
    assert (table.row, table.status, table.entity) == (2, "new", "shop__orders_hist")
    assert (table.layers, table.silver_model) == (("lnd", "bronze"), "silver_sales.sales_order")
    assert (table.schedule, table.cluster, table.timeout_seconds) == ("0 0 6 * * ?", "small", 3600)


def test_a_row_overrides_the_defaults_of_the_source(write):
    [table] = read_workbook(write({**FULL_RELOAD, "cluster": "large", "timeout_seconds": 60})).tables
    assert (table.cluster, table.timeout_seconds) == ("large", 60)


def test_a_table_without_versions_has_no_dq(write):
    [table] = read_workbook(write({**FULL_RELOAD, "dq_sample_rows": 1000})).tables
    assert table.dq is None
    assert problems(write({**FULL_RELOAD, "dq_diff_days": 3})) == [
        f"sheet tables, row 2, column {cell('load_type')}: Bronze DQ needs a versioned Landing: load_type delta, "
        "or full_reload with version_key"]


@pytest.mark.parametrize("row", [
    FULL_RELOAD, {**FULL_RELOAD, **WINDOW, "load_type": "append", "version_start": "created_at"},
])
def test_a_table_without_versions_stops_at_lnd(write, row):
    [table] = read_workbook(write(row)).tables
    assert table.layers == ("lnd",)
    [problem] = problems(write({**row, "layers": "lnd, bronze"}))
    assert problem.startswith(f"sheet tables, row 2, columns {cell('load_type')}, {cell('layers')}: Bronze is built")


def test_a_date_typed_into_excel_is_the_same_timestamp(write):
    [table] = read_workbook(write({**DELTA, "version_open_end": datetime(2100, 12, 31)})).tables
    assert table.lnd["version_open_end"] == "2100-12-31 00:00:00.000"


def test_only_rows_to_generate_are_read(write):
    broken = {"source_table": "?", "load_type": "?"}
    rows = [{**broken, "_status": "skip "}, {**broken, "_status": "draft"}, {"lag_minutes": 30},
            {**FULL_RELOAD, "_status": "disabled"}]
    assert [(table.row, table.status) for table in read_workbook(write(*rows)).tables] == [(5, "disabled")]


@pytest.mark.parametrize("row, columns, message", [
    # The rules of a cell.
    ({"_status": "done"}, ["_status"], "one of new, created"),
    ({"_status": None}, ["_status"], "is required"),
    ({"source_table": "ORDERS_HIST"}, ["source_table"], "SCHEMA.TABLE"),
    ({"source_timezone": "Mars/Base"}, ["source_timezone"], "time zone"),
    ({"business_keys": "OrderId"}, ["business_keys"], "snake_case"),
    ({"business_keys": "order_id,, line_id"}, ["business_keys"], "empty item"),
    ({"business_keys": "order_id, order_id"}, ["business_keys"], "more than once"),
    ({"version_open_end": "9999-01-01"}, ["version_open_end"], "YYYY-MM-DD"),
    ({"version_open_end": "2100-13-31 00:00:00.000"}, ["version_open_end"], "no valid time"),
    ({"lag_minutes": "30"}, ["lag_minutes"], "whole number, 0 or more"),
    ({"lag_minutes": 1.5}, ["lag_minutes"], "whole number"),
    ({"timeout_seconds": 0}, ["timeout_seconds"], "1 or more"),
    ({"casts": "amount"}, ["casts"], "a type for amount"),
    ({"schedule": "0 6 * * *"}, ["schedule"], "Quartz cron"),
    ({"schedule": "0 0 6 * * *"}, ["schedule"], "Quartz cron"),
    ({"schedule": "=A1"}, ["schedule"], "not a formula"),
    ({"layers": "bronze"}, ["layers"], "'lnd' or 'lnd, bronze'"),
    ({"silver_model": "sales_order"}, ["silver_model"], "schema.model"),
    # The rules of a row.
    ({"source_table": None, "layers": None}, ["source_table", "layers"], "is required"),
    ({"silver_model": "silver_sales.sales_order", "layers": "lnd"}, ["silver_model", "layers"], "needs the layer bronze"),
    # The rules of the loader and of the DQ.
    ({"load_type": "cdc"}, ["load_type"], "must be one of"),
    ({"load_type": None}, ["load_type"], "missing keys"),
    ({"business_keys": None, "initial_from": None}, ["business_keys", "initial_from"], "missing keys"),
    ({"load_type": "full_reload"}, ["initial_from", "lag_minutes", "overlap_minutes"], "not used by load_type"),
    ({"dq_window_column": "order_id"}, ["dq_window_column", "dq_window_days"], "go together"),
    ({"dq_window_column": "amount", "dq_window_days": 30}, ["dq_window_column"], "business_keys"),
])
def test_a_wrong_cell_is_named(write, row, columns, message):
    [problem] = problems(write({**DELTA, **row}))
    names = ", ".join(map(cell, columns))
    assert problem.startswith(f"sheet tables, row 2, column{'s' * (len(columns) > 1)} {names}: ")
    assert message in problem


def test_all_problems_are_reported_at_once(write):
    found = problems(write({**DELTA, "lag_minutes": -1, "casts": "x"}, {**DELTA, "load_type": "cdc"}, DELTA, DELTA))
    assert [problem.split(":")[0] for problem in found] == [
        f"sheet tables, row 2, column {cell('lag_minutes')}",
        f"sheet tables, row 2, column {cell('casts')}",
        f"sheet tables, row 3, column {cell('load_type', 3)}",
        f"sheet tables, row 5, column {cell('source_table', 5)}",  # the table of row 4 again
    ]


def test_a_wrong_setting_is_named(write):
    settings = {**SETTINGS, "source": " ", "schedule_timezone": "Mars/Base", "colour": "red"}
    del settings["loader"]
    assert problems(write(DELTA, settings=settings)) == [
        "sheet settings, row 7, A7: unknown name 'colour'",
        "sheet settings: loader is missing",
        "sheet settings, row 4, setting schedule_timezone (B4): must be a time zone such as UTC or Europe/London, "
        "not 'Mars/Base'",
        "sheet settings, row 2, setting source (B2): is required",
    ]


def test_the_header_holds_every_column_once(write):
    columns = [name for name in COLUMNS if name != "casts"] + ["layers", "colour"]
    assert problems(write(DELTA, columns=columns)) == [
        "sheet tables, row 1, AA1: repeated name 'layers'",
        "sheet tables, row 1, AB1: unknown name 'colour'",
        "sheet tables: casts is missing",
    ]


def test_a_missing_sheet_is_named(tmp_path):
    openpyxl.Workbook().save(tmp_path / "empty.xlsx")
    assert problems(tmp_path / "empty.xlsx") == ["sheet settings is missing", "sheet tables is missing"]
