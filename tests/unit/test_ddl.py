"""DDL files split into statements, framework DDL runs before the schema DDL."""
from types import SimpleNamespace
from unittest import mock

import pytest

from dbx_framework.ddl import run_ddl
from dbx_framework.ddl.run_ddl import (
    DISTRIBUTION_FILE_COLUMNS,
    ROOT,
    FRAMEWORK_DDL,
    ddl_files,
    ensure_distribution_file_columns,
    statements,
)


def test_statements_drop_comments_and_fill_catalog():
    text = (
        "-- Runtime parameter: catalog; safe to rerun.\n"
        "USE CATALOG {{catalog}};\n\n"
        "CREATE SCHEMA IF NOT EXISTS s;\n"
        "  -- a; b\n"
        "CREATE TABLE IF NOT EXISTS s.t (\n  a STRING COMMENT 'x; y'\n) USING DELTA;\n"
    )
    assert statements(text, "main") == [
        "USE CATALOG main",
        "CREATE SCHEMA IF NOT EXISTS s",
        "CREATE TABLE IF NOT EXISTS s.t (\n  a STRING COMMENT 'x; y'\n) USING DELTA",
    ]


def test_unsafe_catalog_is_rejected():
    with pytest.raises(ValueError):
        statements("USE CATALOG {{catalog}};", "main; DROP")


def test_framework_ddl_runs_first_then_every_schema_and_no_model():
    files = [p.relative_to(ROOT).as_posix() for p in ddl_files(ROOT)]
    assert files[0] == FRAMEWORK_DDL
    schemas = {p.relative_to(ROOT).as_posix() for p in (ROOT / "catalog").glob("*/*/*.sql")}
    assert schemas and set(files[1:]) == schemas
    # Models are applied by their job (dbx_framework/models.py), not on deploy.
    assert all(f.count("/") == 3 for f in files[1:])


def test_every_ddl_file_starts_with_use_catalog():
    for path in ddl_files(ROOT):
        assert statements(path.read_text(encoding="utf-8"), "main")[0] == "USE CATALOG main", path


def test_ddl_owner_argument_is_passed_by_the_job():
    text = (ROOT / "orchestration/framework/dbx_framework__ddl.job.yml").read_text(encoding="utf-8")
    assert "--owner-service-principal" in text
    assert "${var.owner_service_principal}" in text


def test_the_schedule_is_filled_for_the_environment_of_the_job_only():
    with pytest.raises(TypeError, match="distribution_env"):  # no default: never the settings of another environment
        run_ddl.run(mock.MagicMock(), "main", "owner", root=ROOT)
    with mock.patch.object(run_ddl, "ddl_files", return_value=[]), \
         mock.patch("dbx_framework.ddl.columns.run"), \
         mock.patch("dbx_framework.distribution_schedule.sync_schedule") as sync, \
         mock.patch("pyspark.sql.SparkSession") as session:
        run_ddl.main(["--catalog", "main", "--connector-env", "uat", "--owner-service-principal", "owner"])
    sync.assert_called_once_with(session.builder.getOrCreate.return_value, "main", ROOT, "uat")


def test_missing_distribution_columns_are_added_with_supported_syntax():
    spark = mock.MagicMock()
    spark.table.return_value.schema.fields = [SimpleNamespace(name="volume_path")]

    ensure_distribution_file_columns(spark, "main")

    statements = [call.args[0] for call in spark.sql.call_args_list]
    assert len(statements) == len(DISTRIBUTION_FILE_COLUMNS) - 1
    assert all("ADD COLUMNS (" in sql and "IF NOT EXISTS" not in sql for sql in statements)
    assert all("main.dbx_framework._distribution_files" in sql for sql in statements)


def test_existing_distribution_columns_are_not_added_again():
    spark = mock.MagicMock()
    spark.table.return_value.schema.fields = [
        SimpleNamespace(name=name) for name in DISTRIBUTION_FILE_COLUMNS
    ]

    ensure_distribution_file_columns(spark, "main")

    spark.sql.assert_not_called()


def test_an_older_watermark_table_gets_the_columns_of_the_ddl():
    spark = mock.MagicMock()
    spark.table.return_value.schema.fields = [SimpleNamespace(name="dataset"), SimpleNamespace(name="watermark")]

    run_ddl.ensure_watermark_columns(spark, "main")

    ddl = (ROOT / FRAMEWORK_DDL).read_text(encoding="utf-8")
    added = [call.args[0] for call in spark.sql.call_args_list]
    assert len(added) == len(run_ddl.WATERMARK_COLUMNS)
    for sql, (name, (data_type, comment)) in zip(added, run_ddl.WATERMARK_COLUMNS.items()):
        assert sql == (f"ALTER TABLE main.dbx_framework._load_watermark "
                       f"ADD COLUMNS (`{name}` {data_type} COMMENT '{comment}')")
        # A new table is created with the same column.
        assert f"  {name} {data_type} COMMENT '{comment}'" in ddl


def test_framework_ddl_does_not_use_unsupported_add_column_if_not_exists():
    text = (ROOT / FRAMEWORK_DDL).read_text(encoding="utf-8")
    assert "ADD COLUMN IF NOT EXISTS" not in text
