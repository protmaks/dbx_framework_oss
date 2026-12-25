"""The tag pii of Bronze columns, set from the files of the data owners."""
import json
from unittest import mock

import pytest

from dbx_framework.ddl.columns import Actual, Column
from dbx_framework.governance import pii_tags


TABLE = "bronze_demo.shop__orders_hist"
FILE = {"owner": "sales_data_owner", "approved_on": "2026-12-25", "columns": [
    {"name": "order_id", "status": "not_personal"}, {"name": "Entered_By", "status": "personal_name"},
    {"name": "contact", "status": "personal_email"}, {"name": "zip_code", "status": "NEW"}]}


def alter(column, value, table=TABLE):
    return f"ALTER TABLE main.{table} ALTER COLUMN `{column}` SET TAGS ('pii' = '{value}')"


@pytest.fixture
def project(tmp_path, monkeypatch):
    """project.write(table, suffix, text) writes a file; project.actual: the tables of the catalog; project.spark."""
    result = mock.Mock(root=tmp_path, actual={}, spark=mock.MagicMock())

    def write(table, suffix, text):
        schema, name = table.split(".")
        path = tmp_path / "catalog" / "02_bronze" / schema / name / f"{name}{suffix}"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text if isinstance(text, str) else json.dumps(text), encoding="utf-8")
    result.write = write
    result.executed = lambda: [call.args[0] for call in result.spark.sql.call_args_list]
    monkeypatch.setattr(pii_tags, "read_actual",
                        lambda spark, catalog, names: {n: a for n, a in result.actual.items() if n in names})
    write(TABLE, ".pii.json", FILE)
    return result


def table(**tags):
    """A table of the catalog: column=value of its tag pii, None for a column without the tag."""
    return Actual("MANAGED", None, {name.lower(): Column(name, tags={"unit": "x", **({"pii": tag} if tag else {})})
                                    for name, tag in tags.items()})


def test_the_deploy_sets_only_the_tags_that_differ(project, capsys):
    project.actual[TABLE] = table(order_id="none", entered_by=None, contact="phone", zip_code="other", __STATUS=None)
    pii_tags.tag_tables(project.spark, "main", project.root)
    # zip_code is NEW: the tag it has stays. __STATUS is no column of the source.
    assert project.executed() == [alter("entered_by", "name"), alter("contact", "email")]
    assert f"main.{TABLE}: tag pii set on 2 columns" in capsys.readouterr().out


def test_a_second_deploy_changes_nothing(project):
    project.actual[TABLE] = table(order_id="none", entered_by="name", contact="email")
    pii_tags.tag_tables(project.spark, "main", project.root)
    assert project.executed() == []


def test_a_table_that_does_not_exist_yet_is_left_to_its_first_load(project):
    pii_tags.tag_tables(project.spark, "main", project.root)
    assert project.executed() == []


def test_a_load_tags_the_columns_it_writes_also_those_the_catalog_does_not_show_yet(project):
    project.actual[TABLE] = table(order_id="none")  # information_schema lags behind the column just added
    pii_tags.tag_columns(project.spark, "main", TABLE, ["order_id", "ENTERED_BY", "__START_AT"], project.root)
    assert project.executed() == [alter("ENTERED_BY", "name")]
    project.actual.clear()
    project.spark.reset_mock()
    pii_tags.tag_columns(project.spark, "main", TABLE, ["order_id", "contact"], project.root)
    assert project.executed() == [alter("order_id", "none"), alter("contact", "email")]


def test_every_wrong_file_is_named_and_the_others_are_applied(project):
    broken, twice = "bronze_demo.broken", "bronze_demo.twice"
    project.write(broken, ".pii.json", "{")
    project.write(twice, ".pii.json", FILE)
    project.write(twice, ".sql", f"USE CATALOG {{{{catalog}}}};\n\n"
                                 f"ALTER TABLE {twice} ALTER COLUMN contact SET TAGS ('pii' = 'none');\n")
    project.actual.update({TABLE: table(contact=None), broken: table(contact=None), twice: table(contact=None)})
    with pytest.raises(ValueError) as error:
        pii_tags.tag_tables(project.spark, "main", project.root)
    assert "bronze_demo.broken: broken.pii.json: " in str(error.value)
    assert "bronze_demo.twice: the tag pii of ['contact'] is set in the table file too" in str(error.value)
    assert project.executed() == [alter("contact", "email")]
