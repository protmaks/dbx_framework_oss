"""The list of the columns of a Bronze table where the data owner decides about each one, and the command that makes it."""
import json

import pytest

from dbx_framework.core import layout
from dbx_framework.governance import pii_file


TABLE = "bronze_demo.shop__orders_hist"
OWNER = "sales_data_owner"


def line(name, status="NEW"):
    return {"name": name, "status": status}


ORDER_ID = line("order_id", "not_personal")
ENTERED_BY = line("Entered_By", "personal_name")


def text_of(*columns, owner=OWNER, approved_on="2026-12-25"):
    return json.dumps({"owner": owner, "approved_on": approved_on, "columns": list(columns)})


# ---------- the file ----------

def test_only_decided_columns_have_a_tag():
    file = pii_file.parse(text_of(ORDER_ID, ENTERED_BY, line("zip_code")))
    assert file.tags == {"order_id": "none", "entered_by": "name"}  # zip_code waits for the owner


def test_the_status_of_personal_data_names_its_kind():
    kinds = ("email", "phone", "name", "address", "national_id", "other")
    file = pii_file.parse(text_of(*(line(kind, f"personal_{kind}") for kind in kinds)))
    assert file.tags == {kind: kind for kind in kinds}


@pytest.mark.parametrize("column, message", [
    (line("a", "done"), "a: status is one of NEW, not_personal, personal_email, .*, not 'done'"),
    (line("a", "new"), "a: status is one of NEW, .*, not 'new'"),
    (line("a", "personal"), "a: status is one of .*, not 'personal'"),
    (line("a", "personal_mail"), "a: status is one of .*, not 'personal_mail'"),
    (line("a", None), "a: status is one of .*, not None"),
    (line("ORDER_ID"), "ORDER_ID: it is in the list twice"),
    ({"name": "a"}, "column 2: the keys are"),
    ({**line("a"), "note": "x"}, "column 2: the keys are"),
])
def test_a_wrong_line_is_named(column, message):
    with pytest.raises(ValueError, match=message):
        pii_file.parse(text_of(ORDER_ID, column))


@pytest.mark.parametrize("text, message", [
    ("{", "Expecting"), ("[]", "an object with owner"), ('{"owner": "x"}', "an object with owner"),
    (text_of(ORDER_ID, owner=""), "who answers for the table"),
    (text_of(ORDER_ID, approved_on="25.12.2026"), "approved_on is a day"),
    (text_of(ORDER_ID, line("zip_code"), approved_on=None), "approved_on is empty although columns are classified"),
])
def test_a_wrong_file_is_an_error(text, message):
    with pytest.raises(ValueError, match=message):
        pii_file.parse(text)


def test_a_list_nobody_decided_on_needs_no_day_yet():
    assert pii_file.parse(text_of(line("a"), approved_on=None)).tags == {}


# ---------- the command ----------

@pytest.fixture
def project(tmp_path):
    """The root of a project with one Bronze table; project(columns) sets the columns of its table file."""
    def write(schema, name, text):
        path = tmp_path / "catalog" / "02_bronze" / schema / name.split(".")[0] / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")

    def table(*columns):
        described = ",\n".join(f"  {column} COMMENT 'x'" for column in (*columns, "__STATUS"))
        write("bronze_demo", "shop__orders_hist.json", "{}")
        write("bronze_demo", "shop__orders_hist.sql",
              f"USE CATALOG {{{{catalog}}}};\n\nALTER TABLE {TABLE} ALTER COLUMN\n{described};\n")
        return tmp_path
    table.write = write
    return table


def path_of(root):
    return layout.object_file(TABLE, root, ".pii.json")


def test_the_list_is_made_from_the_table_with_every_column_new(project, capsys):
    root = project("order_id", "Entered_By")
    assert pii_file.update(root, owner=OWNER) == [TABLE]
    assert path_of(root).read_text(encoding="utf-8") == (
        '{\n  "owner": "sales_data_owner",\n  "approved_on": null,\n  "columns": [\n'
        '    {"name": "order_id", "status": "NEW"},\n'
        '    {"name": "Entered_By", "status": "NEW"}\n'
        '  ]\n}\n')
    assert f"{TABLE}: 2 columns, 2 to classify, new file" in capsys.readouterr().out
    assert layout.object_files(root, ".json") == [path_of(root).with_name("shop__orders_hist.json")]


def test_a_later_column_goes_to_the_end_and_no_decision_is_changed(project, capsys):
    root = project("zip_code", "order_id")  # the source dropped entered_by, its decision stays
    path_of(root).write_text(text_of(ORDER_ID, ENTERED_BY), encoding="utf-8")
    assert pii_file.update(root) == [TABLE]
    file = pii_file.read(TABLE, root)
    assert file.columns == (ORDER_ID, ENTERED_BY, line("zip_code"))
    assert f"{TABLE}: 3 columns, 1 to classify, added: zip_code" in capsys.readouterr().out
    before = path_of(root).read_bytes()
    assert pii_file.update(root) == []  # nothing new: the file is not written again
    assert path_of(root).read_bytes() == before


def test_a_load_gets_the_classified_columns_and_stops_without_a_file(project):
    root = project("order_id")
    with pytest.raises(ValueError, match=rf"{TABLE} has no file shop__orders_hist\.pii\.json.*governance\.pii_file {TABLE}"):
        pii_file.classified_columns(TABLE, root)
    path_of(root).write_text(text_of(ORDER_ID, ENTERED_BY, line("zip_code")), encoding="utf-8")
    assert pii_file.classified_columns(TABLE, root) == {"order_id", "entered_by"}


def test_check_writes_nothing(project):
    root = project("order_id")
    assert pii_file.update(root, owner=OWNER, check=True) == [TABLE]
    assert not path_of(root).exists()


def test_a_contract_names_the_columns_and_a_table_without_a_list_is_skipped(project, capsys):
    root = project("order_id")
    project.write("bronze_demo", "files.json", json.dumps({"contract": [{"name": "column_a", "type": "string"}]}))
    project.write("bronze_demo", "unknown.json", "{}")
    assert pii_file.update(root, owner=OWNER) == ["bronze_demo.files", TABLE]
    assert [c["name"] for c in pii_file.read("bronze_demo.files", root).columns] == ["column_a"]
    assert "skipped bronze_demo.unknown" in capsys.readouterr().out


def test_nothing_is_written_without_an_owner_or_for_a_wrong_name(project):
    root = project("order_id")
    with pytest.raises(ValueError, match="--owner"):
        pii_file.update(root)
    with pytest.raises(ValueError, match="no Bronze config of .*bronze_demo.typo"):
        pii_file.update(root, ["bronze_demo.typo"], OWNER)
    assert not path_of(root).exists()
