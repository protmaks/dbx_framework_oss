"""Table files catalog/<layer>/<schema>/<object>/<object>.sql (dbx_framework/ddl/columns.py): parsing, the plan that
brings a table to its file, and the rules every file of the bundle follows."""
import pytest

from dbx_framework.ddl import columns
from dbx_framework.ddl.columns import (
    FRAMEWORK_COMMENTS, HEADER, Actual, Batch, Column, DOCS, MANAGED, can_widen, files, normalize_type, object_name,
    parse, parse_sql, plan, render, sql_string,
)
from dbx_framework.ddl.run_ddl import statements
from tests.conftest import ROOT


MANAGED_SQL = """-- Runtime parameter: catalog. This file is safe to run independently.
USE CATALOG {{catalog}};

-- types only
CREATE TABLE IF NOT EXISTS s.t (
  day DATE NOT NULL,
  `amount` DECIMAL(18, 2),
  payload STRUCT<a: INT, b: STRING>
) CLUSTER BY (day);

COMMENT ON TABLE s.t IS 'Orders';

ALTER TABLE s.t ALTER COLUMN
  day    COMMENT 'Day',
  amount COMMENT 'It\\'s the amount; in GBP';
ALTER TABLE s.t ALTER COLUMN amount SET TAGS ('pii' = 'none', 'unit' = 'GBP');
"""

DOCS_SQL = """USE CATALOG {{catalog}};
COMMENT ON TABLE s.t IS 'Customer';
ALTER TABLE s.t ALTER COLUMN customer_id COMMENT 'Id';
ALTER TABLE s.t ALTER COLUMN name SET TAGS ('pii' = 'none');
"""


def body(*lines):
    return "USE CATALOG {{catalog}};\n" + "\n".join(lines) + "\n"


def actual(*columns, comment=None, table_type="MANAGED"):
    return Actual(table_type, comment, {c.name.lower(): c for c in columns})


def test_managed_file_is_parsed():
    spec = parse_sql(MANAGED_SQL, "s.t")
    assert spec.mode == MANAGED
    assert spec.comment == "Orders"
    assert spec.cluster_by == ("day",)
    assert spec.columns == (
        Column("day", "date", False, "Day"),
        Column("amount", "decimal(18,2)", True, "It's the amount; in GBP", {"pii": "none", "unit": "GBP"}),
        Column("payload", "struct<a:int,b:string>", True),
    )


def test_docs_file_takes_its_columns_from_the_alters():
    spec = parse_sql(DOCS_SQL, "s.t")
    assert spec.mode == DOCS
    assert spec.columns == (Column("customer_id", comment="Id"), Column("name", tags={"pii": "none"}))


def test_the_file_runs_as_plain_sql():
    """Run by hand the file is split by the same rule as the schema DDL: one statement per ';' at a line end."""
    found = statements(MANAGED_SQL, "main")
    assert found[0] == "USE CATALOG main"
    assert found[1].startswith("CREATE TABLE IF NOT EXISTS s.t (")
    assert len(found) == 5


@pytest.mark.parametrize("text, message", [
    ("CREATE TABLE IF NOT EXISTS s.t (a INT);\n", "starts with USE CATALOG"),
    (body("DROP TABLE s.t;"), "only CREATE TABLE IF NOT EXISTS"),
    (body("ALTER TABLE s.t ALTER COLUMN a COMMENT 'It''s';"), "ALTER COLUMN of a table file is"),
    (body("ALTER TABLE s.t ALTER COLUMN a TYPE INT;"), "ALTER COLUMN of a table file is"),
    (body("ALTER TABLE s.t ALTER COLUMN a COMMENT 'x' b COMMENT 'y';"), "ALTER COLUMN of a table file is"),
    (body("ALTER TABLE s.t ALTER COLUMN a COMMENT 'x',;"), "ends with a comma"),
    (body("ALTER TABLE s.t ALTER COLUMN a COMMENT 'x', a COMMENT 'y';"), "COMMENT is given twice"),
    (body("CREATE TABLE IF NOT EXISTS s.t (a INT COMMENT 'x');"), "comments in ALTER COLUMN"),
    (body("CREATE TABLE IF NOT EXISTS s.t (a INT DEFAULT 1);"), "<name> <type> \\[NOT NULL\\]"),
    (body("CREATE TABLE IF NOT EXISTS s.t (a INT, A INT);"), "listed twice"),
    (body("CREATE TABLE IF NOT EXISTS s.t (a INT) PARTITIONED BY (a);"), "only USING DELTA and CLUSTER BY"),
    (body("CREATE TABLE IF NOT EXISTS s.t (a INT) CLUSTER BY (b);"), "cluster_by column b"),
    (body("CREATE TABLE IF NOT EXISTS s.t (a INT);", "ALTER TABLE s.t ALTER COLUMN b COMMENT 'x';"),
     "column b is not in CREATE TABLE"),
    (body("ALTER TABLE s.t ALTER COLUMN a COMMENT 'x';", "CREATE TABLE IF NOT EXISTS s.t (a INT);"),
     "CREATE TABLE comes first"),
    (body("ALTER TABLE s.other ALTER COLUMN a COMMENT 'x';"), "not the object of the file"),
    (body("ALTER TABLE s.t ALTER COLUMN a COMMENT 'x';", "ALTER TABLE s.t ALTER COLUMN a COMMENT 'y';"),
     "COMMENT is given twice"),
    (body("ALTER TABLE s.t ALTER COLUMN a SET TAGS ('pii' = 'x;y');"), "tags are 'name' = 'value'"),
])
def test_invalid_files_are_rejected(text, message):
    with pytest.raises(ValueError, match=message):
        parse_sql(text, "s.t")


def test_render_parses_back_to_the_same_spec():
    spec = parse_sql(MANAGED_SQL, "s.t")
    assert parse_sql(render(spec), "s.t") == spec
    docs = parse_sql(DOCS_SQL, "s.t")
    assert parse_sql(render(docs), "s.t") == docs


def test_render_leaves_a_todo_for_columns_without_comment():
    text = render(parse_sql(MANAGED_SQL, "s.t"))
    assert text.startswith(HEADER + "\nUSE CATALOG {{catalog}};\n")
    assert "  payload struct<a:int,b:string>\n" in text
    assert "ALTER TABLE s.t ALTER COLUMN\n  day    COMMENT 'Day',\n  amount COMMENT 'It\\'s the amount; in GBP';\n" in text
    assert "--   payload COMMENT 'TODO'" in text


def test_types_are_normalized():
    assert normalize_type("DECIMAL(18, 2)") == "decimal(18,2)"
    assert normalize_type("long") == "bigint"
    assert normalize_type("decimal") == "decimal(10,0)"
    assert normalize_type("STRING") == "string"


def test_comments_are_escaped():
    assert sql_string("it's a \\ path") == "'it\\'s a \\\\ path'"


def test_missing_managed_table_is_created_with_types_comments_clustering_and_tags():
    action, sql, _ = plan(parse_sql(MANAGED_SQL, "s.t"), None, "dev")
    assert action == "created"
    assert sql[0] == (
        "CREATE TABLE IF NOT EXISTS dev.s.t (\n"
        "  `day` DATE NOT NULL COMMENT 'Day',\n"
        "  `amount` DECIMAL(18,2) COMMENT 'It\\'s the amount; in GBP',\n"
        "  `payload` struct<a:int,b:string>\n"
        ") USING DELTA\nCLUSTER BY (`day`)\nCOMMENT 'Orders'")
    assert sql[1:] == ["ALTER TABLE dev.s.t ALTER COLUMN `amount` SET TAGS ('pii' = 'none', 'unit' = 'GBP')"]


def test_missing_docs_table_is_left_to_its_loader():
    action, sql, warnings = plan(parse_sql(DOCS_SQL, "s.t"), None, "dev")
    assert (action, sql) == ("missing", [])
    assert warnings


def test_table_equal_to_the_file_is_unchanged():
    current = actual(Column("day", "date", False, "Day"),
                     Column("amount", "decimal(18,2)", True, "It's the amount; in GBP", {"pii": "none", "unit": "GBP"}),
                     Column("payload", "struct<a:int,b:string>"), comment="Orders")
    assert plan(parse_sql(MANAGED_SQL, "s.t"), current, "dev") == ("unchanged", [], [])


def test_docs_mode_alters_only_changes_and_keeps_comments_the_file_lacks():
    current = actual(Column("customer_id", "bigint", True, "old"),
                     Column("name", "string", True, "set in the UI", {"pii": "none"}), comment="Customer")
    action, sql, _ = plan(parse_sql(DOCS_SQL, "s.t"), current, "dev")
    assert action == "updated"
    assert sql == ["ALTER TABLE dev.s.t ALTER COLUMN `customer_id` COMMENT 'Id'"]


def test_docs_mode_rejects_a_column_the_table_lacks_and_warns_about_undescribed_ones():
    with pytest.raises(ValueError, match="column name is not in the table"):
        plan(parse_sql(DOCS_SQL, "s.t"), actual(Column("customer_id", "bigint")), "dev")
    # At deploy the job that adds the column has not run yet: a warning, and the rest of the file is applied.
    action, sql, warnings = plan(parse_sql(DOCS_SQL, "s.t"), actual(Column("customer_id", "bigint"), comment="Customer"),
                                 "dev", strict=False)
    assert (action, sql) == ("updated", ["ALTER TABLE dev.s.t ALTER COLUMN `customer_id` COMMENT 'Id'"])
    assert warnings == ["dev.s.t: column name is not in the table yet: its job adds it and applies the file"]
    _, _, warnings = plan(parse_sql(DOCS_SQL, "s.t"),
                          actual(Column("customer_id", "bigint", True, "Id"), Column("name", "string", tags={"pii": "none"}),
                                 Column("extra", "string"), comment="Customer"), "dev")
    assert warnings == ["dev.s.t: column extra is not described"]


def test_framework_columns_get_their_comment_when_they_have_none():
    current = actual(Column("customer_id", "bigint", True, "Id"), Column("name", "string", tags={"pii": "none"}),
                     Column("__STATUS", "string"), Column("__START_AT", "timestamp", True, "kept"), comment="Customer")
    _, sql, warnings = plan(parse_sql(DOCS_SQL, "s.t"), current, "dev")
    assert sql == [f"ALTER TABLE dev.s.t ALTER COLUMN `__STATUS` COMMENT {sql_string(FRAMEWORK_COMMENTS['__STATUS'])}"]
    assert not warnings


def test_managed_table_gets_new_columns_widened_types_nullability_and_table_comment():
    current = actual(Column("day", "date", True, "Day"),
                     Column("amount", "decimal(10,2)", True, "It's the amount; in GBP", {"pii": "none", "unit": "GBP"}))
    action, sql, _ = plan(parse_sql(MANAGED_SQL, "s.t"), current, "dev")
    assert action == "updated"
    assert sql == [
        "ALTER TABLE dev.s.t SET TBLPROPERTIES ('delta.enableTypeWidening' = 'true')",
        "ALTER TABLE dev.s.t ADD COLUMNS (`payload` struct<a:int,b:string>)",
        "ALTER TABLE dev.s.t ALTER COLUMN\n  `day` SET NOT NULL,\n  `amount` TYPE DECIMAL(18,2)",
        "COMMENT ON TABLE dev.s.t IS 'Orders'",
    ]
    assert isinstance(sql[2], Batch)
    assert sql[2].singles == ["ALTER TABLE dev.s.t ALTER COLUMN `day` SET NOT NULL",
                              "ALTER TABLE dev.s.t ALTER COLUMN `amount` TYPE DECIMAL(18,2)"]


def test_changed_comments_go_in_one_statement_and_a_column_once_per_statement():
    current = actual(Column("day", "date", False, "old"),
                     Column("amount", "decimal(10,2)", True, "old", {"pii": "none", "unit": "GBP"}),
                     Column("payload", "struct<a:int,b:string>"), comment="Orders")
    _, sql, _ = plan(parse_sql(MANAGED_SQL, "s.t"), current, "dev")
    assert sql == [
        "ALTER TABLE dev.s.t SET TBLPROPERTIES ('delta.enableTypeWidening' = 'true')",
        "ALTER TABLE dev.s.t ALTER COLUMN\n  `day` COMMENT 'Day',\n  `amount` TYPE DECIMAL(18,2)",
        "ALTER TABLE dev.s.t ALTER COLUMN `amount` COMMENT 'It\\'s the amount; in GBP'",
    ]


class FakeSpark:
    """Records statements; a statement of several columns fails to parse, as on Databricks Runtime before 16.3."""

    def __init__(self, batches):
        self.batches, self.run = batches, []

    def sql(self, statement):
        if not self.batches and "ALTER COLUMN\n" in statement:
            raise Exception("[PARSE_SYNTAX_ERROR] Syntax error at or near ','")
        self.run.append(statement)


@pytest.mark.parametrize("batches", [True, False])
def test_a_batch_falls_back_to_one_column_per_statement_on_an_older_runtime(monkeypatch, batches):
    monkeypatch.setitem(columns._batches, "supported", True)
    spark = FakeSpark(batches)
    batch = Batch("ALTER TABLE t ALTER COLUMN\n  `a` COMMENT 'x',\n  `b` COMMENT 'y'",
                  ["ALTER TABLE t ALTER COLUMN `a` COMMENT 'x'", "ALTER TABLE t ALTER COLUMN `b` COMMENT 'y'"])
    columns._execute(spark, batch)
    assert spark.run == ([str(batch)] if batches else batch.singles)
    assert columns._batches["supported"] is batches


def test_other_errors_of_a_batch_are_raised(monkeypatch):
    monkeypatch.setitem(columns._batches, "supported", True)

    class Failing:
        def sql(self, statement):
            raise Exception("[TABLE_OR_VIEW_NOT_FOUND] t")

    with pytest.raises(Exception, match="TABLE_OR_VIEW_NOT_FOUND"):
        columns._execute(Failing(), Batch("ALTER TABLE t ALTER COLUMN\n  `a` COMMENT 'x',\n  `b` COMMENT 'y'", []))


@pytest.mark.parametrize("current, message", [
    (actual(Column("day", "date", False), Column("amount", "string"), Column("payload", "struct<a:int,b:string>")),
     "string -> decimal"),
    (actual(Column("day", "date", False), Column("amount", "decimal(18,2)"), Column("payload", "struct<a:int,b:string>"),
            Column("old", "int")), "table column old is not in the file"),
    (actual(Column("amount", "decimal(18,2)")), "new column day must be nullable"),
    (actual(Column("day", "date"), table_type="VIEW"), "is a view"),
])
def test_destructive_changes_are_refused(current, message):
    with pytest.raises(ValueError, match=message):
        plan(parse_sql(MANAGED_SQL, "s.t"), current, "dev")


LND_SQL = """USE CATALOG {{catalog}};
CREATE TABLE IF NOT EXISTS lnd_x.t (
  _dbx_event_time TIMESTAMP,
  id DECIMAL(38,0)
) CLUSTER BY (_dbx_event_time);
ALTER TABLE lnd_x.t ALTER COLUMN id COMMENT 'Id';
"""


def test_lnd_keeps_the_source_types_so_a_type_difference_is_an_error_not_a_widening():
    current = actual(Column("_dbx_event_time", "timestamp", True, "x"), Column("id", "decimal(19,0)", True, "Id"))
    with pytest.raises(ValueError, match="keeps the source types"):
        plan(parse_sql(LND_SQL, "lnd_x.t"), current, "dev")


def test_framework_columns_of_create_get_the_framework_comment():
    _, sql, _ = plan(parse_sql(LND_SQL, "lnd_x.t"), None, "dev")
    assert "`_dbx_event_time` TIMESTAMP COMMENT 'Framework: source time of the event" in sql[0]
    current = actual(Column("_dbx_event_time", "timestamp"), Column("id", "decimal(38,0)", True, "Id"))
    _, sql, _ = plan(parse_sql(LND_SQL, "lnd_x.t"), current, "dev")
    assert sql == ["ALTER TABLE dev.lnd_x.t ALTER COLUMN `_dbx_event_time` COMMENT "
                   "'Framework: source time of the event (version start of a versioned source)'"]


@pytest.mark.parametrize("old, new, ok", [
    ("int", "bigint", True), ("bigint", "int", False), ("float", "double", True), ("int", "double", True),
    ("date", "timestamp_ntz", True), ("decimal(10,2)", "decimal(12,4)", True), ("decimal(10,2)", "decimal(10,4)", False),
    ("string", "int", False), ("timestamp", "date", False),
])
def test_type_widening_follows_delta(old, new, ok):
    assert can_widen(old, new) is ok


def test_object_name_comes_from_the_path():
    assert object_name(ROOT / "catalog/04_gold/gold_sales/daily_sales/daily_sales.sql") == "gold_sales.daily_sales"
    with pytest.raises(ValueError):
        object_name(ROOT / "catalog/04_gold/gold_sales/daily_sales/other.sql")


# ---------- the files of the bundle ----------

def test_every_table_file_parses_and_starts_with_the_header():
    found = files(ROOT)
    assert found
    for path in found:
        assert path.read_text(encoding="utf-8").startswith(HEADER), path
        spec = parse(path)
        assert all(c.name == c.name.lower() or c.name in FRAMEWORK_COMMENTS for c in spec.columns), path
        if spec.name.split(".")[0].startswith(("silver_", "gold_")):
            assert spec.comment, f"{path}: Silver/Gold tables have a comment"
            assert all(c.comment for c in spec.columns if c.name not in FRAMEWORK_COMMENTS), \
                f"{path}: Silver/Gold describe every column"


def test_a_model_view_file_uses_comment_on_column():
    for path in files(ROOT):
        model = path.with_suffix(".py")
        if model.exists() and "MODEL_SQL" in model.read_text(encoding="utf-8"):
            text = path.read_text(encoding="utf-8")
            assert parse(path).mode == DOCS, path
            assert "ALTER TABLE" not in text, f"{path}: ALTER TABLE does not work on a view"


# ---------- views ----------

VIEW_SQL = """USE CATALOG {{catalog}};
COMMENT ON TABLE s.v IS 'Customer';
COMMENT ON COLUMN s.v.customer_id IS 'Id';
COMMENT ON COLUMN s.v.name IS 'It\\'s the name';
ALTER VIEW s.v ALTER COLUMN name SET TAGS ('pii' = 'none');
"""


def test_view_file_is_parsed():
    spec = parse_sql(VIEW_SQL, "s.v")
    assert spec.mode == DOCS
    assert spec.comment == "Customer"
    assert spec.columns == (Column("customer_id", comment="Id"),
                            Column("name", comment="It's the name", tags={"pii": "none"}))


def test_comment_on_column_of_another_object_is_rejected():
    with pytest.raises(ValueError):
        parse_sql(body("COMMENT ON COLUMN s.other.customer_id IS 'Id';"), "s.v")


def test_view_render_parses_back_to_the_same_spec():
    spec = parse_sql(VIEW_SQL, "s.v")
    text = render(spec, view=True)
    assert "ALTER TABLE" not in text
    assert parse_sql(text, "s.v") == spec


def test_view_gets_comment_on_column_and_alter_view_tags():
    current = actual(Column("customer_id", "bigint", True, "old"), Column("name", "string"),
                     Column("__STATUS", "string"), comment="Customer", table_type="VIEW")
    action, sql, _ = plan(parse_sql(VIEW_SQL, "s.v"), current, "dev")
    assert action == "updated"
    assert sql == [
        "COMMENT ON COLUMN dev.s.v.`customer_id` IS 'Id'",
        "COMMENT ON COLUMN dev.s.v.`name` IS 'It\\'s the name'",
        f"COMMENT ON COLUMN dev.s.v.`__STATUS` IS {sql_string(FRAMEWORK_COMMENTS['__STATUS'])}",
        "ALTER VIEW dev.s.v ALTER COLUMN `name` SET TAGS ('pii' = 'none')",
    ]


def test_a_view_cannot_have_a_create_table_file():
    with pytest.raises(ValueError, match="is a view"):
        plan(parse_sql(MANAGED_SQL, "s.t"), actual(Column("day", "date", False), table_type="VIEW"), "dev")
