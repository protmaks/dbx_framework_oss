"""Business model notebooks (dbx_framework/models.py): MODEL_SQL applied as a view or table, recreated only when it changed."""
import ast
import re
from pathlib import PurePosixPath
from unittest import mock

import pytest

from dbx_framework import models as m
from tests.conftest import ROOT, job_tasks


TEXT = """-- Runtime parameter: catalog.
USE CATALOG {{catalog}};

CREATE OR REPLACE VIEW silver_x.customer (
  customer_id COMMENT 'The ID (of the customer), unique',
  name COMMENT 'It\\'s the name',
  is_deleted
)
COMMENT 'Customers. Grain: one row per customer_id.'
AS
-- a comment line
SELECT customer_id, customer_name AS name, deleted_fl = 'Y' AS is_deleted
FROM bronze_demo.customer_hist
;
"""
MODEL = m.parse_model(TEXT, "main")


def test_model_sql_is_parsed_into_name_columns_comment_and_query():
    assert MODEL.name == "silver_x.customer"
    assert MODEL.columns == (("customer_id", "The ID (of the customer), unique"), ("name", "It\\'s the name"),
                             ("is_deleted", None))
    assert MODEL.comment == "Customers. Grain: one row per customer_id."
    assert MODEL.query.startswith("SELECT customer_id") and "a comment line" not in MODEL.query


def test_model_sql_that_is_not_one_create_statement_is_rejected():
    with pytest.raises(ValueError):
        m.parse_model("USE CATALOG {{catalog}};\nSELECT 1;", "main")
    with pytest.raises(ValueError):
        m.parse_model(TEXT + "\nSELECT 1;", "main")


def test_view_is_created_when_missing_and_untouched_when_unchanged():
    action, sql = m.plan(MODEL, m.VIEW, None, None)
    assert action == "created" and len(sql) == 1
    assert sql[0].startswith("CREATE OR REPLACE VIEW silver_x.customer (")
    assert m.definition_hash(MODEL, m.VIEW) in sql[0]
    assert m.plan(MODEL, m.VIEW, "VIEW", m.definition_hash(MODEL, m.VIEW)) == ("unchanged", [])


def test_view_is_replaced_when_the_file_changed():
    action, sql = m.plan(MODEL, m.VIEW, "VIEW", "old")
    assert action == "replaced" and sql[0].startswith("CREATE OR REPLACE VIEW")


def test_table_is_rebuilt_every_run_and_recreated_when_the_file_changed():
    action, sql = m.plan(MODEL, m.TABLE, "MANAGED", m.definition_hash(MODEL, m.TABLE))
    assert action == "refreshed" and len(sql) == 1 and sql[0].startswith("INSERT OVERWRITE silver_x.customer")
    assert "AS q(customer_id, name, is_deleted)" in sql[0]
    action, sql = m.plan(MODEL, m.TABLE, "MANAGED", "old")
    assert action == "replaced" and sql[0].startswith("CREATE OR REPLACE TABLE silver_x.customer")
    # Column comments are set after CTAS; a column without a comment gets none.
    assert sql[1:] == [
        "ALTER TABLE silver_x.customer ALTER COLUMN customer_id COMMENT 'The ID (of the customer), unique'",
        "ALTER TABLE silver_x.customer ALTER COLUMN name COMMENT 'It\\'s the name'",
    ]


def test_switching_materialization_drops_the_old_object():
    view_hash = m.definition_hash(MODEL, m.VIEW)
    action, sql = m.plan(MODEL, m.TABLE, "VIEW", view_hash)
    assert action == "created" and sql[0] == "DROP VIEW silver_x.customer" and sql[1].startswith("CREATE OR REPLACE TABLE")
    action, sql = m.plan(MODEL, m.VIEW, "MANAGED", view_hash)
    assert action == "created" and sql == ["DROP TABLE silver_x.customer", sql[1]]
    assert m.definition_hash(MODEL, m.VIEW) != m.definition_hash(MODEL, m.TABLE)


def test_unknown_materialization_is_rejected():
    with pytest.raises(ValueError):
        m.plan(MODEL, "materialized_view", None, None)


# ---------- descriptions from the table file ----------

BARE = m.parse_model("""USE CATALOG {{catalog}};
CREATE OR REPLACE VIEW silver_x.customer (
  customer_id,
  name,
  __STATUS
)
AS
SELECT customer_id, customer_name AS name, `__STATUS` FROM bronze_demo.customer_hist;
""", "main")


def table_file(root, text):
    path = root / "catalog/03_silver/silver_x/customer/customer.sql"
    path.parent.mkdir(parents=True)
    path.write_text("USE CATALOG {{catalog}};\n" + text, encoding="utf-8")
    return root


def test_model_without_a_file_is_unchanged(tmp_path):
    assert m.with_file(BARE, tmp_path) == BARE
    assert BARE.comment is None and BARE.columns[0] == ("customer_id", None)


def test_file_descriptions_go_into_the_create_view_and_the_hash(tmp_path):
    root = table_file(tmp_path, "COMMENT ON TABLE silver_x.customer IS 'Customers';\n"
                                "COMMENT ON COLUMN silver_x.customer.name IS 'It\\'s the name';\n")
    model = m.with_file(BARE, root)
    assert model.comment == "Customers"
    assert model.columns == (("customer_id", None), ("name", "It\\'s the name"),
                             ("__STATUS", "SCD2 status: ACTIVE for open versions, INACTIVE for date-closed "
                                          "versions, and DELETED for deleted versions."))
    assert m.definition_hash(model, m.VIEW) != m.definition_hash(BARE, m.VIEW)
    _, sql = m.plan(model, m.VIEW, None, None)
    assert "  name COMMENT 'It\\'s the name',\n" in sql[0] and "COMMENT 'Customers'\n" in sql[0]


def test_file_comment_wins_over_model_sql(tmp_path):
    root = table_file(tmp_path, "COMMENT ON COLUMN silver_x.customer.customer_id IS 'From the file';\n")
    model = m.with_file(MODEL, root)
    assert model.columns[0] == ("customer_id", "From the file")
    assert model.columns[1] == MODEL.columns[1] and model.comment == MODEL.comment


@pytest.mark.parametrize("text, message", [
    ("COMMENT ON COLUMN silver_x.customer.nope IS 'x';\n", "does not have"),
    ("CREATE TABLE IF NOT EXISTS silver_x.customer (customer_id BIGINT);\n", "no CREATE TABLE"),
])
def test_invalid_model_files_are_rejected(tmp_path, text, message):
    with pytest.raises(ValueError, match=message):
        m.with_file(BARE, table_file(tmp_path, text))


@pytest.mark.parametrize("current_hash, synced", [(None, True), ("same", False)])
def test_a_recreated_model_gets_its_tags_back(monkeypatch, current_hash, synced):
    """CREATE OR REPLACE may drop the tags, and the masks of personal data hang on them."""
    text = "CREATE OR REPLACE VIEW silver_x.customer (customer_id) AS SELECT 1"
    if current_hash == "same":
        current_hash = m.definition_hash(m.parse_model(text, "main"), m.VIEW)
    order = mock.MagicMock()
    monkeypatch.setattr(m, "with_file", lambda model: model)
    monkeypatch.setattr(m, "existing", lambda *args: (m.VIEW_TYPE, current_hash))
    monkeypatch.setattr(m.table_files, "sync_object", order.sync)
    m.apply(order.spark, "main", text, m.VIEW)
    assert [call.args[2] for call in order.sync.call_args_list] == (["silver_x.customer"] if synced else [])
    if synced:
        assert [call[0] for call in order.mock_calls][-1] == "sync"  # after the CREATE


# Model notebooks: catalog/<layer>/silver_<domain>/<model>/<model>.py with MODEL_SQL.
MODEL_NOTEBOOKS = sorted(p for p in (ROOT / "catalog").glob("*/silver_*/*/*.py")
                         if p.stem == p.parent.name and "MODEL_SQL = " in p.read_text(encoding="utf-8"))


def model_sql(path):
    """The string assigned to MODEL_SQL in a model notebook."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    found = [node.value.value for node in tree.body if isinstance(node, ast.Assign)
             and [getattr(t, "id", None) for t in node.targets] == ["MODEL_SQL"]
             and isinstance(node.value, ast.Constant) and isinstance(node.value.value, str)]
    assert len(found) == 1, f"{path}: MODEL_SQL must be one plain string (no f-string)"
    return found[0]


@pytest.mark.parametrize("path", MODEL_NOTEBOOKS, ids=lambda p: p.stem)
def test_every_model_notebook_parses_and_names_its_object(path):
    model = m.parse_model(model_sql(path), "main")
    assert model.name == f"{path.parent.parent.name}.{path.stem}"


@pytest.mark.parametrize("path", MODEL_NOTEBOOKS, ids=lambda p: p.stem)
def test_every_model_is_described_by_its_table_file_only(path):
    """Descriptions live in <model>.sql next to the notebook, as in every layer; MODEL_SQL names the columns only."""
    model = m.parse_model(model_sql(path), "main")
    assert model.comment is None and all(c is None for _, c in model.columns), \
        f"{path}: move the COMMENTs of MODEL_SQL to {path.stem}.sql"
    assert path.with_suffix(".sql").is_file(), f"{path}: no {path.stem}.sql"
    described = m.with_file(model, ROOT)
    assert described.comment, path
    assert all(c for _, c in described.columns), f"{path}: {path.stem}.sql describes every column"


def test_every_model_notebook_is_run_by_the_src_job_of_its_bronze_source():
    """A model reads one Bronze table, so it runs in the src job that refreshes it, after a successful Bronze step."""
    pytest.importorskip("yaml")
    tasks_by_job = {}
    for job, task in job_tasks():
        tasks_by_job.setdefault(job, {})[task["task_key"]] = task
    run = {}
    for job, tasks in tasks_by_job.items():
        for task in tasks.values():
            params = task.get("notebook_task", {}).get("base_parameters", {})
            if "materialization" not in params:
                continue
            assert params["materialization"] in m.MATERIALIZATIONS, task["task_key"]
            path = PurePosixPath(task["notebook_task"]["notebook_path"])
            notebook = (job.parent / path).resolve()
            assert notebook.is_file(), path
            assert task["task_key"] == f"{path.parts[-3]}__{path.stem}"
            assert job.name.endswith("__src_lnd_bronze_silver.job.yml"), job
            sources = set(re.findall(r"\b(bronze_\w+)\.(\w+)", model_sql(notebook)))
            assert len(sources) == 1, f"{path.stem} reads {sources}: one Bronze table per model"
            (schema, table), = sources
            assert f"{schema}__{table}" in tasks, f"{job.name} does not refresh {schema}.{table}"
            assert tasks[f"__log_{path.stem}_RUNNING"]["depends_on"] == [{"task_key": "__log_bronze_SUCCESS"}]
            assert path.stem not in run, f"{path.stem} is run by {run.get(path.stem)} and {job}"
            run[path.stem] = job
    assert set(run) == {p.stem for p in MODEL_NOTEBOOKS}
