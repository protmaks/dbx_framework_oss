"""Policies, the ways around them and Data Classification: the statements and calls the deploy makes."""
import re
from types import SimpleNamespace
from unittest import mock

import pytest

from dbx_framework.core.plugins import governance_of
from dbx_framework.ddl import run_ddl
from dbx_framework.ddl.columns import Actual, Column
from dbx_framework.governance import classification, policies
from dbx_framework.plugins.security.governance.plugin import Governance
from tests.conftest import ROOT


ACCESS = {"enabled": True, "full_access": ["engineers"], "pii_readers": ["privacy"], "all_rows_readers": ["head_office"],
          "row_scopes": {"EU": ["sales_eu"], "US": ["sales_us", "sales_all"], "XX": []}}


def sql_of(**changes):
    return policies.policy_sql("main", {**ACCESS, **changes}, "owner-id")


# ---------- settings ----------

def test_without_settings_everything_is_off():
    assert policies.checked_settings({}) == {"access_policies": {}, "classification": {}}


@pytest.mark.parametrize("settings, message", [
    ({"acces_policies": {}}, "acces_policies"),
    ({"access_policies": {"pii_reader": []}}, "access_policies.pii_reader"),
    ({"classification": {"auto_tag": ["email"]}}, "class.email_address"),
])
def test_a_misspelled_setting_is_an_error(settings, message):
    with pytest.raises(ValueError, match=message):
        policies.checked_settings(settings)


@pytest.mark.parametrize("env", ["dev", "uat", "prd"])
def test_the_settings_of_the_project_make_policies(env):
    governance = governance_of(env)
    if governance:  # a project may switch the plugin off
        assert policies.policy_sql("main", governance.settings["access_policies"], "owner-id")


@pytest.mark.parametrize("env", ["dev", "uat", "prd"])
def test_the_example_checks_the_loads_and_has_the_rest_off(env):
    """The rest needs governed tags and groups of the account: a first deploy must not depend on them."""
    settings = governance_of(env, ROOT / "tests" / "fixtures" / "demo").settings
    assert not settings["access_policies"]["enabled"] and not settings["classification"]["enabled"]
    assert policies.policy_sql("main", settings["access_policies"], "owner-id")


# ---------- policies ----------

def test_the_mask_covers_every_tagged_column_but_none():
    _, mask, *_ = sql_of()
    assert mask.startswith("CREATE OR REPLACE POLICY mask_pii ON CATALOG main\n")
    assert "TO `account users` EXCEPT `owner-id`, `engineers`, `privacy`\n" in mask
    assert "MATCH COLUMNS (has_tag('pii') AND NOT has_tag_value('pii', 'none')) AS personal\nON COLUMN personal" in mask


def test_readers_of_one_restriction_stay_under_the_other():
    _, mask, _, rows = sql_of()
    assert "head_office" not in mask and "privacy" not in rows
    assert "EXCEPT `owner-id`, `engineers`, `head_office`\n" in rows


def test_the_filter_is_one_function_that_refuses_what_is_not_listed():
    _, _, function, rows = sql_of()
    assert "WHEN 'US' THEN is_account_group_member('sales_us') OR is_account_group_member('sales_all')" in function
    assert "WHEN 'XX' THEN false" in function and function.endswith("ELSE false END")
    assert "MATCH COLUMNS has_tag('row_scope') AS scope\nUSING COLUMNS (scope)" in rows


def test_the_filter_lets_a_user_see_the_scopes_of_all_groups_and_no_other(spark):
    """The body of the function runs on Spark, with the groups of one user in place of is_account_group_member."""
    [function] = [s for s in sql_of() if "FUNCTION" in s and "row_in_scope" in s]
    body = function.split("RETURN CASE", 1)[1]

    def seen(groups):
        case = re.sub(r"is_account_group_member\('(\w+)'\)", lambda m: str(m.group(1) in groups).lower(), body)
        rows = spark.sql(f"SELECT scope FROM VALUES ('EU'), ('US'), ('XX'), ('other'), (NULL) AS t(scope) WHERE CASE{case}")
        return [r["scope"] for r in rows.collect()]

    assert seen({"sales_eu", "sales_all"}) == ["EU", "US"]
    assert seen({"sales_eu"}) == ["EU"]  # after the user left sales_all
    assert seen(set()) == []


def test_without_scopes_there_is_no_filter():
    assert len(sql_of(row_scopes={})) == 2


def test_tags_of_data_classification_are_masked_when_it_may_set_them():
    [_, mask] = policies.policy_sql("main", {}, "owner-id", ["class.email_address"])
    assert "has_tag_value('pii', 'none')) OR has_tag('class.email_address') AS personal" in mask


@pytest.mark.parametrize("changes", [
    {"pii_readers": ["a`b"]}, {"row_scopes": {"E'U": ["g"]}}, {"row_scopes": {"EU": ["g'"]}}, {"full_access": [""]},
    {"pii_readers": [f"group_{i}" for i in range(18)]},  # with the owner and the engineers 20, TO is the 21st
])
def test_unsafe_names_and_too_many_principals_are_rejected(changes):
    with pytest.raises(ValueError):
        sql_of(**changes)


# ---------- protect ----------

def session(me="engineer@example.com", member=True):
    spark = mock.MagicMock()
    spark.sql.return_value.first.return_value = {"me": me, "member": member}
    return spark


def executed(spark):
    return [call.args[0] for call in spark.sql.call_args_list]


def settings(access=None, **classification_settings):
    return {"access_policies": access or {}, "classification": classification_settings}


def test_switched_off_nothing_is_touched():
    spark = session()
    policies.protect(spark, "main", settings({**ACCESS, "enabled": False}), "owner-id")
    policies.check_paths(spark, None, "main", settings({**ACCESS, "enabled": False}), "owner-id")
    assert not spark.mock_calls


def test_a_job_the_policies_apply_to_stops_before_they_are_created():
    spark = session(member=False)
    with pytest.raises(ValueError, match="engineer@example.com, which has no full access"):
        policies.protect(spark, "main", settings(ACCESS), "owner-id")
    assert not any("POLICY" in sql for sql in executed(spark))
    policies.check_identity(session(me="OWNER-ID", member=False), ["owner-id"])  # the service principal itself


def test_columns_that_keep_values_of_other_tables_are_tagged_once(monkeypatch):
    actual = {"dbx_framework._dq_issues": Actual("MANAGED", None, {
        "message": Column("message"), "row_data": Column("row_data", tags={"pii": "other"})})}
    monkeypatch.setattr("dbx_framework.ddl.columns.read_actual", lambda *args: actual)
    spark = session()
    policies.protect(spark, "main", settings(ACCESS), "owner-id")
    assert [sql for sql in executed(spark) if "SET TAGS" in sql] == [
        "ALTER TABLE main.dbx_framework._dq_issues ALTER COLUMN `message` SET TAGS ('pii' = 'other')"]


def test_the_columns_that_keep_values_exist():
    ddl = (ROOT / run_ddl.FRAMEWORK_DDL).read_text(encoding="utf-8")
    for table, columns in policies.VALUE_COLUMNS.items():
        body = ddl.split(f"CREATE TABLE IF NOT EXISTS {table} (", 1)[1].split("USING DELTA", 1)[0]
        for column in columns:
            assert re.search(rf"^  {column} STRING", body, re.MULTILINE), (table, column)


# ---------- ways around ----------

class Grants:
    """The permissions API: {object: {principal: [privileges]}}, two pages."""

    def __init__(self, grants):
        self.grants, self.calls = grants, []

    def do(self, method, path, query=None, body=None):
        self.calls.append(path)
        kind, name = path.split("/effective-permissions/")[1].split("/")
        pages = [{"principal": p, "privileges": [{"privilege": x} for x in privileges]}
                 for p, privileges in self.grants.get(name, {}).items()]
        if query.get("page_token"):
            return {"privilege_assignments": pages[1:]}
        return {"privilege_assignments": pages[:1], "next_page_token": "next"}


def catalog_objects():
    spark = mock.MagicMock()
    rows = {"schemata": [{"schema_name": "lnd_demo"}],
            ".tables": [{"table_schema": "lnd_demo", "table_name": "orders"}],
            ".volumes": [{"volume_schema": "dbx_framework", "volume_name": "distribution"}]}
    spark.sql.side_effect = lambda text: SimpleNamespace(
        collect=lambda: next(found for name, found in rows.items() if name in text))
    return spark


def test_readers_of_landing_and_of_files_are_found_on_every_page():
    api = Grants({
        "main.lnd_demo": {"engineers": ["ALL_PRIVILEGES"], "analysts": ["USE_SCHEMA", "SELECT"]},
        "main.lnd_demo.orders": {"Engineers": ["SELECT"], "owner-id": ["MODIFY", "SELECT"]},
        "main.dbx_framework.distribution": {"analysts": ["READ_VOLUME"], "viewers": ["USE_SCHEMA"]},
    })
    with pytest.raises(ValueError) as error:
        policies.check_paths(catalog_objects(), api, "main", settings(ACCESS), "owner-id")
    assert str(error.value).splitlines()[1:] == [
        "  schema main.lnd_demo: analysts", "  volume main.dbx_framework.distribution: analysts"]


def test_readers_with_full_access_are_no_way_around():
    api = Grants({"main.lnd_demo": {"engineers": ["ALL_PRIVILEGES"]}})
    policies.check_paths(catalog_objects(), api, "main", settings(ACCESS), "owner-id")
    assert len(api.calls) == 6  # three objects, two pages each


# ---------- Data Classification ----------

class ClassificationApi:
    def __init__(self, current):
        self.current, self.calls = current, []

    def do(self, method, path, query=None, body=None):
        assert path == "/api/data-classification/v1/catalogs/main/config"
        if method == "GET":
            if self.current is None:
                from databricks.sdk.errors import NotFound
                raise NotFound("no config")
            return self.current
        self.calls.append((method, query, body))


def tag(name, mode="ENABLED"):
    return {"classification_tag": name, "auto_tagging_mode": f"AUTO_TAGGING_{mode}"}


@pytest.mark.parametrize("current, wanted, action, calls", [
    (None, {"auto_tag": []}, "created", [("POST", None, {})]),
    (None, {"auto_tag": ["class.name"], "excluded_schemas": ["tmp"]}, "created",
     [("POST", None, {"auto_tag_configs": [tag("class.name")], "excluded_schemas": {"names": ["tmp"]}})]),
    ({}, {"auto_tag": []}, "unchanged", []),
    ({"auto_tag_configs": [tag("class.name")]}, {"auto_tag": ["class.name"]}, "unchanged", []),
    ({"auto_tag_configs": [tag("class.name")]}, {"auto_tag": ["class.email_address"]}, "updated",
     [("PATCH", {"update_mask": "auto_tag_configs"},
       {"auto_tag_configs": [tag("class.email_address"), tag("class.name", "DISABLED")]})]),
    ({"excluded_schemas": {"names": ["tmp"]}}, {}, "updated", [("PATCH", {"update_mask": "excluded_schemas"}, {})]),
])
def test_the_catalog_follows_the_settings(current, wanted, action, calls):
    pytest.importorskip("databricks.sdk")
    api = ClassificationApi(current)
    assert classification.configure(api, "main", {"enabled": True, **wanted}) == action
    assert api.calls == calls


def test_classification_that_is_off_is_not_touched():
    assert classification.configure(None, "main", {"enabled": False}) is None
    classification.review(None, "main", {})


def test_the_review_fails_with_the_columns_nobody_tagged():
    spark = mock.MagicMock()
    spark.sql.return_value.collect.return_value = [
        {"schema_name": "silver_sales", "table_name": "customer", "column_name": "note",
         "class_tag": "class.email_address", "frequency": 0.25}]
    with pytest.raises(RuntimeError, match=r"silver_sales.customer.note: class.email_address, 25% of the sample"):
        classification.review(spark, "main", {"enabled": True})
    spark.sql.return_value.collect.return_value = []
    classification.review(spark, "main", {"enabled": True})
    assert "samples" not in executed(spark)[0]


def test_the_review_query_keeps_sure_findings_of_existing_untagged_columns(spark):
    # The names of the catalog become names of views: Spark has no information_schema and no system tables.
    query = classification.review_sql("main", ["class.name"])
    views = {classification.RESULTS: "results", "main.information_schema.columns": "all_columns",
             "main.information_schema.column_tags": "all_tags"}
    columns = ["Plain", "marked", "reviewed", "auto", "unsure"]
    spark.createDataFrame(
        [("main", "s", "t", c.lower(), "class.name", "LOW" if c == "unsure" else "HIGH", 0.5)
         for c in [*columns, "dropped"]] + [("other", "s", "t", "plain", "class.name", "HIGH", 0.5)],
        "catalog_name string, schema_name string, table_name string, column_name string, class_tag string, "
        "confidence string, frequency double").createOrReplaceTempView("results")
    spark.createDataFrame([("s", "t", c) for c in columns],
                          "table_schema string, table_name string, column_name string").createOrReplaceTempView("all_columns")
    spark.createDataFrame(
        [("s", "t", "marked", "pii"), ("s", "t", "reviewed", "pii"), ("s", "t", "auto", "class.name"),
         ("s", "t", "Plain", "unit")],
        "schema_name string, table_name string, column_name string, tag_name string").createOrReplaceTempView("all_tags")
    for name, view in views.items():
        query = query.replace(name, view)
    assert [r["column_name"] for r in spark.sql(query).collect()] == ["plain"]


# ---------- the deploy ----------

@pytest.mark.parametrize("governance, steps", [
    (Governance(settings(ACCESS, enabled=True)), ["protect", "tables", "tags", "schedule", "configure", "check_paths"]),
    (Governance({}), ["protect", "tables", "tags", "schedule"]),  # protect sees that the policies are off
    (None, ["tables", "schedule"]),  # the plugin is switched off
])
def test_the_deploy_masks_before_it_tags_and_checks_the_ways_around_last(monkeypatch, governance, steps):
    order = mock.MagicMock()
    monkeypatch.setattr(run_ddl, "ddl_files", lambda root: [])
    monkeypatch.setattr(run_ddl, "governance_of", lambda env, root: governance)
    monkeypatch.setattr(policies, "protect", order.protect)
    monkeypatch.setattr(policies, "check_paths", order.check_paths)
    monkeypatch.setattr(classification, "configure", order.configure)
    monkeypatch.setattr("dbx_framework.ddl.columns.run", order.tables)
    monkeypatch.setattr("dbx_framework.governance.pii_tags.tag_tables", order.tags)
    monkeypatch.setattr("dbx_framework.distribution_schedule.sync_schedule", order.schedule)
    monkeypatch.setattr("dbx_framework.connections.workspace_client.workspace_client", mock.MagicMock())
    run_ddl.run(mock.MagicMock(), "main", "owner-id", distribution_env="dev")
    assert [call[0] for call in order.mock_calls] == steps
