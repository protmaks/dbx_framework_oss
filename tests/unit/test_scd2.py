"""Bronze SCD2 (dbx_framework/pipelines/scd2.py): versions of the new Landing MERGEd into the Bronze history, so a version
the source removed is found by comparison, not by a flag of the source."""
from unittest import mock

import pytest

from dbx_framework.dq.source_queries import kept_columns
from dbx_framework.pipelines.scd2 import (
    bronze_columns, build_scd2, create_sql, merge_sql, versions_sql, with_classified,
)


LND = {
    "load_type": "full_reload", "business_keys": ["id"], "ignore_changes_in": ["active_fl"],
    "version_key": ["id", "st"], "version_start": "st", "version_end": "en",
    "version_open_end": "2100-12-31 00:00:00.000",
}
BRONZE = {"source_table": "lnd_x.s__t", "target_table": "bronze_x.s__t", "business_keys": ["id"],
          "casts": {"id": "bigint"}, "ignore_changes_in": ["active_fl"]}
LND_COLUMNS = ["_dbx_event_type", "_dbx_event_time", "_dbx_load_id", "_dbx_loaded_at",
               "id", "amount", "deleted_fl", "active_fl", "st", "en"]
AT = "2026-01-05 00:00:00"


def merge(bronze=BRONZE, existing=None):
    columns = bronze_columns(LND_COLUMNS, LND, bronze)
    select = versions_sql("c.lnd_x.s__t", LND_COLUMNS, LND, bronze)
    return merge_sql("c.bronze_x.s__t", select, columns, columns if existing is None else existing, bronze, AT)


def test_bronze_columns_drop_untracked_and_put_scd2_columns_after_the_keys():
    assert bronze_columns(LND_COLUMNS, LND, BRONZE) == ["id", "__START_AT", "__END_AT", "__STATUS", "amount",
                                                         "deleted_fl"]


def test_versions_read_upserts_cast_and_merge_on_tracked_values():
    out = versions_sql("c.lnd_x.s__t", LND_COLUMNS, LND, BRONZE)
    assert "CAST(id AS bigint) AS id" in out
    assert "AND _dbx_event_type = 'UPSERT'" in out
    assert "to_json(struct(* EXCEPT (id, `_dbx_event_type`, `_dbx_event_time`, `_dbx_load_id`, `_dbx_loaded_at`, " \
           "`active_fl`, `en`, `st`)))" in out
    assert "CASE WHEN __END_AT IS NULL THEN 'ACTIVE' ELSE 'INACTIVE' END AS __STATUS" in out
    # deleted_fl is an ordinary tracked column: it decides no status.
    assert "deleted_fl" not in out.split("to_json")[1] and "DELETED" not in out


def test_first_build_creates_the_table():
    assert create_sql("c.bronze_x.s__t", "SELECT 1").startswith("CREATE TABLE c.bronze_x.s__t AS\nSELECT 1")


def test_a_version_gone_from_lnd_is_marked_deleted_not_removed():
    out = merge()
    assert out.startswith("MERGE INTO c.bronze_x.s__t AS t")
    assert "ON t.`id` <=> s.`id` AND t.`__START_AT` <=> s.`__START_AT`" in out
    # Only a changed version is rewritten; a DELETED version that came back differs in __STATUS.
    assert ("WHEN MATCHED AND NOT (t.`__END_AT` <=> s.`__END_AT` AND t.`__STATUS` <=> s.`__STATUS` "
            "AND t.`amount` <=> s.`amount` AND t.`deleted_fl` <=> s.`deleted_fl`) THEN UPDATE SET *") in out
    assert "WHEN NOT MATCHED THEN INSERT *" in out
    assert ("WHEN NOT MATCHED BY SOURCE AND t.__STATUS <> 'DELETED' THEN UPDATE SET\n  __STATUS = 'DELETED',\n"
            f"  __END_AT = coalesce(t.__END_AT, TIMESTAMP '{AT}')") in out
    assert "THEN DELETE" not in out


def test_a_new_lnd_column_evolves_the_schema_and_rewrites_the_matched_rows():
    existing = ["id", "__START_AT", "__END_AT", "__STATUS", "amount"]
    out = merge(existing=existing)
    assert out.startswith("MERGE WITH SCHEMA EVOLUTION INTO")
    assert "WHEN MATCHED THEN UPDATE SET *" in out


# ---------- columns the data owner has not classified yet ----------

class Plugin:
    """The plugin governance with the columns the owner of bronze_x.s__t decided on."""
    def __init__(self, *classified):
        self.classified = classified

    def classified_columns(self, dataset):
        assert dataset == BRONZE["target_table"]
        return frozenset(self.classified)

    def tag_columns(self, spark, catalog, dataset, columns):
        assert (catalog, dataset) == ("c", BRONZE["target_table"])
        spark.sql(f"TAG {', '.join(columns)}")


def steps(governance, lnd_columns=LND_COLUMNS, existing=None, bronze=BRONZE):
    """build_scd2 on a session that only knows the columns of the tables: (every statement in order, its result)."""
    spark = mock.MagicMock()
    tables = {"c.lnd_x.s__t": mock.MagicMock(columns=lnd_columns), "c.bronze_x.s__t": mock.MagicMock(columns=existing)}
    tables["c.lnd_x.s__t"].selectExpr.return_value.first.return_value = [AT]
    tables["c.lnd_x.s__t"].schema.__getitem__.return_value.dataType.simpleString.return_value = "decimal(10,2)"
    spark.table.side_effect = tables.__getitem__
    spark.catalog.tableExists.return_value = existing is not None
    result = build_scd2(spark, "c.lnd_x.s__t", "c.bronze_x.s__t", LND, bronze, governance)
    return [call.args[0] for call in spark.sql.call_args_list], result


def build(*args, **kwargs):
    """The result of build_scd2: the SQL that wrote the rows, its last statement, and the columns left out."""
    statements, result = steps(*args, **kwargs)
    assert statements[-1] == result[0]
    return result


def test_a_new_table_is_tagged_while_it_is_empty():
    (create, tag, write), _ = steps(Plugin("id", "amount", "deleted_fl"))
    select = versions_sql("c.lnd_x.s__t", LND_COLUMNS, LND, BRONZE)
    assert create == f"CREATE TABLE c.bronze_x.s__t AS\nSELECT * FROM (\n{select}\n) LIMIT 0"
    assert tag == "TAG id, __START_AT, __END_AT, __STATUS, amount, deleted_fl"
    assert write == f"INSERT INTO c.bronze_x.s__t\n{select}"


def test_a_new_column_is_tagged_while_it_is_empty():
    existing, plugin = ["id", "__START_AT", "__END_AT", "__STATUS"], Plugin("id", "amount", "deleted_fl")
    bronze = {**BRONZE, "casts": {"id": "bigint", "deleted_fl": "boolean"}}
    (add, tag, write), _ = steps(plugin, existing=existing, bronze=bronze)
    assert add == "ALTER TABLE c.bronze_x.s__t ADD COLUMNS (`amount` decimal(10,2), `deleted_fl` boolean)"
    assert tag.startswith("TAG ") and write.startswith("MERGE WITH SCHEMA EVOLUTION INTO")
    # Nothing new: the tags are compared all the same, a decision may have changed.
    (tag, write), _ = steps(plugin, existing=[*existing, "amount", "deleted_fl"])
    assert tag.startswith("TAG ") and write.startswith("MERGE INTO")


def test_with_the_plugin_off_one_statement_is_run():
    for existing in (None, ["id", "__START_AT", "__END_AT", "__STATUS"]):
        assert len(steps(None, existing=existing)[0]) == 1


def test_a_column_nobody_classified_stays_out_of_bronze(capsys):
    sql, waiting = build(Plugin("id", "amount"))
    assert waiting == ["deleted_fl"]
    assert "WARNING c.bronze_x.s__t: not loaded, the data owner has to classify them first: deleted_fl" in (
        capsys.readouterr().out)
    # Its one place: the columns a change of which opens no version.
    assert sql.count("deleted_fl") == 1 and "`en`, `st`, `deleted_fl`)))" in sql
    # The build is the one of a source without the column.
    without = [c for c in LND_COLUMNS if c != "deleted_fl"]
    assert sql.replace(", `deleted_fl`", "").split("\n", 1)[1] == build(None, without)[0].split("\n", 1)[1]


def test_a_new_column_waits_and_is_added_once_it_is_classified():
    existing = ["id", "__START_AT", "__END_AT", "__STATUS", "amount"]
    sql, waiting = build(Plugin("id", "amount"), existing=existing)
    assert sql.startswith("MERGE INTO") and waiting == ["deleted_fl"]
    sql, waiting = build(Plugin("id", "amount", "deleted_fl"), existing=existing)
    assert sql.startswith("MERGE WITH SCHEMA EVOLUTION INTO") and waiting == []


def test_the_names_are_compared_without_case():
    columns = [{"amount": "Amount"}.get(c, c) for c in LND_COLUMNS]
    assert build(Plugin("id", "amount", "deleted_fl"), columns)[1] == []


def test_with_the_plugin_off_every_column_is_loaded():
    sql, waiting = build(None)
    assert waiting == [] and sql == create_sql("c.bronze_x.s__t", versions_sql("c.lnd_x.s__t", LND_COLUMNS, LND, BRONZE))


@pytest.mark.parametrize("classified, existing, message", [
    (("amount", "deleted_fl"), None, r"its business keys are not classified yet: \['id'\]"),
    # Filled while the plugin was off.
    (("id", "amount"), ["id", "amount", "DELETED_FL"], r"already holds columns that are not classified yet: \['deleted_fl'\]"),
])
def test_a_build_that_needs_the_column_stops(classified, existing, message):
    with pytest.raises(ValueError, match=message):
        build(Plugin(*classified), existing=existing)


def test_the_dq_expects_the_columns_of_the_build():
    config = with_classified({**LND, **BRONZE}, Plugin("id", "amount"))
    assert kept_columns(config, LND_COLUMNS[4:]) == (["id"], ["amount"])
    assert bronze_columns(LND_COLUMNS, config, config) == ["id", "__START_AT", "__END_AT", "__STATUS", "amount"]


def test_casts_of_unknown_columns_fail():
    with pytest.raises(ValueError, match="lacks"):
        bronze_columns(LND_COLUMNS, LND, {**BRONZE, "casts": {"nope": "int"}})
