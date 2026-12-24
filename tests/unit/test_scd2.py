"""Bronze SCD2 (dbx_framework/pipelines/scd2.py): versions of the new Landing MERGEd into the Bronze history, so a version
the source removed is found by comparison, not by a flag of the source."""
import pytest

from dbx_framework.pipelines.scd2 import bronze_columns, create_sql, merge_sql, versions_sql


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


def test_casts_of_unknown_columns_fail():
    with pytest.raises(ValueError, match="lacks"):
        bronze_columns(LND_COLUMNS, LND, {**BRONZE, "casts": {"nope": "int"}})
