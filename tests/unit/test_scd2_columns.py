"""SCD2 change tracking: the version columns and the columns of ignore_changes_in do not open a version."""
from dbx_framework.pipelines.scd2_columns import ignored_columns, not_tracked_columns


def test_version_columns_are_ignored_only_when_the_config_has_them():
    assert ignored_columns({"ignore_changes_in": ["a"], "version_key": "v", "version_start": "s"}) == {"a", "v", "s"}
    assert ignored_columns({"ignore_changes_in": []}) == set()


def test_composite_version_key_keeps_its_parts_tracked():
    # b: business key, t: technical (ignore_changes_in), v: a value that tells versions with the same start apart.
    config = {"ignore_changes_in": ["a", "t"], "business_keys": ["b"], "version_key": ["b", "s", "t", "v"],
              "version_start": "s", "version_end": "e"}
    assert ignored_columns(config) == {"a", "s", "t", "e"}


def test_not_tracked_columns_are_the_ignored_ones_lnd_has_in_its_order():
    config = {"ignore_changes_in": ["batch_id", "not_in_lnd"], "business_keys": ["order_id"], "version_key": "row_id",
              "version_start": "valid_from", "version_end": "valid_to"}
    columns = ["row_id", "order_id", "status", "amount", "valid_from", "valid_to", "batch_id"]
    # A change of status or amount opens a version; a change of these only updates the current one.
    assert not_tracked_columns(config, columns) == ["row_id", "valid_from", "valid_to", "batch_id"]
