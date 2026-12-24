"""Load a config catalog/<layer>/<schema>/<table>/<table>.json and fail fast when a stage lacks a key it needs."""
import json
from pathlib import Path

# Keys each pipeline stage reads; the lists double as documentation.
STAGE_KEYS = {
    "lnd": (
        "load_type", "dataset", "source_table", "source_timezone", "target_table", "business_keys",
        "ignore_changes_in",
    ),
    # casts: Bronze types of Landing columns ({} keeps the source types); Landing keeps the source types.
    "bronze": ("source_table", "target_table", "business_keys", "casts", "ignore_changes_in"),
}
# Landing load types and the keys each one adds:
#   delta:        the source keeps its own versions with system time: Landing mirrors them, MERGE by version_key
#   append:       events that never change: rows with a newer version_start, no DELETE
#   full_reload:  replace Landing with the whole source each run; optionally preserve the source version history
DELTA, APPEND, FULL_RELOAD = "delta", "append", "full_reload"
WINDOW_KEYS = ("initial_from", "lag_minutes", "overlap_minutes")
WINDOW_OPTIONS = ("chunk_days",)
VERSION_KEYS = ("version_key", "version_start", "version_end", "version_open_end")
LOAD_TYPE_KEYS = {
    # version_open_end: an end at or after it marks the open version, e.g. 9999-01-01 or 2100-12-31.
    DELTA: (*WINDOW_KEYS, "version_key", "version_start", "version_end", "version_open_end"),
    APPEND: (*WINDOW_KEYS, "version_start"),
    FULL_RELOAD: (),
}
# version_key: one column, or a list when no source column identifies a version alone (no row id); the
# parts of a list are compared null-safely, as business_keys.


def version_key_columns(config):
    """The columns of version_key as a list."""
    key = config["version_key"]
    return [key] if isinstance(key, str) else list(key)
# Optional keys, absent = feature off:
#   lnd:    chunk_days (split the load window into chunks of N days on system time; the watermark
#                          is confirmed after each chunk, so a failed run resumes from the last one),
#              state_table (schema.table for a custom durable watermark table).
#              The DQ settings are not here: dq/<lnd schema>/<table>/dqx.json (dq/README.md).


def layer_table_name(source_table: str) -> str:
    """Layer table name of a Snowflake SCHEMA.TABLE: schema__table in lower case.

    The schema of a Databricks layer names the source system (lnd_demo), so the Snowflake schema
    goes into the table name and equally named tables of different Snowflake schemas never clash.
    """
    schema, table = source_table.split(".")
    return f"{schema}__{table}".lower()


def read_json(path: str) -> dict:
    return json.loads(Path(path).read_text(encoding="utf-8"))


class ConfigError(ValueError):
    """A config breaks a rule. keys: the config keys it is about, so the onboarding workbook can name the cells."""

    def __init__(self, message, keys=()):
        super().__init__(message)
        self.keys = tuple(keys)


def load_load_config(path: str, stage: str) -> dict:
    """Read a dataset load config and check the keys the given stage needs."""
    config = read_json(path)
    try:
        check_load_config(config, stage)
    except ConfigError as error:
        raise ConfigError(f"Load config {path}: {error}", error.keys) from None
    return config


def check_load_config(config: dict, stage: str) -> None:
    """The rules of a load config, wherever it comes from: a JSON file or a row of the onboarding workbook."""
    required = list(STAGE_KEYS[stage])
    if stage == "lnd":
        load_type = config.get("load_type")
        if load_type is not None and load_type not in LOAD_TYPE_KEYS:
            raise ConfigError(f"load_type must be one of {sorted(LOAD_TYPE_KEYS)}, not {load_type!r}", ["load_type"])
        required += LOAD_TYPE_KEYS.get(load_type, ())
        if load_type == FULL_RELOAD and "version_key" in config:
            required += list(VERSION_KEYS)
    missing = [k for k in required if k not in config]
    if missing:
        raise ConfigError(f"missing keys for stage '{stage}': {missing}", missing)
    if stage == "lnd":
        if "casts" in config:
            raise ConfigError("Landing keeps the source types, set casts in the Bronze config", ["casts"])
        if load_type == FULL_RELOAD:
            partial_version = set(VERSION_KEYS) & set(config)
            if partial_version and partial_version != set(VERSION_KEYS):
                raise ConfigError(f"versioned full_reload needs all keys {list(VERSION_KEYS)}",
                                  [k for k in VERSION_KEYS if k not in config])
        # A key of another load type would be silently ignored.
        allowed = {*LOAD_TYPE_KEYS[load_type], *(() if load_type == FULL_RELOAD else WINDOW_OPTIONS)}
        if load_type == FULL_RELOAD and "version_key" in config:
            allowed.update(VERSION_KEYS)
        foreign = [k for k in (*LOAD_TYPE_KEYS[DELTA], *WINDOW_OPTIONS) if k in config and k not in allowed]
        if foreign:
            raise ConfigError(f"keys not used by load_type {load_type!r}: {foreign}", foreign)
        key = config.get("version_key")
        if key is not None and not (isinstance(key, str) and key or isinstance(key, list) and key
                                    and all(isinstance(c, str) and c for c in key)):
            raise ConfigError("version_key must be a column or a non-empty list of columns", ["version_key"])
        expected = layer_table_name(config["source_table"])
        if config["target_table"].split(".")[-1] != expected:
            raise ConfigError(f"target_table of {config['source_table']} must be <schema>.{expected}", ["target_table"])
