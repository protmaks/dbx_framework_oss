"""Which Landing columns open a new SCD2 version, for the future Bronze step. Kept free of spark for unit tests."""
from dbx_framework.config.configs import version_key_columns

LND_ONLY = ["_dbx_event_type", "_dbx_event_time", "_dbx_load_id", "_dbx_loaded_at"]
# Change on every source version by definition, so they never count as a change (when the config has them).
VERSION_KEYS = ("version_key", "version_start", "version_end")


def version_columns(config):
    """The columns that identify a version: a single-column version_key (a row id), version_start, version_end. The
    parts of a composite version_key are source columns (business keys, a value that tells versions with the same
    start apart): they stay tracked unless they are version_start or in ignore_changes_in."""
    key = config.get("version_key")
    return [*(version_key_columns(config) if isinstance(key, str) else []),
            *(config[k] for k in VERSION_KEYS[1:] if k in config)]


def ignored_columns(config):
    """Columns whose change is no new version: ignore_changes_in plus the version columns of the config."""
    return {*config["ignore_changes_in"], *version_columns(config)}


def not_tracked_columns(config, lnd_columns):
    """Columns whose change updates the current version in place instead of opening a new one."""
    ignored = ignored_columns(config)
    return [c for c in lnd_columns if c in ignored]
