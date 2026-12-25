"""Load the settings of one distribution: what is delivered and the channel of the environment.

  common:  catalog/<layer>/<gold schema>/distributions/<name>.json, the same in every environment
  channel: config/<env>/distributions/<name>.json on top of config/base/distributions/<name>.json
A key of the channel wins. The mail server is a setting of the email plugin (config/<env>/email.json).
"""
import json
from pathlib import Path
import re
from zoneinfo import ZoneInfo

from dbx_framework.core.plugins import ROOT
from dbx_framework.core.settings import merge, read_settings
from dbx_framework.distribution_schedule import channel_config_name


# What the environment allows every distribution, config/<env>/distribution.json (volume_delivery_allowed).
SETTINGS = "distribution.json"
# Keys of a distribution whatever its channel; the channel adds the config keys of its plugin.json. Another key is a
# typo and is rejected, so it is never ignored silently.
REQUIRED_KEYS = ("type", "product", "display_name", "source_table", "row_key", "file_name")
DISTRIBUTION_KEYS = {
    *REQUIRED_KEYS, "channel", "channel_config", "job_key", "attributes", "frequency", "destination",
    "distribution_name", "filter", "reporting_date", "timezone", "archive",
}
# attributes: names and values of the product itself, {"region": "EU"}. The framework gives them no meaning: they are
# placeholders of the message and columns of the schedule table. These placeholders are filled by the run.
RUN_PLACEHOLDERS = {"date", "report_date", "rows"}
# timezone of the recipient: the file name, the message and the day of the run follow its time.
DEFAULT_TIMEZONE = "UTC"
# reporting_date of the delivery in the distribution log: the day of the run, the last _report_date of the rows in the
# file (without rows the day of the run), or the last one of the whole table (without rows the day before).
RUN_DAY, LAST_PENDING_DAY, LAST_TABLE_DAY = "run_day", "last_pending_day", "last_table_day"
_COLUMN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_TABLE = re.compile(r"^[a-z0-9_]+\.[a-z0-9_]+$")


def volume_delivery_allowed(env, root=ROOT):
    """allow_volume_delivery of config/<env>/distribution.json: may a distribution of another channel be delivered to
    the Volume only. Without the file or the key it may not, so a new environment is strict from the start."""
    path = Path(root) / "config" / env / SETTINGS
    try:
        allowed = read_settings(path).get("allow_volume_delivery", False)
    except FileNotFoundError:
        return False
    if not isinstance(allowed, bool):
        raise ValueError(f"Settings {path}: allow_volume_delivery must be true or false, got {allowed!r}")
    return allowed


def load_distribution(common_path, env, registry, *, root=ROOT):
    """The checked config of one distribution in the environment, for dbx_framework/distribution.py.

    The file of the environment has the name of the common file or its channel_config. type names the channel plugin,
    which must be enabled; it checks its own keys itself (describe), so a new channel needs no change here.
    """
    common = json.loads(Path(common_path).read_text(encoding="utf-8"))
    if not isinstance(common, dict):
        raise ValueError(f"Distribution config {common_path} must contain an object")
    channel_path = Path(root) / "config" / env / "distributions" / channel_config_name(common, common_path)
    config = merge(common, read_settings(channel_path))
    where = f"Distribution config {Path(common_path).name} in {env}"

    missing = [key for key in REQUIRED_KEYS if not str(config.get(key) or "").strip()]
    if missing:
        raise ValueError(f"{where} has no {', '.join(missing)}")
    registry.get(config["type"], "delivery")
    manifest = registry.manifests[config["type"]]
    unknown = sorted(set(config) - DISTRIBUTION_KEYS - {
        *manifest.config_keys, *manifest.required_settings, *manifest.optional_settings})
    if unknown:
        raise ValueError(f"{where} has unknown keys: {unknown}")

    rows = config.setdefault("filter", {})
    if not isinstance(rows, dict) or not all(isinstance(v, str) and v.strip() for v in rows.values()):
        raise ValueError(f"{where}: filter must be an object of column and value, got {rows!r}")
    wrong = [name for name in (config["row_key"], *rows) if not _COLUMN.match(name)]
    if wrong or not _TABLE.match(config["source_table"]):
        raise ValueError(f"{where}: wrong column names {wrong} or source_table {config['source_table']!r}")
    if config.setdefault("reporting_date", RUN_DAY) not in (RUN_DAY, LAST_PENDING_DAY, LAST_TABLE_DAY):
        raise ValueError(f"{where}: unknown reporting_date {config['reporting_date']!r}")
    try:
        ZoneInfo(config.setdefault("timezone", DEFAULT_TIMEZONE))
    except (LookupError, ValueError, TypeError, OSError):  # what an unknown name raises depends on its form
        raise ValueError(f"{where}: unknown timezone {config['timezone']!r}") from None
    if not isinstance(config.setdefault("archive", False), bool):
        raise ValueError(f"{where}: archive must be true or false")
    attributes = config.setdefault("attributes", {})
    if not isinstance(attributes, dict) or not all(isinstance(v, str) for v in attributes.values()):
        raise ValueError(f"{where}: attributes must be an object of name and text, got {attributes!r}")
    wrong = [name for name in attributes if not _COLUMN.match(name) or name in RUN_PLACEHOLDERS]
    if wrong:
        raise ValueError(f"{where}: wrong attribute names {wrong}")
    config.setdefault("distribution_name", config["display_name"])
    return config
