"""Synchronize the delivery schedule table from common and environment channel JSON files.

The table and the folder of the common files are settings of the product: config/<env>/distribution_schedule.json on
top of config/base. Without them there is no schedule to synchronize.
  table:   <schema>.<table>
  configs: folder of the common files, from the root of the bundle
  columns: optional, pairs [column of the table, key of the distribution config]; "attributes.<name>" is one attribute,
           send_time and timezone_id come from the schedule of the job. COLUMNS by default. Pairs, not an object: base
           settings reject an object with the key destination (dbx_framework/core/settings.py).
"""
from pathlib import Path
import json
import re

from dbx_framework.core.settings import merge, read_settings


SETTINGS = "distribution_schedule.json"


COLUMNS = {key: key for key in (
    "product", "display_name", "frequency", "send_time", "timezone_id", "channel", "destination", "source_table",
    "file_name",
)}
# Keys taken from the schedule of the job, not from the config.
JOB_KEYS = ("send_time", "timezone_id")
ATTRIBUTES = "attributes."
_COLUMN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def channel_config_name(common, common_path):
    """File name of the environment channel config of a common config: its channel_config key, when several
    distributions share one channel (e.g. the SFTP folder of one partner), otherwise the name of the common config."""
    return f"{common.get('channel_config') or Path(common_path).stem}.json"


def schedule_rows(common_dir, channel_dir, resources_dir, columns=COLUMNS):
    """Return schedule rows from distribution JSON and their job schedule, the values in the order of columns."""
    keys = tuple(columns.values())
    rows = []
    for common_path in sorted(Path(common_dir).glob("*.json")):
        common = json.loads(common_path.read_text(encoding="utf-8"))
        if not isinstance(common, dict):
            raise ValueError(f"Distribution configs for {common_path.name} are invalid")
        channel_path = Path(channel_dir) / channel_config_name(common, common_path)
        try:
            channel_config = read_settings(channel_path)
        except FileNotFoundError:
            raise ValueError(f"Missing channel config {channel_path.name} for {common_path.name}") from None
        channels = channel_config.get("channels", [channel_config])
        if not isinstance(channels, list):
            raise ValueError(f"Distribution configs for {common_path.name} are invalid")
        for channel in channels:
            values = merge(common, channel)
            values.update({f"{ATTRIBUTES}{name}": value for name, value in values.get("attributes", {}).items()})
            missing = [key for key in keys if key not in values and key not in JOB_KEYS]
            if missing:
                raise ValueError(f"Distribution configs for {common_path.name} are missing schedule keys: {missing}")
            job_key = values.get("job_key")
            if not job_key:
                raise ValueError(f"Distribution config {common_path.name} is missing job_key")
            job_path = next(Path(resources_dir).rglob(f"{job_key}.job.yml"), None)
            if job_path is None:
                raise ValueError(f"Distribution config {common_path.name} references missing job {job_key}")
            text = job_path.read_text(encoding="utf-8")
            cron = re.search(r'quartz_cron_expression:\s*"([^"]+)"', text)
            timezone = re.search(r"timezone_id:\s*(\S+)", text)
            if cron is None or timezone is None:
                raise ValueError(f"Job {job_key} has no schedule")
            parts = cron.group(1).split()
            if len(parts) < 3 or not parts[1].isdigit() or not parts[2].isdigit():
                raise ValueError(f"Job {job_key} has a non-static send time")
            values["send_time"] = f"{int(parts[2]):02d}:{int(parts[1]):02d}"
            values["timezone_id"] = timezone.group(1)
            rows.append(tuple(values[key] for key in keys))
    if not rows:
        raise ValueError(f"No distribution configs found in {common_dir}")
    return rows


def sync_schedule(spark, catalog, root, env):
    """Replace the schedule table with the rows of the environment; False when no schedule is configured."""
    config_dir = Path(root) / "config" / env
    try:
        settings = read_settings(config_dir / SETTINGS)
    except FileNotFoundError:
        return False
    columns = dict(settings.get("columns", COLUMNS))
    wrong = [name for name in columns if not _COLUMN.match(name)]
    if wrong or not columns:
        raise ValueError(f"{SETTINGS}: columns must name the columns of the table, got {wrong or columns!r}")
    rows = schedule_rows(Path(root) / settings["configs"], config_dir / "distributions", Path(root) / "orchestration",
                         columns)
    table = f"{catalog}.{settings['table']}"
    spark.createDataFrame(rows, ", ".join(f"{name} string" for name in columns)).createOrReplaceTempView(
        "_distribution_schedule_rows")
    names = ", ".join(columns)
    spark.sql(f"DELETE FROM {table}")
    spark.sql(f"INSERT INTO {table} ({names}) SELECT {names} FROM _distribution_schedule_rows")
    return True
