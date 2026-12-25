"""One distribution run: the pending rows of a Gold table as one file, delivered by the channel plugin of its config.

Everything that differs between recipients is config (docs/dbx_framework/distribution.md), so a new recipient needs a
config and a job, and a new channel a plugin. dbx_framework/run_distribution.py is the notebook of the jobs.

A row is pending while its _sent_at is NULL. The rows are read from one Delta version, so the rows in the file are
exactly the rows stamped after the delivery, whatever other jobs write meanwhile. A failed delivery stamps nothing:
the next run sends the rows again. A day without pending rows sends the header only.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import tempfile
from zoneinfo import ZoneInfo

from dbx_framework.config.distributions import (
    LAST_PENDING_DAY, LAST_TABLE_DAY, load_distribution, volume_delivery_allowed,
)
from dbx_framework.core.events import DELIVERY_FAILED, DELIVERY_SENT, FILE_GENERATED
from dbx_framework.core.plugins import ROOT, load_plugins
from dbx_framework.delta_retry import retry_write_conflict
from dbx_framework.distribution_log import file_distribution
from dbx_framework.observability import log


EXPORTER = "excel_export"
VOLUME = "volume"
PENDING_VIEW, FILE_VIEW = "distribution_pending", "distribution_file"
# Config keys with placeholders: {date}, {report_date}, {rows} and the names in the attributes of the config.
TEMPLATES = ("subject", "title", "body")


def check_delivery_mode(mode, channel, env, root=ROOT):
    """mode: the channel of the config, or volume to deliver to the Volume only, where the environment allows it."""
    if mode not in {channel, VOLUME}:
        raise ValueError(f"delivery_mode must be {channel!r} or {VOLUME!r}, got {mode!r}")
    # A delivery stamps _sent_at: a copy to the Volume marks rows as sent that the recipient never got.
    if mode != channel and not volume_delivery_allowed(env, root):
        raise ValueError(f"delivery_mode must be {channel!r} in {env}, got {mode!r}: config/{env}/distribution.json "
                         "does not set allow_volume_delivery")


def _conditions(config, prefix=""):
    """SQL conditions of the filter and their arguments; the values never become part of the SQL text."""
    names = list(config["filter"])
    return ([f"{prefix}{name} = :filter_{i}" for i, name in enumerate(names)],
            {f"filter_{i}": config["filter"][name] for i, name in enumerate(names)})


def pending_rows(spark, table, version, config):
    """Create the views of the pending rows and of the file: the same rows without the technical columns, sorted."""
    conditions, args = _conditions(config)
    pending = spark.sql(
        f"SELECT * FROM {table} VERSION AS OF {version} WHERE {' AND '.join([*conditions, '_sent_at IS NULL'])}",
        args=args)
    pending.createOrReplaceTempView(PENDING_VIEW)
    pending.drop("_row_hash", "_sent_at").orderBy(
        "_report_date", config["row_key"], "_change_type").createOrReplaceTempView(FILE_VIEW)


def reporting_date(spark, table, version, config, today):
    """The day the delivery is logged for (reporting_date of the config)."""
    if config["reporting_date"] == LAST_PENDING_DAY:
        return spark.sql(f"SELECT max(_report_date) FROM {PENDING_VIEW}").first()[0] or today
    if config["reporting_date"] == LAST_TABLE_DAY:
        last = spark.sql(f"SELECT max(_report_date) FROM {table} VERSION AS OF {version}").first()[0]
        return last or today - timedelta(days=1)
    return today


def mark_sent(spark, table, config, sent_at):
    """Stamp the delivered rows. The file is out already and other jobs write the table too, so a write conflict is
    retried. Safe to repeat: only rows still pending are stamped."""
    conditions, args = _conditions(config, "t.")
    keys = [f"t.{key} = s.{key}" for key in ("_report_date", config["row_key"], "_change_type", "_row_hash")]
    retry_write_conflict(lambda: spark.sql(f"""
        MERGE INTO {table} AS t
        USING {PENDING_VIEW} AS s
        ON {' AND '.join([*keys, *conditions])}
        WHEN MATCHED AND t._sent_at IS NULL THEN UPDATE SET t._sent_at = :sent_at
    """, args={**args, "sent_at": sent_at}), "mark sent")


def message(config, **values):
    """The config with the placeholders of its message filled in."""
    values = {**config.get("attributes", {}), **values}
    return {**config, **{key: config[key].format(**values) for key in TEMPLATES if config.get(key)}}


def run(spark, catalog, env, config_path, *, secret, delivery_mode=VOLUME, volume_folder="", job_name="", run_id="",
        root=ROOT, registry=None, now=None):
    """Deliver the pending rows of one distribution and stamp them; returns a summary of the run.

    config_path: the common config, catalog/<layer>/<schema>/distributions/<name>.json, from the root of the bundle.
    secret(scope, key) returns a secret. now: the time of the run, for tests.
    """
    empty = [name for name, value in (("catalog", catalog), ("env", env), ("config", config_path)) if not value]
    if empty:
        raise ValueError(f"Set the parameters of the distribution: {', '.join(empty)}")
    registry = registry or load_plugins(env, root)
    config = load_distribution(Path(root) / config_path, env, registry, root=root)
    check_delivery_mode(delivery_mode, config["type"], env, root)
    channel, exporter = registry.get(delivery_mode, "delivery"), registry.get(EXPORTER, "exporter")
    # The file name, the message and the day of the run follow the time of the recipient.
    now = (now or datetime.now(timezone.utc)).astimezone(ZoneInfo(config["timezone"]))
    config["volume_folder"] = volume_folder or config.get("volume_folder")
    # Wrong settings fail here, before any file is made.
    channel.describe(message(config, date=now, report_date=now.date(), rows=0))
    archive = config["archive"] and delivery_mode != VOLUME
    if archive and not config["volume_folder"]:
        raise ValueError("volume_folder must be set for a distribution with archive")

    table = f"{catalog}.{config['source_table']}"
    file_name = config["file_name"].format(date=now)
    version = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["version"]
    pending_rows(spark, table, version, config)
    report_date = reporting_date(spark, table, version, config, now.date())
    log(f"{config['distribution_name']}: {file_name} from {table} version {version}, reporting date {report_date}, "
        f"channel {delivery_mode}")

    details = {"product": config["product"], "distribution_name": config["distribution_name"],
               "display_name": config["display_name"], "channel": delivery_mode, "file_name": file_name,
               "job_name": job_name, "run_id": run_id}
    # A file that cannot be removed must not stop the stamp of rows that are out already.
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        try:
            with file_distribution(
                spark, catalog, reporting_date=report_date, product=config["product"],
                distribution_name=config["distribution_name"], job_name=job_name, run_id=run_id,
            ) as dist:
                dist.record.update(source_table=config["source_table"], display_name=config["display_name"])
                path = Path(tmp) / file_name
                rows = sum(exporter.export([(FILE_VIEW, "Sheet1")], path, spark=spark))
                dist.file_generated(path, rows)
                registry.events.emit(FILE_GENERATED, **details, row_count=rows)
                if archive:
                    dist.archive_to_volume(config["volume_folder"])
                filled = message(config, date=now, report_date=report_date, rows=rows)
                dist.deliver(delivery_mode, channel, {**filled, "report_date": report_date.isoformat()}, secret=secret)
                sent_at = dist.record["sent_at"]
        except Exception as exc:
            registry.events.emit(DELIVERY_FAILED, **details, error=f"{type(exc).__name__}: {exc}")
            raise
    mark_sent(spark, table, config, sent_at)
    registry.events.emit(DELIVERY_SENT, **details, row_count=rows, sent_at=sent_at)
    return {"distribution_name": config["distribution_name"], "file_name": file_name, "channel": delivery_mode,
            "row_count": rows, "sent_at": str(sent_at)}
