"""Audit of distributed files: one row per file a job run generates and delivers, whatever the channel, in
dbx_framework._distribution_files. The columns of the other channels stay NULL.

    with file_distribution(spark, catalog, reporting_date=report_date, product="Sales",
                           distribution_name="daily_sales", job_name=job_name, run_id=run_id) as dist:
        dist.generate("gold_sales.daily_sales", "/tmp/daily_sales.csv")
        dist.deliver("sftp", registry.get("sftp", "delivery"), config, secret=...)

dbx_framework/distribution.py runs a whole distribution this way.

A file made by other code is recorded with dist.file_generated(path, row_count). The row is written at the start
(RUNNING), after the file is generated, after every failed delivery attempt and at the end (SENT or FAILED).
updated_at is the time of the last write, so a RUNNING row not updated for long is a killed run. A failure inside
the block is recorded as FAILED with its error and raised again.
"""
from contextlib import contextmanager
from datetime import date, datetime, timezone
from functools import reduce
from pathlib import Path
import time

from dbx_framework import volume_functions
from dbx_framework.excel_functions import export_table_to_excel
from dbx_framework.observability import log


COMMON_SCHEMA = (
    "reporting_date date, product string, distribution_name string, job_name string, run_id string, "
    "file_name string, remote_path string, volume_path string, channel string, source_table string, "
    "display_name string, row_count long, "
    "file_size_bytes long, "
    "generated_at timestamp, sent_at timestamp, status string, error string, attempts int, updated_at timestamp"
)
# One row per file of a run: a retried task of the same job run continues its row.
KEY = ("reporting_date", "product", "distribution_name", "run_id")
RUNNING, SENT, FAILED = "RUNNING", "SENT", "FAILED"


def fields(schema):
    return [f.split()[0] for f in schema.split(", ")]


def _now():
    return datetime.now(timezone.utc)


def _error(exc):
    return f"{type(exc).__name__}: {exc}"[:4000]


def _previous_row(spark, log_table, record):
    """The row of the same file from an earlier attempt of this job run, None when there is none."""
    if not spark.catalog.tableExists(log_table):
        return None
    from pyspark.sql import functions as F  # tests of the other helpers run without pyspark
    match = reduce(lambda a, b: a & b, [F.col(k).eqNullSafe(F.lit(record[k])) for k in KEY])
    return spark.table(log_table).where(match).first()


def write_distribution_log(spark, log_table, schema, record, *, append=False):
    """Insert (append=True) or replace the row of record's KEY; stamps updated_at."""
    record["updated_at"] = _now()
    df = spark.createDataFrame([tuple(record.get(f) for f in fields(schema))], schema)
    if append or not spark.catalog.tableExists(log_table):
        # A blind append never conflicts with the MERGEs of distribution jobs running in parallel.
        df.write.mode("append").saveAsTable(log_table)
        return
    view = f"{log_table.split('.')[-1]}_row"
    df.createOrReplaceTempView(view)
    on = " AND ".join(f"t.{k} <=> s.{k}" for k in KEY)
    # The columns are named, not *: a table may still have a column of an older version that the row does not have.
    columns = fields(schema)
    spark.sql(f"""
        MERGE INTO {log_table} AS t
        USING {view} AS s
        ON {on}
        WHEN MATCHED THEN UPDATE SET {', '.join(f't.{c} = s.{c}' for c in columns)}
        WHEN NOT MATCHED THEN INSERT ({', '.join(columns)}) VALUES ({', '.join(f's.{c}' for c in columns)})
    """)


class Distribution:
    """One file of a distribution run, delivered by a channel plugin."""

    TABLE = "dbx_framework._distribution_files"
    # Columns of TABLE, in its order.
    SCHEMA = COMMON_SCHEMA + (
        ", sender string, to_recipients string, cc_recipients string, subject string, message_id string, "
        "sftp_host string"
    )

    def __init__(self, spark, log_table, record):
        self.spark = spark
        self.log_table = log_table
        self.record = record
        self.file_path = None

    def _write(self, append=False):
        write_distribution_log(self.spark, self.log_table, self.SCHEMA, self.record, append=append)

    def file_generated(self, path, row_count):
        """Record the generated file: row_count is the data rows, header excluded."""
        self.file_path = Path(path)
        self.record.update(
            file_name=self.file_path.name, row_count=row_count,
            file_size_bytes=self.file_path.stat().st_size, generated_at=_now(),
        )
        self._write()

    def generate(self, table, path, sheet_name="Sheet1"):
        """Export table to path (.csv or .xlsx, export_table_to_excel) and record the file; returns the path."""
        counts = []
        path = export_table_to_excel(table, path, sheet_name, spark=self.spark, row_counts=counts)
        self.file_generated(path, row_count=sum(counts))
        return path

    def _require_file(self):
        if self.file_path is None:
            raise ValueError("No file to deliver: call generate() or file_generated() first")
        return self.file_path

    def _volume_target(self, folder, local):
        return volume_functions.volume_target(
            folder, local.name, self.record.get("source_table"), self.record.get("display_name"))

    def archive_to_volume(self, folder, *, retries=3, retry_delay=10):
        """Archive the generated file in a Volume and keep the delivery row on the same channel."""
        local = self._require_file()
        target = self._volume_target(folder, local)
        self.record.update(volume_path=str(target.parent))

        for attempt in range(1, retries + 1):
            self.record["attempts"] += 1
            try:
                volume_functions.copy_file(local, target)
            except Exception as exc:
                self.record["error"] = _error(exc)
                if attempt == retries or not volume_functions.is_transient(exc):
                    raise
                self._write()
                time.sleep(retry_delay * attempt)
                continue
            self.record["error"] = None
            self._write()
            return str(target)
        return str(target)

    def _deliver(self, channel, action, transient, retries, retry_delay):
        """Run action() until it succeeds; it returns the columns to record with SENT. A transient failure is
        retried up to retries attempts in total, waiting retry_delay seconds times the attempt number."""
        for attempt in range(1, retries + 1):
            self.record["attempts"] += 1
            try:
                result = action()
            except Exception as exc:
                self.record["error"] = _error(exc)
                if attempt == retries or not transient(exc):
                    raise
                log(f"{channel} attempt {attempt} of {retries} failed, retrying: {self.record['error']}")
                self._write()
                time.sleep(retry_delay * attempt)
                continue
            self.record.update(result, status=SENT, sent_at=_now(), error=None)
            self._write()
            log(f"{channel} SENT {self.record['distribution_name']} ({self.record['file_name']}), attempt {attempt}")
            return result

    def deliver(self, name, channel, config, *, secret=None, retries=3, retry_delay=30):
        """Deliver the generated file through a channel plugin (dbx_framework/core/plugins.py) and record the outcome.

        name: name of the plugin, in upper case the channel of the row. What channel.describe(config) returns, the
        recipients or the server, is recorded before the first attempt, so a failed delivery shows it too.
        """
        path = self._require_file()
        columns = channel.describe(config)
        unknown = sorted(set(columns) - set(fields(self.SCHEMA)))
        if unknown:
            raise ValueError(f"Channel {name!r} describes columns {unknown} that {self.TABLE} does not have")
        self.record.update(columns, channel=name.upper())
        return self._deliver(name.upper(), lambda: channel.deliver(path, config, secret=secret), channel.is_transient,
                             retries, retry_delay)


@contextmanager
def file_distribution(spark, catalog, *, reporting_date, product, distribution_name, job_name, run_id):
    """Context manager: one file delivered by a channel plugin (dist.deliver), logged in
    <catalog>.dbx_framework._distribution_files.

    reporting_date: a date or 'YYYY-MM-DD'. job_name and run_id: {{job.name}} and {{job.run_id}} of the job.
    A block that ends without dist.deliver() leaves the row FAILED.
    """
    log_table = f"{catalog}.{Distribution.TABLE}"
    if isinstance(reporting_date, datetime):
        reporting_date = reporting_date.date()
    elif not isinstance(reporting_date, date):
        reporting_date = date.fromisoformat(str(reporting_date))
    record = {
        "reporting_date": reporting_date, "product": product, "distribution_name": distribution_name,
        "job_name": job_name, "run_id": str(run_id), "status": RUNNING, "attempts": 0,
        "source_table": None, "display_name": None,
    }
    previous = _previous_row(spark, log_table, record)
    if previous is not None:
        # A retried task of the same run: the attempts of the earlier tries count too.
        record["attempts"] = previous["attempts"] or 0
    dist = Distribution(spark, log_table, record)
    dist._write(append=previous is None)
    log(f"RUNNING {distribution_name}: {log_table}")
    try:
        yield dist
    except Exception as exc:
        # An error after a successful delivery (e.g. cleanup) does not undo it: the row stays SENT.
        if record["status"] != SENT:
            record.update(status=FAILED, error=_error(exc))
            dist._write()
            log(f"FAILED {record['distribution_name']}: {record['error']}")
        raise
    if record["status"] != SENT:
        record.update(status=FAILED, error=record.get("error") or "the file was not delivered")
        dist._write()
        log(f"FAILED {distribution_name}: {record['error']}")
