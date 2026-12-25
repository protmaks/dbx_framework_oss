"""Tests for the distribution log (email, SFTP, Volume), without Spark, a mail server or an SFTP server."""
from datetime import date
from pathlib import Path
import re
import smtplib
from unittest import mock

import pytest

from dbx_framework import distribution_log as dl, emailing_functions, sftp_functions
from dbx_framework.plugins.delivery.email.plugin import Email
from dbx_framework.plugins.delivery.sftp.plugin import Sftp
from dbx_framework.plugins.delivery.volume.plugin import Volume

DDL = Path(__file__).resolve().parents[2] / "dbx_framework" / "ddl" / "ddl_dbx_framework.sql"


def ddl_columns(table):
    body = re.search(rf"CREATE TABLE IF NOT EXISTS dbx_framework\.{table} \((.*?)\n\) USING DELTA",
                     DDL.read_text(encoding="utf-8"), re.DOTALL)
    assert body, table
    return [line.split()[0] for line in body.group(1).strip().splitlines()]


def rows(spark):
    return [dict(zip(dl.fields(call.args[1]), call.args[0][0])) for call in spark.createDataFrame.call_args_list]


@pytest.fixture
def spark():
    session = mock.MagicMock()
    session.catalog.tableExists.return_value = False
    return session


@pytest.fixture
def report(tmp_path):
    path = tmp_path / "daily_sales.xlsx"
    path.write_bytes(b"12345")
    return path


EMAIL = {"sender": "reports@example.com", "to": ["a@example.com", "b@example.com"], "cc": ["c@example.com"],
         "subject": "Report", "body": "<p>hi</p>"}
SFTP = {"host": "sftp.example.com", "username": "u", "remote_dir": "/out", "secret_scope": "s", "password_secret": "p",
        "host_key_secret": "k"}
RELAY = {"smtp_server": "smtp", "smtp_port": 25, "starttls": False, "use_ssl": False}


def distribution(spark):
    return dl.file_distribution(spark, "main", reporting_date="2026-12-10", product="Sales",
                                distribution_name="partner", job_name="sales_partner_distribution_email",
                                run_id=42)


def send(dist):
    return dist.deliver("email", Email(RELAY), EMAIL, retry_delay=0)["message_id"]


def upload(dist):
    return dist.deliver("sftp", Sftp(), SFTP, secret=lambda scope, key: f"{scope}/{key}", retry_delay=0)


def test_schema_matches_ddl():
    assert dl.Distribution.TABLE == "dbx_framework._distribution_files"
    assert dl.fields(dl.Distribution.SCHEMA) == ddl_columns("_distribution_files")


def test_volume_archive_uses_one_delivery_row():
    fields = dl.fields(dl.Distribution.SCHEMA)
    assert fields.index("file_name") + 1 == fields.index("remote_path")
    assert fields.index("remote_path") + 1 == fields.index("volume_path")
    assert fields.index("volume_path") + 1 == fields.index("channel")


def test_email_archive_does_not_mark_email_sent(spark, report):
    with distribution(spark) as dist:
        dist.record.update(source_table="gold_sales.daily_sales", display_name="Sales Partner")
        dist.file_generated(report, row_count=3)
        dist.archive_to_volume(report.parent)
        assert rows(spark)[-1]["status"] == "RUNNING"
        assert rows(spark)[-1]["volume_path"] == str(
            report.parent / "gold_sales" / "daily_sales" / "Sales Partner"
        )


def test_email_archive_then_send_finishes_sent(spark, report):
    with mock.patch.object(emailing_functions, "send_email_message", return_value="<id@example.com>"):
        with distribution(spark) as dist:
            dist.record.update(source_table="gold_sales.daily_sales", display_name="Sales Partner")
            dist.file_generated(report, row_count=3)
            dist.archive_to_volume(report.parent)
            send(dist)
    last = rows(spark)[-1]
    assert last["status"] == "SENT"
    assert last["volume_path"] == str(
        report.parent / "gold_sales" / "daily_sales" / "Sales Partner"
    )
    assert last["message_id"] == "<id@example.com>"


def test_sftp_upload_is_logged(spark, report):
    with mock.patch.object(sftp_functions, "upload_sftp") as uploaded:
        with distribution(spark) as dist:
            dist.file_generated(report, row_count=3)
            upload(dist)
    assert uploaded.call_args.args == (report, "/out")
    assert (uploaded.call_args.kwargs["password"], uploaded.call_args.kwargs["host_key"]) == ("s/p", "s/k")
    last = rows(spark)[-1]
    assert (last["status"], last["attempts"], last["sftp_host"], last["remote_path"]) == (
        "SENT", 1, "sftp.example.com", "/out")
    assert last["channel"] == "SFTP"
    assert "s/p" not in last.values() and last["sent_at"] is not None


def test_sftp_connection_loss_is_retried_and_auth_failure_is_not(spark, report):
    effects = [ConnectionResetError("reset"), "/out/daily_sales.xlsx"]
    with mock.patch.object(sftp_functions, "upload_sftp", side_effect=effects):
        with distribution(spark) as dist:
            dist.file_generated(report, row_count=3)
            upload(dist)
    assert (rows(spark)[-1]["status"], rows(spark)[-1]["attempts"]) == ("SENT", 2)

    spark.reset_mock()
    paramiko = pytest.importorskip("paramiko")
    with mock.patch.object(sftp_functions, "upload_sftp",
                           side_effect=paramiko.AuthenticationException("denied")) as uploaded:
        with pytest.raises(paramiko.AuthenticationException):
            with distribution(spark) as dist:
                dist.file_generated(report, row_count=3)
                upload(dist)
    assert uploaded.call_count == 1
    assert rows(spark)[-1]["status"] == "FAILED"


def test_a_delivery_without_a_file_fails(spark):
    with pytest.raises(ValueError, match="No file"):
        with distribution(spark) as dist:
            upload(dist)
    assert (rows(spark)[-1]["status"], rows(spark)[-1]["attempts"]) == ("FAILED", 0)


def test_a_volume_copy_is_logged(spark, report, tmp_path):
    config = {"volume_folder": tmp_path / "volume", "source_table": "gold_sales.daily_sales",
              "display_name": "Sales Partner"}
    with distribution(spark) as dist:
        dist.file_generated(report, row_count=3)
        dist.deliver("volume", Volume(), config)
    folder = tmp_path / "volume" / "gold_sales" / "daily_sales" / "Sales Partner"
    assert [(p.name, p.read_bytes()) for p in folder.iterdir()] == [("daily_sales.xlsx", b"12345")]
    last = rows(spark)[-1]
    assert (last["status"], last["channel"], last["volume_path"]) == ("SENT", "VOLUME", str(folder))
    # The columns of the other channels stay NULL.
    assert [last[k] for k in ("sftp_host", "remote_path", "sender", "to_recipients", "message_id")] == [None] * 5


def test_a_failed_delivery_shows_where_the_file_was_going(spark, report, tmp_path):
    def last_row(target, block):
        spark.reset_mock()
        with mock.patch(target, side_effect=PermissionError("denied")), pytest.raises(PermissionError):
            with distribution(spark) as dist:
                dist.file_generated(report, row_count=3)
                block(dist)
        last = rows(spark)[-1]
        assert (last["status"], last["error"], last["sent_at"]) == ("FAILED", "PermissionError: denied", None)
        return last

    email = last_row("dbx_framework.emailing_functions.send_email_message", send)
    assert (email["channel"], email["sender"], email["to_recipients"], email["cc_recipients"], email["subject"]) == (
        "EMAIL", "reports@example.com", "a@example.com, b@example.com", "c@example.com", "Report")
    sftp = last_row("dbx_framework.sftp_functions.upload_sftp", upload)
    assert (sftp["channel"], sftp["sftp_host"], sftp["remote_path"]) == ("SFTP", "sftp.example.com", "/out")
    volume = last_row("dbx_framework.volume_functions.copy_file",
                      lambda dist: dist.deliver("volume", Volume(), {"volume_folder": tmp_path}))
    assert (volume["channel"], volume["volume_path"]) == ("VOLUME", str(tmp_path))


def test_a_channel_cannot_describe_columns_the_log_does_not_have(spark, report):
    channel = mock.Mock()
    channel.describe.return_value = {"sftp_hots": "h"}
    with pytest.raises(ValueError, match=r"\['sftp_hots'\]"):
        with distribution(spark) as dist:
            dist.file_generated(report, row_count=3)
            dist.deliver("sftp", channel, {})
    channel.deliver.assert_not_called()


def test_generate_records_the_rows_of_the_csv(spark, tmp_path):
    import pandas as pd

    spark.table.return_value.toPandas.return_value = pd.DataFrame({"order_id": [1, 2, 3, 4]})
    with mock.patch.object(emailing_functions, "send_email_message", return_value="<id@example.com>"):
        with distribution(spark) as dist:
            path = dist.generate("gold_sales.daily_sales", tmp_path / "partner.csv")
            send(dist)
    generated = rows(spark)[1]
    assert (generated["file_name"], generated["row_count"]) == ("partner.csv", 4)
    assert generated["file_size_bytes"] == Path(path).stat().st_size


def test_sent_file_is_logged_at_each_step(spark, report, capsys):
    with mock.patch.object(emailing_functions, "send_email_message", return_value="<id@example.com>") as smtp:
        with distribution(spark) as dist:
            dist.file_generated(report, row_count=3)
            assert send(dist) == "<id@example.com>"
    assert smtp.call_args.args[4] == [report]  # the generated file is attached by default
    log = rows(spark)
    assert [r["status"] for r in log] == ["RUNNING", "RUNNING", "SENT"]
    first, generated, sent = log
    assert (first["reporting_date"], first["run_id"], first["attempts"], first["file_name"]) == (
        date(2026, 12, 10), "42", 0, None)
    assert (generated["file_name"], generated["row_count"], generated["file_size_bytes"]) == (
        "daily_sales.xlsx", 3, 5)
    assert generated["generated_at"] is not None
    assert (sent["attempts"], sent["message_id"], sent["error"]) == (1, "<id@example.com>", None)
    assert (sent["sender"], sent["to_recipients"], sent["cc_recipients"], sent["subject"]) == (
        "reports@example.com", "a@example.com, b@example.com", "c@example.com", "Report")
    assert sent["sent_at"] is not None and sent["updated_at"] >= sent["sent_at"]
    output = capsys.readouterr().out
    assert "RUNNING partner: main.dbx_framework._distribution_files" in output
    assert "EMAIL SENT partner (daily_sales.xlsx), attempt 1" in output


def test_transient_failure_is_retried(spark, report):
    effects = [smtplib.SMTPServerDisconnected("dropped"), "<id@example.com>"]
    with mock.patch.object(emailing_functions, "send_email_message", side_effect=effects):
        with distribution(spark) as dist:
            dist.file_generated(report, row_count=3)
            send(dist)
    retry, sent = rows(spark)[-2:]
    assert (retry["status"], retry["attempts"]) == ("RUNNING", 1)
    assert "SMTPServerDisconnected" in retry["error"]
    assert (sent["status"], sent["attempts"], sent["error"]) == ("SENT", 2, None)


def test_permanent_failure_is_not_retried(spark, report, capsys):
    refused = smtplib.SMTPRecipientsRefused({"a@example.com": (550, b"no such user")})
    with mock.patch.object(emailing_functions, "send_email_message", side_effect=refused) as smtp:
        with pytest.raises(smtplib.SMTPRecipientsRefused):
            with distribution(spark) as dist:
                dist.file_generated(report, row_count=3)
                send(dist)
    assert smtp.call_count == 1
    last = rows(spark)[-1]
    assert (last["status"], last["attempts"], last["sent_at"]) == ("FAILED", 1, None)
    assert "SMTPRecipientsRefused" in last["error"]
    assert "FAILED partner: SMTPRecipientsRefused:" in capsys.readouterr().out


def test_failure_before_the_file_is_generated(spark):
    with pytest.raises(ValueError):
        with distribution(spark):
            raise ValueError("no data for the day")
    last = rows(spark)[-1]
    assert (last["status"], last["attempts"], last["file_name"], last["row_count"]) == ("FAILED", 0, None, None)
    assert last["error"] == "ValueError: no data for the day"


def test_block_without_send_is_failed(spark, report, capsys):
    with distribution(spark) as dist:
        dist.file_generated(report, row_count=0)
    assert (rows(spark)[-1]["status"], rows(spark)[-1]["error"]) == ("FAILED", "the file was not delivered")
    assert "FAILED partner: the file was not delivered" in capsys.readouterr().out


def test_error_after_send_keeps_sent(spark, report):
    with mock.patch.object(emailing_functions, "send_email_message", return_value="<id@example.com>"):
        with pytest.raises(OSError):
            with distribution(spark) as dist:
                dist.file_generated(report, row_count=3)
                send(dist)
                raise OSError("cleanup failed")
    assert [r["status"] for r in rows(spark)][-1] == "SENT"


def test_retried_task_merges_into_its_row_and_keeps_attempts(spark, report):
    spark.catalog.tableExists.return_value = True
    with mock.patch.object(dl, "_previous_row", return_value={"attempts": 2}), \
         mock.patch.object(emailing_functions, "send_email_message", return_value="<id@example.com>"):
        with distribution(spark) as dist:
            dist.file_generated(report, row_count=3)
            send(dist)
    assert rows(spark)[-1]["attempts"] == 3
    spark.createDataFrame.return_value.write.mode.assert_not_called()  # no second row for the same file
    merge = spark.sql.call_args.args[0]
    assert "MERGE INTO main.dbx_framework._distribution_files" in merge
    assert re.search(r"t\.run_id <=> s\.run_id", merge)
    # Every column by name: an older table may have another column, which UPDATE SET * would look for in the row.
    columns = dl.fields(dl.Distribution.SCHEMA)
    assert "*" not in merge
    assert f"UPDATE SET {', '.join(f't.{c} = s.{c}' for c in columns)}" in merge
    assert f"INSERT ({', '.join(columns)}) VALUES ({', '.join(f's.{c}' for c in columns)})" in merge


def test_send_email_message_returns_its_message_id():
    from dbx_framework.emailing_functions import send_email_message

    with mock.patch("dbx_framework.emailing_functions.smtplib.SMTP") as smtp:
        server = smtp.return_value.__enter__.return_value
        server.send_message.return_value = {}
        message_id = send_email_message("x", ["to@example.com"], smtp_server="smtp", email_from="from@example.com")
    sent = server.send_message.call_args.args[0]
    assert message_id == sent["Message-ID"]
    assert message_id.endswith("@example.com>")


def test_sender_with_a_display_name():
    from dbx_framework.emailing_functions import send_email_message

    with mock.patch("dbx_framework.emailing_functions.smtplib.SMTP") as smtp:
        server = smtp.return_value.__enter__.return_value
        server.send_message.return_value = {}
        message_id = send_email_message("x", ["to@example.com"], smtp_server="smtp",
                                        email_from='"Daily Sales" <Reports@example.com>')
    message = server.send_message.call_args.args[0]
    sender = message["From"].addresses[0]
    assert (sender.display_name, sender.addr_spec) == ("Daily Sales", "Reports@example.com")
    assert server.send_message.call_args.kwargs["from_addr"] == "Reports@example.com"
    assert message_id.endswith("@example.com>")
    with pytest.raises(ValueError, match="no email address"):
        send_email_message("x", ["to@example.com"], smtp_server="smtp", email_from="Reports")
