"""The email plugin sends through the mail server of its environment and knows nothing about Excel."""
from pathlib import Path
import smtplib
import subprocess
import sys
from unittest import mock

import pytest

from dbx_framework.core.plugins import load_plugins
from dbx_framework.emailing_functions import build_html_email_content
from dbx_framework.plugins.delivery.email.plugin import Email


ROOT = Path(__file__).resolve().parents[2]
SEND = "dbx_framework.emailing_functions.send_email_message"
RELAY = {"smtp_server": "smtp.example.com", "smtp_port": 25, "starttls": False, "use_ssl": False}
MESSAGE = {"sender": "from@example.com", "to": ["to@example.com"], "cc": [], "subject": "Report", "body": "<p>Hi</p>"}
LOGIN = {"secret_scope": "smtp", "username_secret": "user", "password_secret": "pass"}


def test_it_uses_the_mail_server_of_the_environment(all_plugins):
    assert load_plugins("dev", root=all_plugins).get("email", "delivery").settings == RELAY


def test_the_file_is_attached_to_the_message(tmp_path):
    report = tmp_path / "report.csv"
    report.write_bytes(b"a,b\n")
    with mock.patch("dbx_framework.emailing_functions.smtplib.SMTP") as smtp:
        server = smtp.return_value.__enter__.return_value
        server.send_message.return_value = {}
        result = Email(RELAY).deliver(report, {**MESSAGE, "cc": ["cc@example.com"]})
    assert smtp.call_args.args == ("smtp.example.com", 25)
    server.login.assert_not_called()
    message = server.send_message.call_args.args[0]
    assert (message["Subject"], message["To"], message["Cc"]) == ("Report", "to@example.com", "cc@example.com")
    assert [(part.get_filename(), part.get_content()) for part in message.iter_attachments()] == [
        ("report.csv", b"a,b\n")]
    assert result == {"message_id": message["Message-ID"]}


def test_the_distribution_wins_over_the_environment():
    with mock.patch(SEND) as send:
        Email(RELAY).deliver("f.csv", {**MESSAGE, "smtp_server": "other.example.com"})
    assert send.call_args.kwargs["smtp_server"] == "other.example.com"


def test_the_login_is_read_from_the_secret_scope():
    secret = mock.Mock(side_effect=lambda scope, key: f"{scope}/{key}")
    with mock.patch(SEND) as send:
        Email({**RELAY, **LOGIN}).deliver("f.csv", MESSAGE, secret=secret)
    assert (send.call_args.kwargs["username"], send.call_args.kwargs["password"]) == ("smtp/user", "smtp/pass")


@pytest.mark.parametrize("settings, config, message", [
    ({}, {"sender": ""}, "no sender"),
    ({}, {"to": []}, "no to"),
    ({}, {"subject": None}, "no subject"),
    ({"secret_scope": "smtp"}, {}, "username_secret, password_secret together"),
    (LOGIN, {}, "needs secret"),
])
def test_a_wrong_config_sends_nothing(settings, config, message):
    with mock.patch(SEND) as send, pytest.raises(ValueError, match=message):
        Email({**RELAY, **settings}).deliver("f.csv", {**MESSAGE, **config})
    send.assert_not_called()


def test_the_recipients_are_known_before_the_delivery():
    message = {**MESSAGE, "to": ["a@example.com", "b@example.com"], "cc": ["c@example.com"]}
    assert Email(RELAY).describe(message) == {
        "sender": "from@example.com", "to_recipients": "a@example.com, b@example.com",
        "cc_recipients": "c@example.com", "subject": "Report"}
    assert Email(RELAY).describe(MESSAGE)["cc_recipients"] is None
    with pytest.raises(ValueError, match="no to"):
        Email(RELAY).describe({**MESSAGE, "to": []})


def test_a_title_puts_a_heading_with_the_report_date_above_the_body():
    with mock.patch(SEND) as send:
        Email(RELAY).deliver("f.csv", {**MESSAGE, "title": "Orders", "report_date": "2026-12-10", "body": "3 rows"})
    assert send.call_args.args[2] == build_html_email_content(
        txt_h1="Orders", txt_date="2026-12-10", txt_description="3 rows")


@pytest.mark.parametrize("error, transient", [
    (smtplib.SMTPServerDisconnected("dropped"), True),
    (smtplib.SMTPDataError(451, b"try later"), True),
    (TimeoutError(), True),
    (smtplib.SMTPDataError(550, b"rejected"), False),
    (smtplib.SMTPAuthenticationError(535, b"wrong login"), False),
    (smtplib.SMTPRecipientsRefused({}), False),
    (ValueError("no sender"), False),
])
def test_only_a_temporary_failure_is_worth_repeating(error, transient):
    assert Email(RELAY).is_transient(error) is transient


def test_it_loads_without_the_excel_code():
    code = ("import sys, dbx_framework.plugins.delivery.email.plugin\n"
            "print([m for m in sys.modules if 'excel' in m or m in ('pandas', 'openpyxl')])")
    done = subprocess.run([sys.executable, "-c", code], cwd=ROOT, capture_output=True, text=True, check=True)
    assert done.stdout.strip() == "[]"
