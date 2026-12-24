"""Tests for report exports and SMTP composition, without external services."""
from email import message_from_string
from pathlib import Path
from unittest import mock
import unittest

import pandas as pd

from dbx_framework.emailing_functions import build_html_email_content, send_email_message
from dbx_framework.excel_functions import add_mail_attachments, export_table_to_excel, import_excel_to_df


class Spark:
    def __init__(self, tables):
        self.tables = tables

    def table(self, name):
        return self.tables[name]


class Frame:
    def __init__(self, **values):
        self.data = pd.DataFrame(values)

    def toPandas(self):
        return self.data


class EmailExcelTests(unittest.TestCase):
    def setUp(self):
        import tempfile
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name)
        self.spark = Spark({"db.one": Frame(value=[1, 2]), "db.two": Frame(other=["a"])})

    def test_export_preserves_other_sheets_and_replaces_requested_sheet(self):
        path = self.path / "nested" / "report.xlsx"
        export_table_to_excel("db.one", path, "First", spark=self.spark)
        export_table_to_excel("db.two", path, "Second", spark=self.spark)
        export_table_to_excel("db.two", path, "First", spark=self.spark)
        with pd.ExcelFile(path) as workbook:
            self.assertEqual(set(workbook.sheet_names), {"First", "Second"})
            self.assertEqual(pd.read_excel(workbook, sheet_name="First")["other"].tolist(), ["a"])

    def test_attachments_share_a_workbook_and_csv_export(self):
        files = add_mail_attachments({"db.one": "report:One", "db.two": "report:Two"}, self.path, spark=self.spark)
        self.assertEqual(len(files), 1)
        with pd.ExcelFile(files[0]) as workbook:
            self.assertEqual(workbook.sheet_names, ["One", "Two"])
        csv = export_table_to_excel("db.one", self.path / "report.csv", spark=self.spark)
        self.assertEqual(pd.read_csv(csv)["value"].tolist(), [1, 2])

    def test_import_normalizes_columns_and_preserves_nulls_and_empty_sheets(self):
        path = self.path / "input.xlsx"
        with pd.ExcelWriter(path, engine="openpyxl") as writer:
            pd.DataFrame({"Asset #": ["A", None], "Value ($)": [None, "2"]}).to_excel(
                writer, sheet_name="Data", index=False)
            pd.DataFrame(columns=["Asset #"]).to_excel(writer, sheet_name="Empty", index=False)
        spark = mock.Mock()
        import_excel_to_df(path, "Data", use_null_for_empty=True, spark=spark)
        rows, schema = spark.createDataFrame.call_args.args
        self.assertEqual(rows, [("A", None), (None, "2")])
        self.assertEqual(schema.fieldNames(), ["ASSET", "VALUE"])
        import_excel_to_df(path, "Empty", spark=spark)
        rows, schema = spark.createDataFrame.call_args.args
        self.assertEqual(rows, [])
        self.assertEqual(schema.fieldNames(), ["ASSET"])

    def test_send_with_cc_attachment_and_tls(self):
        attachment = self.path / "report.xlsx"
        attachment.write_bytes(b"attachment bytes")
        with mock.patch("dbx_framework.emailing_functions.smtplib.SMTP") as smtp:
            server = smtp.return_value.__enter__.return_value
            server.send_message.return_value = {}
            send_email_message("Report", ["to@example.com"], build_html_email_content(txt_h1="Hello"),
                               ["cc@example.com"], [attachment], smtp_server="smtp.example.com",
                               smtp_port=587, email_from="from@example.com", starttls=True,
                               username="user", password="secret")
        server.starttls.assert_called_once()
        server.login.assert_called_once_with("user", "secret")
        args, kwargs = server.send_message.call_args
        self.assertEqual(kwargs["to_addrs"], ["to@example.com", "cc@example.com"])
        message = message_from_string(args[0].as_string())
        parts = list(message.walk())
        self.assertIn(b"Hello", parts[1].get_payload(decode=True))
        self.assertEqual(parts[2].get_filename(), "report.xlsx")
        self.assertEqual(parts[2].get_payload(decode=True), b"attachment bytes")

    def test_failures_are_reported(self):
        with self.assertRaises(ValueError):
            add_mail_attachments({"db.one": "same:X", "db.two": "same:X"}, self.path, spark=self.spark)
        with mock.patch("dbx_framework.emailing_functions.smtplib.SMTP") as smtp:
            smtp.return_value.__enter__.return_value.send_message.return_value = {"x@example.com": (550, b"no")}
            import smtplib
            with self.assertRaises(smtplib.SMTPRecipientsRefused):
                send_email_message("x", ["x@example.com"], smtp_server="smtp", email_from="from@example.com")


if __name__ == "__main__":
    unittest.main()
