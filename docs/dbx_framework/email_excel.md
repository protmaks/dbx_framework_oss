# Complete report example

[Documentation](../README.md) / [Shared functions](README.md) / Complete report example

This notebook example uses both modules to prepare and send a report. See the
[Excel](excel.md) and [email](email.md) guides for individual operations.

The bundle syncs `dbx_framework/**/*.py`. Set up the Python path as described in
[Import from a notebook](README.md#import-from-a-notebook), then import:

```python
from dbx_framework.emailing_functions import (
    build_html_email_content, generate_html_table_for_email, send_email_message,
)
from dbx_framework.excel_functions import add_mail_attachments, export_table_to_excel, import_excel_to_df
```

The compute environment needs `pandas` and `openpyxl`. When `openpyxl` is missing
(classic DBR), `excel_functions` installs it with pip on the first `.xlsx` read or
write; importing the modules or writing CSV installs nothing. Both exports and HTML tables collect Spark
data on the driver, so use them only for reports that fit in driver memory.

```python
# A Unity Catalog Volume path is accessible to the job identity.
path = export_table_to_excel(
    "dev.gold_sales.daily_sales",
    "/Volumes/dev/reports/files/daily_sales.xlsx",
    sheet_name="Sales", spark=spark,
)
# Existing sheets other than Sales are preserved. A .csv path writes CSV.
df = import_excel_to_df(path, "Sales", spark=spark)

body = build_html_email_content(txt_h1="Sales report", txt_description="See attached file.")
# Several tables can be saved to separate sheets of the same workbook.
attachments = add_mail_attachments({
    "dev.gold_sales.daily_sales": "report.xlsx:Sales",
    "dev.silver_sales.sales_order": "report.xlsx:Orders",
}, download_path="/Volumes/dev/reports/files", spark=spark)

send_email_message(
    mail_subject="Sales report", emails_to=["recipient@example.com"],
    emails_cc=["copy@example.com"], mail_html_text=body,
    mail_attachments=attachments,
    smtp_server="smtp.example.com", smtp_port=587,
    email_from="reports@example.com", starttls=True,
    username=dbutils.secrets.get(scope="smtp", key="username"),
    password=dbutils.secrets.get(scope="smtp", key="password"),
)
```

Set the SMTP host, port, sender and authentication to match your mail service;
use `use_ssl=True` for implicit TLS, or omit credentials and TLS only if your
SMTP relay supports that configuration. Network access to the server is needed.
No message is sent until `send_email_message` is called. HTML fields in
`build_html_email_content` accept markup; supply trusted content.

`spark` is optional if there is an active Spark session. For
`add_mail_attachments`, omitting `download_path` creates a temporary directory
that the caller must remove after sending. Excel import reads values as strings,
normalizes column names to uppercase, and falls back to the first sheet with a
warning if the requested sheet is absent. Empty sheets yield no data rows.
