# Email

[Documentation](../README.md) / [Shared functions](README.md) / Email

See [imports and dependencies](README.md#import-from-a-notebook) before using
these examples in a Databricks notebook. Replace addresses, server settings,
table names and paths with values for your environment.

## Build HTML content

```python
from dbx_framework.emailing_functions import build_html_email_content, generate_html_table_for_email

intro = build_html_email_content(
    txt_h1="Sales report",
    txt_description="Summary for today",
    txt_link="https://example.com/reports",
)
summary = spark.table("dev.gold_sales.daily_sales").limit(10)
html_table = generate_html_table_for_email(
    df_spark_name=summary, html_table_width="800px", html_table_name="Sales"
)
body = intro + html_table
displayHTML(body)
```

`build_html_email_content` accepts HTML markup in its text fields, so pass
trusted content. `generate_html_table_for_email` accepts a Spark or pandas
DataFrame; Spark data is collected on the driver.

## Create attachments

```python
from dbx_framework.excel_functions import add_mail_attachments

attachments = add_mail_attachments(
    {
        "dev.gold_sales.daily_sales": "report.xlsx:Sales",
        "dev.silver_sales.sales_order": "report.xlsx:Orders",
    },
    download_path="/Volumes/dev/reports/files",
    spark=spark,
)
print(attachments)
```

The result is a list of file paths suitable for `mail_attachments`. Tables can
share a workbook using distinct sheet names. Use `None` instead of a filename to
name the file after the table. An existing sheet with the same name is replaced.
If `download_path` is omitted, the function creates a temporary directory; the
caller is responsible for removing it after use. `spark` may be omitted when a
Spark session is active.

## Send a message

```python
from dbx_framework.emailing_functions import send_email_message

send_email_message(
    mail_subject="Sales report",
    emails_to=["recipient@example.com"],
    emails_cc=["copy@example.com"],
    mail_html_text=body,
    mail_attachments=attachments,
    smtp_server="smtp.example.com",
    smtp_port=587,
    email_from="reports@example.com",
    starttls=True,
    username=dbutils.secrets.get(scope="smtp", key="username"),
    password=dbutils.secrets.get(scope="smtp", key="password"),
)
```

This example uses `body` and `attachments` from the preceding examples. SMTP
settings and credentials must match your service, and the compute environment
must be able to reach it. Use `use_ssl=True` for implicit TLS instead of
`starttls=True`. Omit credentials or TLS only if the mail relay supports that
configuration. `emails_cc` and `mail_attachments` are optional; errors are
raised to the caller. No email is sent until the function is called. The
function returns the Message-ID of the message.

## Log a distribution

To record the file and the email in `dbx_framework._distribution_files`,
send it with the `email` plugin inside `file_distribution`: see
[Your own delivery](distribution.md#your-own-delivery).
