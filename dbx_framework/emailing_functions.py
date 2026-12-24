"""HTML report helpers and SMTP email delivery."""

from email.message import EmailMessage
from email.utils import make_msgid, parseaddr
from html import escape
from pathlib import Path
import smtplib


css_style = "<style type=\"text/css\">.red { color: #da291c; }</style>"


def generate_html_table_for_email(df_spark_name, html_table_width, html_table_name=None):
    """Format a Spark or pandas DataFrame as an HTML table for a report."""
    df = df_spark_name.toPandas() if hasattr(df_spark_name, "toPandas") else df_spark_name
    title = f"<h1>{escape(str(html_table_name))}</h1>" if html_table_name else ""
    width = escape(str(html_table_width), quote=True)
    style = (f"<style>table {{width: {width}; border-collapse: collapse; "
             "font-family: Helvetica, Arial, sans-serif;} "
             "td, th {border: 1px solid black; padding: 8px;} "
             "th {background: #da291c; color: white;}</style>")
    return title + style + css_style + df.to_html(index=False)


def build_html_email_content(txt_h1=None, txt_date=None, txt_h2=None, txt_h3=None,
                             txt_h4=None, txt_description=None, txt_link=None,
                             txt_bottom_text=None):
    """Build HTML content. Text fields may contain intentional HTML markup."""
    content = css_style
    if txt_h1:
        content += f"<h1><b class='red'>{txt_h1}</b></h1>"
    if txt_date:
        content += f"<p>Report date: <b class='red'>{txt_date}</b></p>"
    for tag, value in (("h2", txt_h2), ("h3", txt_h3), ("h4", txt_h4)):
        if value:
            content += f"<{tag}>{value}</{tag}>"
    if txt_description:
        content += f"<p>{txt_description}</p>"
    if txt_link:
        content += f"<p>Link to the <a href='{escape(str(txt_link), quote=True)}'>folder</a></p>"
    if txt_bottom_text:
        content += f"<br><br><p>{txt_bottom_text}</p>"
    return content


def is_transient(exc):
    """A send worth retrying: the server is unreachable, dropped the connection or answered 4xx (try later).

    5xx answers, refused recipients and invalid arguments fail the same way on every attempt.
    """
    if isinstance(exc, (smtplib.SMTPServerDisconnected, smtplib.SMTPConnectError)):
        return True
    if isinstance(exc, smtplib.SMTPResponseException):
        return 400 <= exc.smtp_code < 500
    if isinstance(exc, smtplib.SMTPException):
        return False
    return isinstance(exc, (ConnectionError, TimeoutError))


def send_email_message(mail_subject, emails_to, mail_html_text=None, emails_cc=None,
                       mail_attachments=None, *, smtp_server, email_from, smtp_port=25,
                       username=None, password=None, starttls=False, use_ssl=False, timeout=30):
    """Send HTML email via the supplied SMTP server and return its Message-ID. Credentials may come from secrets.

    The Message-ID is set here, so it is known even when the server only answers "queued"; servers keep an
    existing Message-ID, so it identifies the message in the mail server logs and the recipients' mailboxes.
    email_from may carry a display name ('"Reports" <reports@example.com>'): the From header keeps it, the
    SMTP envelope gets the bare address.
    """
    sender = parseaddr(email_from)[1]
    if "@" not in sender:
        raise ValueError(f"email_from {email_from!r} has no email address")
    if isinstance(emails_to, str) or isinstance(emails_cc, str):
        raise TypeError("emails_to and emails_cc must be lists of addresses")
    recipients = list(emails_to) + list(emails_cc or [])
    if not emails_to:
        raise ValueError("At least one To recipient is required")
    if starttls and use_ssl:
        raise ValueError("Choose either starttls or use_ssl")
    if (username is None) != (password is None):
        raise ValueError("Provide both SMTP username and password")

    message = EmailMessage()
    message["From"] = email_from
    message["To"] = ", ".join(emails_to)
    if emails_cc:
        message["Cc"] = ", ".join(emails_cc)
    message["Subject"] = mail_subject
    message["Message-ID"] = make_msgid(domain=sender.rpartition("@")[2])
    message.set_content(mail_html_text or "", subtype="html")
    for attachment in mail_attachments or []:
        path = Path(attachment)
        message.add_attachment(path.read_bytes(), maintype="application", subtype="octet-stream", filename=path.name)

    smtp_class = smtplib.SMTP_SSL if use_ssl else smtplib.SMTP
    with smtp_class(smtp_server, smtp_port, timeout=timeout) as server:
        if starttls:
            server.starttls()
        if username is not None:
            server.login(username, password)
        refused = server.send_message(message, from_addr=sender, to_addrs=recipients)
        if refused:
            raise smtplib.SMTPRecipientsRefused(refused)
    return message["Message-ID"]
