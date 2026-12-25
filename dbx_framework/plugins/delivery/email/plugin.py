"""Delivers a file by email through the mail server of the environment (config/<env>/email.json)."""
from dbx_framework import emailing_functions


AUTH_KEYS = ("secret_scope", "username_secret", "password_secret")


def _login_names(config):
    """(scope, username key, password key) of the mail server; None for a relay without authentication."""
    values = [config.get(key) for key in AUTH_KEYS]
    if not any(values):
        return None
    if not all(values):
        raise ValueError(f"Email needs {', '.join(AUTH_KEYS)} together")
    return values


def _credentials(config, secret):
    names = _login_names(config)
    if names is None:
        return {}
    if secret is None:
        raise ValueError("Email with authentication needs secret, a function (scope, key) -> value")
    scope, username_secret, password_secret = names
    return {"username": secret(scope, username_secret), "password": secret(scope, password_secret)}


def _html(config):
    """The body as it is, or under a heading with the report date when the distribution has a title."""
    if not config.get("title"):
        return config.get("body")
    return emailing_functions.build_html_email_content(
        txt_h1=config["title"], txt_date=config.get("report_date"), txt_description=config.get("body"))


class Email:
    def __init__(self, settings):
        self.settings = settings

    def describe(self, config):
        """Check the config and return the columns of the distribution log known before the delivery."""
        config = {**self.settings, **config}
        missing = [key for key in ("sender", "to", "subject") if not config.get(key)]
        if missing:
            raise ValueError(f"Email distribution has no {', '.join(missing)}")
        _login_names(config)
        return {
            "sender": config["sender"], "to_recipients": ", ".join(config["to"]),
            "cc_recipients": ", ".join(config.get("cc") or []) or None, "subject": config["subject"],
        }

    def deliver(self, path, config, *, secret=None):
        """Send one email with the file attached; one attempt, the caller repeats it when is_transient(exc).

        config: the settings of the distribution (sender, to, cc) with the subject and the HTML body of the message,
        and an optional title and report_date for a heading above the body.
        Its keys win over the settings of the environment.
        secret(scope, key) returns a secret, for a mail server with authentication.
        Returns the columns to record in the distribution log.
        """
        self.describe(config)
        config = {**self.settings, **config}
        return {"message_id": emailing_functions.send_email_message(
            config["subject"], config["to"], _html(config), config.get("cc") or None, [path],
            email_from=config["sender"], smtp_server=config["smtp_server"], smtp_port=int(config["smtp_port"]),
            starttls=bool(config["starttls"]), use_ssl=bool(config["use_ssl"]), **_credentials(config, secret),
        )}

    def is_transient(self, exc):
        return emailing_functions.is_transient(exc)


def create(settings, registry):
    return Email(settings)
