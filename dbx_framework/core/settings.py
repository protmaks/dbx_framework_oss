"""Settings per environment: config/<env>/<name>.json, on top of config/base/<name>.json for what does not depend on the
environment.

Where a job connects and whom it writes to always belongs to the environment (ENVIRONMENT_KEYS), even when the values
are the same today: base must not hold it, so a new environment never inherits the servers of another one.

read_settings("<root>/config/prd/distributions/daily_sales_partner_sftp.json") merges
config/base/distributions/daily_sales_partner_sftp.json and the prd file: objects are merged key by key, any other value
(a list too) of the environment replaces the one of base. Either file may be missing, not both; the folder of the
environment must exist, so a misspelled environment never runs on the base settings.
Secrets never live in these files: a setting names the secret (password_secret, host_key_secret, key_vault), the job
reads it from the secret scope.
"""
import json
from pathlib import Path


CONFIG_DIR = "config"
BASE = "base"
# Keys that would hold a secret itself. Inside key_vault the same names hold the name of the secret.
SECRET_KEYS = {"password", "private_key", "private_key_password", "private_key_passphrase", "token", "host_key"}
SECRET_NAMES = "key_vault"
# Set by every environment for itself, never in base: servers, accounts, names of secrets, recipients, and the
# permission to deliver to the Volume instead of the recipient.
ENVIRONMENT_KEYS = {
    "allow_volume_delivery",
    "smtp_server", "smtp_port", "starttls", "use_ssl",
    "host", "port", "username", "remote_dir", "destination",
    "secret_scope", "username_secret", "password_secret", "host_key_secret", SECRET_NAMES,
    "to", "cc",
    "connection", "database", "sf_url", "sf_account", "sf_warehouse",
    # Who sees what (governance.json).
    "full_access", "pii_readers", "all_rows_readers", "row_scopes",
}


def _read(path):
    settings = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(settings, dict):
        raise ValueError(f"Settings {path} must contain an object")
    return settings


def merge(base, override):
    """override on top of base; only objects are merged, a list is replaced as a whole."""
    merged = dict(base)
    for key, value in override.items():
        if isinstance(value, dict) and isinstance(merged.get(key), dict):
            value = merge(merged[key], value)
        merged[key] = value
    return merged


def split_path(path):
    """(config folder, environment, name) of config/<env>/<name>.json; None for a file outside such a folder."""
    parts = Path(path).parts
    for i in range(len(parts) - 3, -1, -1):
        if parts[i] == CONFIG_DIR:
            return Path(*parts[:i + 1]), parts[i + 1], Path(*parts[i + 2:])
    return None


def check_no_secrets(settings, path):
    for key, value in settings.items():
        if key in SECRET_KEYS and value:
            raise ValueError(f"Settings {path} hold a value for {key!r}: keep it in a secret scope and name the secret")
        if isinstance(value, dict) and key != SECRET_NAMES:
            check_no_secrets(value, path)


def check_base(settings, path):
    """Reject settings of an environment in a base file, at any depth."""
    for key, value in settings.items():
        if key in ENVIRONMENT_KEYS:
            raise ValueError(f"Settings {path} hold {key!r}: set it in the file of every environment, not in {BASE}")
        if isinstance(value, dict):
            check_base(value, path)


def read_settings(path):
    """The settings of one environment: its file on top of the base file of the same name."""
    path = Path(path)
    layers = [path]
    location = split_path(path)
    if location is not None:
        config, env, name = location
        if not (config / env).is_dir():
            # Not FileNotFoundError: callers with optional settings must not take a wrong environment for "not set".
            raise ValueError(f"Unknown environment {env!r}: no folder {config / env}")
        layers.insert(0, config / BASE / name)
    layers = [p for p in layers if p.is_file()]
    if not layers:
        raise FileNotFoundError(f"No settings {path}, neither for the environment nor in {CONFIG_DIR}/{BASE}")
    settings = {}
    for layer in layers:
        values = _read(layer)
        if layer != path:
            check_base(values, layer)
        settings = merge(settings, values)
    check_no_secrets(settings, path)
    return settings
