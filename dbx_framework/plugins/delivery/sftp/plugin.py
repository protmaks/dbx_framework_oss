"""Uploads a file to the SFTP server of a distribution. The host key of the server is always checked."""
from dbx_framework import sftp_functions


# host_key_secret: without the host key a job cluster, which has no known_hosts, rejects every server.
REQUIRED = ("host", "username", "remote_dir", "secret_scope", "password_secret", "host_key_secret")


def _port(config):
    port = config.get("port") or 22
    if not isinstance(port, int) or port < 1:
        raise ValueError(f"SFTP distribution has an invalid port {port!r}")
    return port


class Sftp:
    def describe(self, config):
        """Check the config and return the columns of the distribution log known before the delivery."""
        missing = [key for key in REQUIRED if not str(config.get(key) or "").strip()]
        if missing:
            raise ValueError(f"SFTP distribution has no {', '.join(missing)}")
        _port(config)
        return {"sftp_host": config["host"], "remote_path": config["remote_dir"]}

    def deliver(self, path, config, *, secret=None):
        """Upload the file into remote_dir; one attempt, the caller repeats it when is_transient(exc).

        config: the settings of the distribution, REQUIRED and an optional port (22).
        secret(scope, key) returns a secret: the password and the host key of the server.
        Returns the columns to record in the distribution log.
        """
        columns = self.describe(config)
        if secret is None:
            raise ValueError("SFTP needs secret, a function (scope, key) -> value")
        scope = config["secret_scope"]
        sftp_functions.upload_sftp(
            path, config["remote_dir"], host=config["host"], port=_port(config),
            username=config["username"], password=secret(scope, config["password_secret"]),
            host_key=secret(scope, config["host_key_secret"]),
        )
        return columns

    def is_transient(self, exc):
        return sftp_functions.is_transient(exc)


def create(settings, registry):
    return Sftp()
