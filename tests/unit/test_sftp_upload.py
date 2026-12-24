"""A local SFTP server, shared with test_plugin_sftp.py, and upload_sftp without a host key."""
import os
import socket
import threading

import pytest

paramiko = pytest.importorskip("paramiko")

from dbx_framework.sftp_functions import upload_sftp  # noqa: E402


class Server(paramiko.ServerInterface):
    def check_auth_password(self, username, password):
        ok = (username, password) == ("user", "secret")
        return paramiko.AUTH_SUCCESSFUL if ok else paramiko.AUTH_FAILED

    def check_channel_request(self, kind, chanid):
        return paramiko.OPEN_SUCCEEDED


def sftp_files(root):
    class Files(paramiko.SFTPServerInterface):
        def _path(self, path):
            return os.path.join(root, path.lstrip("/"))

        def open(self, path, flags, attr):
            handle = paramiko.SFTPHandle(flags)
            handle.writefile = handle.readfile = open(self._path(path), "wb")
            return handle

        def stat(self, path):
            try:
                return paramiko.SFTPAttributes.from_stat(os.stat(self._path(path)))
            except OSError as exc:
                return paramiko.SFTPServer.convert_errno(exc.errno)

        def posix_rename(self, old, new):
            os.replace(self._path(old), self._path(new))
            return paramiko.SFTP_OK

    return Files


@pytest.fixture
def server(tmp_path, monkeypatch):
    """(port, host key line, folder of the received files); the client has no known_hosts, like a job cluster."""
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    root = tmp_path / "remote"
    root.mkdir()
    key = paramiko.ECDSAKey.generate()
    listener = socket.create_server(("127.0.0.1", 0))
    transports = []

    def serve():
        while True:
            try:
                connection, _ = listener.accept()
            except OSError:  # the test is over
                return
            transport = paramiko.Transport(connection)
            transports.append(transport)
            transport.add_server_key(key)
            transport.set_subsystem_handler("sftp", paramiko.SFTPServer, sftp_files(str(root)))
            try:
                transport.start_server(server=Server())
            except (paramiko.SSHException, EOFError):  # the client rejected the host key
                pass

    threading.Thread(target=serve, daemon=True).start()
    yield listener.getsockname()[1], f"{key.get_name()} {key.get_base64()}", root
    listener.close()
    for transport in transports:
        transport.close()


def test_without_a_host_key_an_unknown_server_is_rejected(server, tmp_path):
    # The plugin always passes a host key: test_plugin_sftp.py uploads with the right and with another one.
    port, _, root = server
    local = tmp_path / "orders.csv"
    local.write_text("a,b\n1,2\n", encoding="utf-8")
    with pytest.raises(paramiko.SSHException, match="not found in known_hosts"):
        upload_sftp(local, "/", host="127.0.0.1", port=port, username="user", password="secret", host_key=None,
                    timeout=10)
    assert not list(root.iterdir())
