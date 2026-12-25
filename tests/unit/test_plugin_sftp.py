"""The sftp plugin uploads to the server of the distribution and only when its host key is the expected one."""
from unittest import mock

import pytest

paramiko = pytest.importorskip("paramiko")

from dbx_framework.core.plugins import read_manifest  # noqa: E402
from dbx_framework.plugins.delivery.sftp.plugin import REQUIRED, Sftp  # noqa: E402
from tests.conftest import ROOT  # noqa: E402
from tests.unit.test_sftp_upload import server  # noqa: E402,F401 - a fixture


UPLOAD = "dbx_framework.sftp_functions.upload_sftp"
CONFIG = {
    "host": "127.0.0.1", "username": "user", "remote_dir": "/", "secret_scope": "scope", "password_secret": "pass",
    "host_key_secret": "key",
}
DISTRIBUTIONS = sorted((ROOT / "catalog").glob("*/gold_*/distributions/*_sftp.json"))


def secrets(**values):
    return lambda scope, key: {("scope", name): value for name, value in values.items()}[scope, key]


@pytest.fixture
def report(tmp_path):
    path = tmp_path / "orders.csv"
    path.write_text("a,b\n1,2\n", encoding="utf-8")
    return path


def test_every_sftp_job_installs_the_library_of_the_plugin():
    # Serverless does not promise paramiko: without it the upload fails after the file is made.
    yaml = pytest.importorskip("yaml")
    paths = sorted((ROOT / "orchestration" / "gold").rglob("*__distribution_sftp.job.yml"))
    assert len(paths) == len(DISTRIBUTIONS)
    for path in paths:
        [job] = yaml.safe_load(path.read_text(encoding="utf-8"))["resources"]["jobs"].values()
        [environment] = job["environments"]
        assert environment["spec"]["dependencies"] == "${var.sftp_libraries}", path
        assert {task["environment_key"] for task in job["tasks"]} == {environment["environment_key"]}, path

    variables = yaml.safe_load(
        (ROOT / "orchestration" / "_job_clusters" / "sftp_libraries.yml").read_text(encoding="utf-8"))["variables"]
    libraries = variables["sftp_libraries"]["default"]
    assert libraries == list(read_manifest(ROOT / "dbx_framework" / "plugins" / "delivery" / "sftp").libraries)
    # The tests run with the version the jobs install.
    assert set(libraries) <= set((ROOT / "requirements-dev.txt").read_text(encoding="utf-8").split())


def test_the_file_arrives_with_the_right_host_key(server, report):  # noqa: F811
    port, host_key, root = server
    result = Sftp().deliver(report, {**CONFIG, "port": port}, secret=secrets(**{"pass": "secret", "key": host_key}))
    assert [(p.name, p.read_text(encoding="utf-8")) for p in root.iterdir()] == [("orders.csv", "a,b\n1,2\n")]
    assert result == {"sftp_host": "127.0.0.1", "remote_path": "/"}


def test_another_host_key_is_rejected_and_not_repeated(server, report):  # noqa: F811
    port, _, root = server
    other = paramiko.ECDSAKey.generate()
    secret = secrets(**{"pass": "secret", "key": f"{other.get_name()} {other.get_base64()}"})
    with pytest.raises(paramiko.BadHostKeyException) as error:
        Sftp().deliver(report, {**CONFIG, "port": port}, secret=secret)
    assert not Sftp().is_transient(error.value)
    assert not list(root.iterdir())


def test_a_wrong_password_is_not_repeated(server, report):  # noqa: F811
    port, host_key, root = server
    with pytest.raises(paramiko.AuthenticationException) as error:
        Sftp().deliver(report, {**CONFIG, "port": port}, secret=secrets(**{"pass": "wrong", "key": host_key}))
    assert not Sftp().is_transient(error.value)
    assert not list(root.iterdir())


def test_a_lost_connection_is_repeated():
    assert Sftp().is_transient(ConnectionResetError())
    assert Sftp().is_transient(TimeoutError())


@pytest.mark.parametrize("key, value", [*((key, "") for key in REQUIRED), ("host", " "), ("host", None)])
def test_an_empty_setting_is_rejected_before_any_connection(key, value):
    secret = mock.Mock()
    with mock.patch(UPLOAD) as upload, pytest.raises(ValueError, match=f"no {key}$"):
        Sftp().deliver("f.csv", {**CONFIG, key: value}, secret=secret)
    upload.assert_not_called()
    secret.assert_not_called()


def test_the_server_is_known_before_the_delivery():
    assert Sftp().describe(CONFIG) == {"sftp_host": "127.0.0.1", "remote_path": "/"}
    with pytest.raises(ValueError, match="no host$"):
        Sftp().describe({**CONFIG, "host": ""})


@pytest.mark.parametrize("port", [-1, "22", 22.5])
def test_a_wrong_port_is_rejected_before_any_connection(port):
    with mock.patch(UPLOAD) as upload, pytest.raises(ValueError, match="invalid port"):
        Sftp().deliver("f.csv", {**CONFIG, "port": port}, secret=mock.Mock())
    upload.assert_not_called()


def test_the_secrets_are_required():
    with mock.patch(UPLOAD) as upload, pytest.raises(ValueError, match="needs secret"):
        Sftp().deliver("f.csv", CONFIG)
    upload.assert_not_called()
