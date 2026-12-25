"""The volume plugin puts a file in the folder of its table and distribution, and never leaves a partial one."""
from unittest import mock

import pytest

from dbx_framework.config.distributions import load_distribution
from dbx_framework.core.plugins import load_plugins
from dbx_framework.plugins.delivery.volume.plugin import Volume
from tests.conftest import ROOT


# The SFTP distributions: outside prd they all deliver to the Volume.
DISTRIBUTIONS = sorted((ROOT / "catalog").glob("*/gold_*/distributions/*_sftp.json"))


@pytest.fixture
def report(tmp_path):
    path = tmp_path / "orders.csv"
    path.write_bytes(b"a,b\n1,2\n")
    return path


def files(folder):
    return {str(p.relative_to(folder)): p.read_bytes() for p in folder.rglob("*") if p.is_file()}


@pytest.mark.parametrize("env", ["dev", "uat", "prd"])
def test_it_is_switched_on_in_every_environment(env):
    assert "volume" in load_plugins(env).names("delivery")


@pytest.mark.parametrize("path", DISTRIBUTIONS, ids=lambda path: path.name)
def test_a_shipped_distribution_lands_in_the_folder_of_its_table_and_name(path, report, tmp_path):
    config = load_distribution(path, "dev", load_plugins("dev"))
    result = Volume().deliver(report, {**config, "volume_folder": str(tmp_path / "volume")})
    # <schema>/<table>/<display_name>: people look for the files there.
    folder = "/".join([*config["source_table"].split("."), config["display_name"]])
    assert files(tmp_path / "volume") == {f"{folder}/orders.csv": b"a,b\n1,2\n"}
    assert result == {"volume_path": str(tmp_path / "volume" / folder)}


def test_a_file_of_the_same_name_is_replaced_and_no_partial_file_is_left(report, tmp_path):
    folder = tmp_path / "volume"
    folder.mkdir()
    (folder / "orders.csv").write_bytes(b"old")
    assert Volume().deliver(report, {"volume_folder": folder}) == {"volume_path": str(folder)}
    assert files(folder) == {"orders.csv": b"a,b\n1,2\n"}


def test_a_file_in_the_folder_already_is_kept(report):
    Volume().deliver(report, {"volume_folder": report.parent})
    assert files(report.parent) == {"orders.csv": b"a,b\n1,2\n"}


def test_a_failed_copy_keeps_the_previous_file(report, tmp_path):
    folder = tmp_path / "volume"
    folder.mkdir()
    (folder / "orders.csv").write_bytes(b"old")
    with mock.patch("dbx_framework.volume_functions.shutil.copyfile", side_effect=OSError("lost")) as copy:
        with pytest.raises(OSError) as error:
            Volume().deliver(report, {"volume_folder": folder})
    assert copy.call_count == 1
    assert Volume().is_transient(error.value)
    assert files(folder) == {"orders.csv": b"old"}


@pytest.mark.parametrize("folder", ["", " ", None])
def test_without_a_folder_nothing_is_copied(folder, report):
    with mock.patch("dbx_framework.volume_functions.copy_file") as copy:
        with pytest.raises(ValueError, match="no volume_folder"):
            Volume().deliver(report, {"volume_folder": folder})
        with pytest.raises(ValueError, match="no volume_folder"):
            Volume().describe({"volume_folder": folder})
    copy.assert_not_called()


def test_the_folder_is_known_before_the_delivery():
    config = {"volume_folder": "/Volumes/v", "source_table": "gold.orders", "display_name": "Orders Partner"}
    assert Volume().describe(config) == {"volume_path": "/Volumes/v/gold/orders/Orders Partner"}


@pytest.mark.parametrize("error", [PermissionError(), FileNotFoundError(), NotADirectoryError(), ValueError()])
def test_a_wrong_path_or_permission_is_not_repeated(error):
    assert not Volume().is_transient(error)
