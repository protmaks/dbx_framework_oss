"""Settings: every environment sets its own servers and recipients, config/base holds the rest."""
import json
from pathlib import Path

import pytest

from dbx_framework.core.settings import read_settings


ROOT = Path(__file__).resolve().parents[2]
ENVS = ("dev", "uat", "prd")


@pytest.fixture
def config(tmp_path):
    def write(path, settings):
        target = tmp_path / "config" / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(settings), encoding="utf-8")
        return target
    return write


def test_the_environment_wins_and_objects_are_merged(config):
    config("base/x.json", {"mode": "a", "level": 1, "tags": ["a", "b"], "enabled": {"one": True, "two": True}})
    path = config("dev/x.json", {"mode": "b", "tags": ["c"], "enabled": {"two": False}})
    assert read_settings(path) == {"mode": "b", "level": 1, "tags": ["c"], "enabled": {"one": True, "two": False}}


@pytest.mark.parametrize("settings, key", [
    ({"smtp_server": "relay"}, "smtp_server"),
    ({"type": "sftp", "host": "h"}, "host"),
    ({"to": ["a@example.com"]}, "to"),
    ({"channel": {"password_secret": "secret-name"}}, "password_secret"),
    ({"allow_volume_delivery": True}, "allow_volume_delivery"),
])
def test_base_may_not_hold_a_server_a_secret_name_a_recipient_or_a_permission(config, settings, key):
    config("base/x.json", settings)
    path = config("dev/x.json", {"mode": "a"})
    with pytest.raises(ValueError, match=f"base/x.json hold '{key}': set it in the file of every environment"):
        read_settings(path)


def test_one_of_the_two_files_is_enough(config, tmp_path):
    config("base/shared.json", {"a": 1})
    path = config("dev/own.json", {"b": 2})
    assert read_settings(tmp_path / "config/dev/shared.json") == {"a": 1}
    assert read_settings(path) == {"b": 2}
    with pytest.raises(FileNotFoundError, match="neither for the environment nor in config/base"):
        read_settings(tmp_path / "config/dev/none.json")


def test_an_unknown_environment_does_not_fall_back_to_base(config, tmp_path):
    config("base/shared.json", {"a": 1})
    with pytest.raises(ValueError, match="Unknown environment 'prod'"):
        read_settings(tmp_path / "config/prod/shared.json")


def test_a_secret_in_the_settings_is_rejected(config):
    with pytest.raises(ValueError, match="'password'"):
        read_settings(config("dev/a.json", {"password": "x"}))
    with pytest.raises(ValueError, match="'token'"):
        read_settings(config("dev/b.json", {"api": {"token": "x"}}))
    # Inside key_vault the value is the name of the secret.
    assert read_settings(config("dev/c.json", {"key_vault": {"private_key": "secret-name"}}))


def test_shipped_settings_are_readable_in_every_environment():
    names = {p.relative_to(p.parents[len(p.relative_to(ROOT / "config").parts) - 2]).as_posix()
             for p in (ROOT / "config" / "base").rglob("*.json")}
    assert "plugins.json" in names
    for env in ENVS:
        for name in names:
            assert read_settings(ROOT / "config" / env / name), (env, name)


def test_environment_files_do_not_repeat_base():
    for env in ENVS:
        for path in (ROOT / "config" / env).rglob("*.json"):
            base = ROOT / "config" / "base" / path.relative_to(ROOT / "config" / env)
            shared = json.loads(base.read_text(encoding="utf-8")) if base.is_file() else {}
            own = json.loads(path.read_text(encoding="utf-8"))
            assert not [k for k, v in own.items() if k in shared and shared[k] == v], path
