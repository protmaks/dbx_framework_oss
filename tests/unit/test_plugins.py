"""Plugins are found by folder, switched on per environment and checked before their code runs."""
import json
import sys

import pytest

from dbx_framework.core.events import DELIVERY_SENT, Events
from dbx_framework.core.plugins import PluginError, load_plugins


PACKAGE = "sample_plugins"
CHANNEL = """
class Channel:
    def __init__(self, settings):
        self.settings = settings
    def describe(self, config):
        return {}
    def deliver(self, path):
        return f"{self.settings['folder']}/{path}"
    def is_transient(self, exc):
        return False

def create(settings, registry):
    return Channel(settings)
"""


@pytest.fixture
def site(tmp_path, monkeypatch):
    """A bundle root with its own plugin package: plugin(...) adds a folder, config(...) a settings file."""
    package = tmp_path / PACKAGE
    package.mkdir()
    (package / "__init__.py").write_text("", encoding="utf-8")
    (tmp_path / "config" / "dev").mkdir(parents=True)
    monkeypatch.syspath_prepend(str(tmp_path))

    class Site:
        root = tmp_path

        def plugin(self, name, code=CHANNEL, folder="delivery", **manifest):
            folder = package / folder / name
            folder.mkdir(parents=True)
            data = {"name": name, "version": "1.0.0", "kind": "delivery", **manifest}
            (folder / "plugin.json").write_text(json.dumps(data), encoding="utf-8")
            (folder / "plugin.py").write_text(code, encoding="utf-8")

        def config(self, path, settings):
            target = tmp_path / "config" / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(json.dumps(settings), encoding="utf-8")

        def load(self, env="dev"):
            return load_plugins(env, root=tmp_path, package=PACKAGE)

    yield Site()
    for name in [m for m in sys.modules if m.split(".")[0] == PACKAGE]:
        del sys.modules[name]


def test_a_plugin_needs_only_its_folder_and_a_line_in_the_config(site):
    site.plugin("share", settings={"required": ["folder"]})
    site.config("base/plugins.json", {"enabled": {"share": True}})
    site.config("base/share.json", {"folder": "/base"})
    site.config("dev/share.json", {"folder": "/dev"})
    registry = site.load()
    assert registry.names("delivery") == ["share"]
    assert registry.get("share", "delivery").deliver("a.csv") == "/dev/a.csv"


def test_an_environment_switches_one_plugin_off(site):
    site.plugin("one")
    site.plugin("two")
    site.config("base/plugins.json", {"enabled": {"one": True, "two": True}})
    site.config("dev/plugins.json", {"enabled": {"two": False}})
    registry = site.load()
    assert registry.names("delivery") == ["one"]
    with pytest.raises(PluginError, match="'two' is not enabled; enabled: one"):
        registry.get("two", "delivery")
    with pytest.raises(PluginError, match="of kind 'delivery', not 'exporter'"):
        registry.get("one", "exporter")


def test_required_plugins_are_loaded_first(site):
    site.plugin("a_mail", requires=["z_excel"], code=CHANNEL + "\nSEEN = []\n"
                "def create(settings, registry):\n    registry.get('z_excel', 'delivery')\n    return Channel(settings)\n")
    site.plugin("z_excel")
    site.config("base/plugins.json", {"enabled": {"a_mail": True, "z_excel": True}})
    assert list(site.load().manifests) == ["z_excel", "a_mail"]
    site.config("dev/plugins.json", {"enabled": {"z_excel": False}})
    with pytest.raises(PluginError, match="'a_mail' requires 'z_excel', which is not enabled"):
        site.load()


def test_plugins_that_require_each_other_are_rejected(site):
    site.plugin("a", requires=["b"])
    site.plugin("b", requires=["a"])
    site.config("base/plugins.json", {"enabled": {"a": True, "b": True}})
    with pytest.raises(PluginError, match="a -> b -> a"):
        site.load()


@pytest.mark.parametrize("settings, message", [
    ({}, r"missing \['folder'\]"),
    ({"folder": ""}, r"missing \['folder'\]"),
    ({"folder": "/x", "foldr": "/y"}, r"unknown \['foldr'\]"),
])
def test_wrong_settings_fail_before_any_plugin_code_runs(site, settings, message):
    site.plugin("share", code="raise RuntimeError('imported')", settings={"required": ["folder"]})
    site.config("base/plugins.json", {"enabled": {"share": True}})
    site.config("dev/share.json", settings)
    with pytest.raises(PluginError, match=message):
        site.load()


@pytest.mark.parametrize("manifest, message", [
    ({"kind": "chanel"}, "must be one of"),
    ({"version": ""}, r"missing keys \['version'\]"),
    ({"name": "other"}, "name of the folder"),
    ({"librarys": []}, r"unknown keys \['librarys'\]"),
])
def test_a_wrong_manifest_is_rejected(site, manifest, message):
    site.plugin("share", **{"kind": "delivery", **manifest} if "name" not in manifest else {})
    if "name" in manifest:
        path = site.root / PACKAGE / "delivery" / "share" / "plugin.json"
        path.write_text(json.dumps({"version": "1", "kind": "delivery", **manifest}), encoding="utf-8")
    site.config("base/plugins.json", {"enabled": {"share": True}})
    with pytest.raises(PluginError, match=message):
        site.load()


@pytest.mark.parametrize("libraries, full", [
    (["some-lib==0.16.0"], "1.2.0+0.16.0"),
    (["some-lib==0.16.0", "other>=1,<2"], "1.2.0+0.16.0"),
    (["some-lib>=3.0,<6"], "1.2.0"),        # a range is no single version
    (["one==1.0", "two==2.0"], "1.2.0"),    # nor are two libraries
    ([], "1.2.0"),
])
def test_the_full_version_names_the_pinned_library(site, capsys, libraries, full):
    site.plugin("share", version="1.2.0", libraries=libraries)
    site.config("base/plugins.json", {"enabled": {"share": True}})
    assert site.load().manifests["share"].full_version == full
    assert f"Plugins of dev: share {full}\n" in capsys.readouterr().out


@pytest.mark.parametrize("version", ["1.0.0+0.16.0", "1.0.0160", "1.0", 1.0, "v1.0.0"])
def test_the_version_of_a_plugin_is_its_own_three_numbers(site, version):
    site.plugin("share", version=version)
    site.config("base/plugins.json", {"enabled": {"share": True}})
    with pytest.raises(PluginError, match="must be like 1.0.0; the version of a library belongs in libraries"):
        site.load()


def test_the_shipped_plugins_are_logged_with_their_versions(all_plugins, capsys):
    load_plugins("dev", root=all_plugins)
    [line] = [text for text in capsys.readouterr().out.splitlines() if "Plugins of dev:" in text]
    assert "dqx 1.0.0+0.16.0, email 1.0.0, " in line


def test_a_plugin_without_the_methods_of_its_kind_is_rejected(site):
    site.plugin("share", code="def create(settings, registry):\n    return object()\n")
    site.config("base/plugins.json", {"enabled": {"share": True}})
    with pytest.raises(PluginError, match=r"no methods \['describe', 'deliver', 'is_transient'\]"):
        site.load()


def test_an_enabled_plugin_without_a_folder_is_rejected(site):
    site.config("base/plugins.json", {"enabled": {"ghost": True}})
    with pytest.raises(PluginError, match="'ghost' has no"):
        site.load()


def test_a_plugin_in_the_folder_of_another_kind_is_rejected(site):
    site.plugin("share", folder="exporter")
    site.config("base/plugins.json", {"enabled": {"share": True}})
    with pytest.raises(PluginError, match="kind 'delivery' belongs in the folder delivery/, not exporter/"):
        site.load()


def test_a_name_is_used_by_one_plugin_only(site):
    site.plugin("share")
    site.plugin("share", folder="exporter", kind="exporter")
    site.config("base/plugins.json", {"enabled": {"share": True}})
    with pytest.raises(PluginError, match="'share' is in several folders, its name must be unique"):
        site.load()


def test_a_plugin_subscribes_to_events(site):
    site.plugin("share", code=CHANNEL + "\nSEEN = []\ndef subscribe(events, settings):\n"
                                        "    events.on('delivery_sent', SEEN.append)\n")
    site.config("base/plugins.json", {"enabled": {"share": True}})
    site.load().events.emit(DELIVERY_SENT, file_name="a.csv")
    assert [dict(d) for d in sys.modules[f"{PACKAGE}.delivery.share.plugin"].SEEN] == [{"file_name": "a.csv"}]


def test_a_handler_can_neither_change_the_details_nor_fail_the_run(capsys):
    events, seen = Events(), []

    def broken(details):
        details["file_name"] = "other.csv"

    events.on(DELIVERY_SENT, broken)
    events.on(DELIVERY_SENT, lambda details: seen.append(details["file_name"]))
    events.emit(DELIVERY_SENT, file_name="a.csv")
    assert seen == ["a.csv"]
    assert "broken" in capsys.readouterr().out
    with pytest.raises(ValueError, match="Unknown event"):
        events.on("delivery_send", broken)


@pytest.mark.parametrize("env", ["dev", "uat", "prd"])
def test_shipped_plugins_load_in_every_environment(env):
    load_plugins(env)


def test_an_unknown_environment_is_an_error_not_an_empty_registry(site):
    site.config("base/plugins.json", {"enabled": {}})
    with pytest.raises(ValueError, match="Unknown environment 'prod'"):
        site.load("prod")
