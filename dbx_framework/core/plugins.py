"""Plugins: optional parts of the framework, one folder each, switched on per environment.

dbx_framework/plugins/<name>/plugin.json, the manifest:
    {
      "name": "my_channel", "version": "1.0.0", "kind": "channel",
      "requires": [],                            other plugins it needs
      "libraries": ["some-package>=1.0,<2"],     PyPI packages of the jobs that use it; one pinned with == is shown
                                                 after the version of the plugin: 1.0.0+0.16.0 (full_version)
      "settings": {"required": ["server"], "optional": ["timeout"]},
      "config": ["folder"]                       channels: keys it reads from the config of a distribution
    }
dbx_framework/plugins/<name>/plugin.py:
    create(settings, registry) -> the plugin object, with the methods of its kind (KINDS)
    subscribe(events, settings)   optional, dbx_framework/core/events.py

config/<env>/plugins.json on top of config/base/plugins.json: {"enabled": {"my_channel": true}}. An environment
switches one plugin on or off without repeating the others. The settings of a plugin are config/<env>/<name>.json, on
top of config/base/<name>.json for what does not depend on the environment (dbx_framework/core/settings.py).

A plugin is switched on by a deploy, not at run time: its jobs, libraries and tables are part of the bundle.
"""
from dataclasses import dataclass
import importlib
import json
from pathlib import Path
import re

from dbx_framework.core.events import Events
from dbx_framework.core.settings import read_settings, split_path
from dbx_framework.observability import log


ROOT = Path(__file__).resolve().parents[2]
PACKAGE = "dbx_framework.plugins"
# Kind -> methods its object must have.
KINDS = {
    "source": ("connect",),
    "exporter": ("export",),
    "channel": ("describe", "deliver", "is_transient"),
    "quality": ("check",),
    "notifier": ("notify",),
}
_NAME = re.compile(r"^[a-z][a-z0-9_]*$")
_VERSION = re.compile(r"^(0|[1-9]\d*)(\.(0|[1-9]\d*)){2}$")
_KEYS = {"name", "version", "kind", "requires", "libraries", "settings", "config"}


class PluginError(ValueError):
    """A plugin that cannot be used as configured."""


@dataclass(frozen=True)
class Manifest:
    name: str
    version: str
    kind: str
    requires: tuple = ()
    libraries: tuple = ()
    required_settings: tuple = ()
    optional_settings: tuple = ()
    config_keys: tuple = ()

    @property
    def full_version(self):
        """The version of the plugin and, after +, of the library it wraps: 1.0.0+0.16.0. Without one library pinned
        with == there is no single version to name: 1.0.0."""
        pinned = [library.split("==", 1)[1].strip() for library in self.libraries if "==" in library]
        return f"{self.version}+{pinned[0]}" if len(pinned) == 1 else self.version


def read_manifest(folder):
    """The checked plugin.json of a plugin folder."""
    path = Path(folder) / "plugin.json"
    if not path.is_file():
        raise PluginError(f"Plugin {Path(folder).name!r} has no {path}")
    data = json.loads(path.read_text(encoding="utf-8"))
    missing = [key for key in ("name", "version", "kind") if not data.get(key)]
    unknown = sorted(set(data) - _KEYS)
    if missing or unknown:
        raise PluginError(f"{path}: missing keys {missing}, unknown keys {unknown}")
    if data["name"] != Path(folder).name or not _NAME.match(data["name"]):
        raise PluginError(f"{path}: name {data['name']!r} must be the snake_case name of the folder")
    if data["kind"] not in KINDS:
        raise PluginError(f"{path}: kind {data['kind']!r} must be one of {', '.join(KINDS)}")
    if not _VERSION.match(str(data["version"])):
        raise PluginError(f"{path}: version {data['version']!r} must be like 1.0.0; the version of a library belongs "
                          "in libraries")
    settings = data.get("settings", {})
    return Manifest(
        name=data["name"], version=data["version"], kind=data["kind"], requires=tuple(data.get("requires", ())),
        libraries=tuple(data.get("libraries", ())), required_settings=tuple(settings.get("required", ())),
        optional_settings=tuple(settings.get("optional", ())), config_keys=tuple(data.get("config", ())),
    )


def enabled_plugins(root, env):
    """Names of the plugins switched on in the environment, in name order."""
    try:
        enabled = read_settings(Path(root) / "config" / env / "plugins.json").get("enabled", {})
    except FileNotFoundError:
        return []
    wrong = [name for name, on in enabled.items() if not isinstance(on, bool)]
    if wrong:
        raise PluginError(f"config/{env}/plugins.json: enabled must be true or false for {wrong}")
    return sorted(name for name, on in enabled.items() if on)


def load_order(manifests):
    """Manifests with every plugin after the ones it requires."""
    ordered, visiting = [], []

    def visit(name, needed_by):
        if name not in manifests:
            raise PluginError(f"Plugin {needed_by!r} requires {name!r}, which is not enabled")
        if name in visiting:
            raise PluginError(f"Plugins require each other: {' -> '.join([*visiting, name])}")
        if manifests[name] in ordered:
            return
        visiting.append(name)
        for required in manifests[name].requires:
            visit(required, name)
        visiting.pop()
        ordered.append(manifests[name])

    for name in sorted(manifests):
        visit(name, None)
    return ordered


def plugin_settings(manifest, root, env):
    """The settings of a plugin in the environment, checked against its manifest."""
    try:
        settings = read_settings(Path(root) / "config" / env / f"{manifest.name}.json")
    except FileNotFoundError:
        settings = {}
    missing = [key for key in manifest.required_settings if settings.get(key) in (None, "")]
    unknown = sorted(set(settings) - {*manifest.required_settings, *manifest.optional_settings})
    if missing or unknown:
        raise PluginError(f"Settings of plugin {manifest.name!r} in {env}: missing {missing}, unknown {unknown}")
    return settings


class Registry:
    """The plugins of one environment, by name."""

    def __init__(self):
        self.events = Events()
        self.manifests = {}
        self._plugins = {}

    def add(self, manifest, plugin):
        missing = [method for method in KINDS[manifest.kind] if not callable(getattr(plugin, method, None))]
        if missing:
            raise PluginError(f"Plugin {manifest.name!r} of kind {manifest.kind!r} has no methods {missing}")
        self.manifests[manifest.name] = manifest
        self._plugins[manifest.name] = plugin

    def get(self, name, kind):
        """The enabled plugin of that name; kind says what the caller expects of it."""
        if name not in self._plugins:
            raise PluginError(f"Plugin {name!r} is not enabled; enabled: {', '.join(sorted(self._plugins)) or 'none'}")
        if self.manifests[name].kind != kind:
            raise PluginError(f"Plugin {name!r} is of kind {self.manifests[name].kind!r}, not {kind!r}")
        return self._plugins[name]

    def names(self, kind):
        return sorted(name for name, manifest in self.manifests.items() if manifest.kind == kind)


def load_plugins(env, root=ROOT, package=PACKAGE):
    """Registry of the plugins switched on in the environment. Every manifest, dependency and setting is checked before
    any plugin code is imported."""
    folder = Path(importlib.import_module(package).__path__[0])
    manifests = {name: read_manifest(folder / name) for name in enabled_plugins(root, env)}
    ordered = [(manifest, plugin_settings(manifest, root, env)) for manifest in load_order(manifests)]
    registry = Registry()
    for manifest, settings in ordered:
        module = importlib.import_module(f"{package}.{manifest.name}.plugin")
        registry.add(manifest, module.create(settings, registry))
        if hasattr(module, "subscribe"):
            module.subscribe(registry.events, settings)
    versions = ", ".join(f"{name} {manifest.full_version}" for name, manifest in sorted(manifests.items()))
    log(f"Plugins of {env}: {versions or 'none'}")
    return registry


def plugins_of(connector_config):
    """Registry of the environment of a connector config a job passes, config/<env>/connectors/<name>.json."""
    location = split_path(connector_config)
    if location is None:
        raise PluginError(f"Connector config {connector_config} is not in a folder config/<env>")
    _, env, _ = location
    return load_plugins(env)


def connect_source(name, spark, connector_config, **options):
    """The read function of a source plugin, connected with the connector config a job passes. The plugin must be
    enabled in the environment of that file. options: what its connect takes besides, such as secret."""
    return plugins_of(connector_config).get(name, "source").connect(spark, connector_config, **options)
