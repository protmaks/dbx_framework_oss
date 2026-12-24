# Plugins

[Documentation](../README.md) / [Shared functions](README.md) / Plugins

A plugin is an optional part of the framework in its own folder. Adding one changes no framework code:

1. Create `dbx_framework/plugins/<name>/` with `__init__.py`, `plugin.json` and `plugin.py`.
2. Put its settings in `config/<env>/<name>.json` of every environment; what does not depend on the environment may go
   to `config/base/<name>.json` ([Settings](settings.md)).
3. Switch it on in `config/base/plugins.json`, or for one environment in `config/<env>/plugins.json`:
   `{"enabled": {"<name>": true}}`.
4. Deploy. A plugin is not switched on at run time: its jobs, libraries and tables are part of the bundle.

`plugin.json`:

```json
{
  "name": "my_channel",
  "version": "1.0.0",
  "kind": "channel",
  "requires": [],
  "libraries": ["some-package>=1.0,<2"],
  "settings": {"required": ["server"], "optional": ["timeout"]},
  "config": ["folder"]
}
```

`config` is for channels: the keys the channel reads from the config of a distribution. Any other key there is
rejected as a typo.

## Versions

`version` is the version of the plugin itself, three numbers. When exactly one library is pinned with `==`, its version
is added after a `+`: `dqx` with `databricks-labs-dqx==0.16.0` is `1.0.0+0.16.0`. The part after the `+` is never
written by hand, it comes from `libraries`. Every job logs the versions it runs with:
`Plugins of dev: dqx 1.0.0+0.16.0, email 1.0.0, ...`.

| Change | From | To |
|---|---|---|
| another version of the library | `1.0.0+0.16.0` | `1.0.0+0.17.0` |
| a fix in the plugin | `1.0.0+0.16.0` | `1.0.1+0.16.0` |
| something new in the plugin | `1.0.0+0.16.0` | `1.1.0+0.16.0` |
| settings or calls that worked before no longer do | `1.0.0+0.16.0` | `2.0.0+0.16.0` |

A pinned library is also in `orchestration/_job_clusters/<plugin>_libraries.yml` for the jobs (`dqx`, `sftp`) and in
`requirements-dev.txt` for the tests: change all three together.

## Methods

`plugin.py` has `create(settings, registry)`, which returns an object with the methods of its kind:

| Kind | Methods |
|---|---|
| `source` | `connect`: opens the source and returns a function that reads from it |
| `exporter` | `export` |
| `channel` | `describe`, `deliver`, `is_transient` |
| `quality` | `check` |
| `notifier` | `notify` |

Every channel is called the same way: `deliver(path, config, secret=...)`. `config` holds the settings of the
distribution, `secret(scope, key)` returns a secret. It makes one attempt and returns the columns to record in the
distribution log. `is_transient(exc)` says whether a failed attempt is worth repeating.

`describe(config)` is called before the file is made. It raises an error for wrong settings and returns the columns of
the distribution log that are known already, such as the recipients or the server: a failed delivery shows them too.
[The shared notebook](distribution.md#the-shared-notebook) runs a distribution through any channel.

Code that uses a plugin asks for it by name and kind:

```python
from dbx_framework.core.plugins import load_plugins

registry = load_plugins("dev")
registry.get("sftp", "channel")
```

`load_plugins` checks every manifest, dependency and setting before it imports any plugin code.

## Available plugins

| Plugin | Kind | What it does |
|---|---|---|
| [`dqx`](../../dbx_framework/plugins/dqx/README.md) | `quality` | Checks a Bronze table against its source with DQX rules |
| [`email`](../../dbx_framework/plugins/email/README.md) | `channel` | Delivers a file as an email attachment |
| [`excel_export`](../../dbx_framework/plugins/excel_export/README.md) | `exporter` | Exports tables to `.xlsx` or `.csv` |
| [`sftp`](../../dbx_framework/plugins/sftp/README.md) | `channel` | Uploads a file to the SFTP server of the distribution |
| [`snowflake`](../../dbx_framework/plugins/snowflake/README.md) | `source` | Reads from Snowflake with the Spark connector |
| [`volume`](../../dbx_framework/plugins/volume/README.md) | `channel` | Copies a file into a Unity Catalog Volume |

## Events

`subscribe(events, settings)` in `plugin.py` is optional. It adds handlers with `events.on(event, handler)`. The
events are `load_finished`, `file_generated`, `delivery_sent`, `delivery_failed` and `check_failed`
(`dbx_framework/core/events.py`). A handler gets read-only details. When it fails, the error is logged and the job
goes on: a broken notification must not send a delivered file again.
