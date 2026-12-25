# Plugins

[Documentation](../README.md) / [Shared functions](README.md) / Plugins

A plugin is an optional part of the framework in its own folder. Adding one changes no framework code:

1. Create `dbx_framework/plugins/<kind>/<name>/` with `__init__.py`, `plugin.json` and `plugin.py`. The folder `<kind>` is
   the `kind` of `plugin.json` ([Methods](#methods)); the first plugin of a kind also needs `<kind>/__init__.py`. The name
   must be unique over all kinds, because the settings and the code use it without the kind.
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
  "kind": "delivery",
  "requires": [],
  "libraries": ["some-package>=1.0,<2"],
  "settings": {"required": ["server"], "optional": ["timeout"]},
  "config": ["folder"]
}
```

`config` is for the kind `delivery`: the keys the channel reads from the config of a distribution. Any other key there is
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
| `delivery` | `describe`, `deliver`, `is_transient` |
| `quality` | `check` |
| `notifier` | `notify` |
| `security` | `classified_columns`, `tag_columns`, `tag_tables`, `protect`, `check_access` |

A plugin of the kind `delivery` is a channel: email, SFTP or a Volume. Every channel is called the same way:
`deliver(path, config, secret=...)`. `config` holds the settings of the distribution, `secret(scope, key)` returns a
secret. It makes one attempt and returns the columns to record in the distribution log. `is_transient(exc)` says
whether a failed attempt is worth repeating.

`describe(config)` is called before the file is made. It raises an error for wrong settings and returns the columns of
the distribution log that are known already, such as the recipients or the server: a failed delivery shows them too.
[The shared notebook](distribution.md#the-shared-notebook) runs a distribution through any channel.

Code that uses a plugin asks for it by name and kind:

```python
from dbx_framework.core.plugins import load_plugins

registry = load_plugins("dev")
registry.get("sftp", "delivery")
```

`load_plugins` checks every manifest, dependency and setting before it imports any plugin code.

## Available plugins

| Kind, folder | Plugin | What it does |
|---|---|---|
| `source` | [`snowflake`](../../dbx_framework/plugins/source/snowflake/README.md) | Reads from Snowflake with the Spark connector |
| `exporter` | [`excel_export`](../../dbx_framework/plugins/exporter/excel_export/README.md) | Exports tables to `.xlsx` or `.csv` |
| `delivery` | [`email`](../../dbx_framework/plugins/delivery/email/README.md) | Delivers a file as an email attachment |
| `delivery` | [`sftp`](../../dbx_framework/plugins/delivery/sftp/README.md) | Uploads a file to the SFTP server of the distribution |
| `delivery` | [`volume`](../../dbx_framework/plugins/delivery/volume/README.md) | Copies a file into a Unity Catalog Volume |
| `quality` | [`dqx`](../../dbx_framework/plugins/quality/dqx/README.md) | Checks a Bronze table against its source with DQX rules |
| `security` | [`governance`](../../dbx_framework/plugins/security/governance/README.md) | Lets only classified columns into Bronze, masks personal data, filters rows |

There is no `notifier` yet, so it has no folder.

## Events

`subscribe(events, settings)` in `plugin.py` is optional. It adds handlers with `events.on(event, handler)`. The
events are `load_finished`, `file_generated`, `delivery_sent`, `delivery_failed` and `check_failed`
(`dbx_framework/core/events.py`). A handler gets read-only details. When it fails, the error is logged and the job
goes on: a broken notification must not send a delivered file again.
