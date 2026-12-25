# Settings

[Documentation](../README.md) / [Shared functions](README.md) / Settings

Every environment has its own settings:

```
config/dev/<name>.json      settings of dev
config/uat/<name>.json      settings of uat
config/prd/<name>.json      settings of prd
config/base/<name>.json     settings that do not depend on the environment
```

A job reads the file of its environment (`${var.connector_env}`) on top of the base file of the same name:

```python
from dbx_framework.core.settings import read_settings

settings = read_settings(f"{root}/config/{env}/email.json")
```

**Servers, accounts, names of secrets and recipients are set in every environment**, even when the values happen to be
equal. `read_settings` rejects them in `config/base` (`ENVIRONMENT_KEYS` in `dbx_framework/core/settings.py`), so a
changed prd server never changes dev, and a new environment never inherits the servers of another one. `config/base` is
for the rest: which plugins are on, the type of a channel, the schedule table.

- Objects are merged key by key. Any other value of the environment, a list too, replaces the one of base.
- Either file may be missing, not both. An environment without its own folder is an error.

| File | Content |
|---|---|
| `connectors/<name>.json` | connections: Snowflake, Unity Catalog connections |
| `distributions/<name>.json` | channel of one distribution: SFTP server or email recipients |
| `email.json` | mail server of the environment, used by every email distribution |
| `distribution.json` | `allow_volume_delivery`: distributions may be delivered to the Volume only; not allowed without the file |
| `distribution_schedule.json` | schedule table and the folder of the distributions it lists |
| `governance.json` | who sees personal data and which rows, Data Classification ([Personal data and access](governance.md)) |
| `plugins.json` | plugins switched on ([Plugins](plugins.md)) |
| `<plugin>.json` | settings of one plugin |

## Secrets

Never put a password, key or token in these files: `read_settings` rejects them. Name the secret instead
(`secret_scope`, `password_secret`, `host_key_secret`, or the names inside `key_vault`); the job reads it from the
scope.
