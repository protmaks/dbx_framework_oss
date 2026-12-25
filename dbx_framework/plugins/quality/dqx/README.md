# dqx

Checks a Bronze SCD2 table against its source with DQX rules. Kind: `quality`.

## Settings

The plugin has no settings of its own. The rules of a table are in `dq/bronze_<source>/<table>/dqx.json`
([dq/README.md](../../../../dq/README.md)).

It loads without the [`snowflake`](../../source/snowflake/README.md) plugin, but a check reads the source through it: with
`snowflake` switched off the check fails.

## Use

The jobs `<source>__<entity> - [dq_bronze]` run `dbx_framework/dq/dqx/run_dq.py`, which takes this plugin from the
environment of its connector config:

```python
from dbx_framework.core.plugins import plugins_of

outcomes, failed = plugins_of(args.connector_config).get("dqx", "quality").check(spark, args)
```

- `args` are the arguments of the job.
- `check` writes `_dq_results` and `_dq_issues` and returns the outcomes and the failed rules, `{name: status}`.
- When rules failed, the job sends the event `check_failed` with `table`, `failed`, `catalog` and `run_id`, and fails.

The rules and the engine are in [`dbx_framework/dq/dqx`](../../../dq/dqx/README.md).
