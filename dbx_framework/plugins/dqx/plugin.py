"""Checks a Bronze SCD2 table against its source with the DQX rules of dbx_framework/dq/dqx."""


class Dqx:
    def check(self, spark, args):
        """Run and persist the DQ of one dataset; returns the outcomes and the failed rules ({name: status}).

        args: the arguments of the DQ job (dbx_framework/dq/dqx/run_dq.py, parse_args).
        """
        # Imported here: every job loads the enabled plugins, only the DQ jobs need the rules and the engine.
        from dbx_framework.dq.dqx import run_dq

        return run_dq.run(args, spark)


def create(settings, registry):
    return Dqx()
