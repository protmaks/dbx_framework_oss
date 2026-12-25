"""Reads from Snowflake with the Spark connector: every query runs inside Snowflake."""
from functools import partial

from dbx_framework.config.connectors import load_spark_connector


class Snowflake:
    def connect(self, spark, connector_config):
        """read(query) -> DataFrame, with the login read from the secret scope once, here.

        connector_config: path of the connection settings, config/<env>/connectors/snowflake_spark.json.
        """
        # Imported here: every job loads the enabled plugins, only the ones that read Snowflake need cryptography.
        from dbx_framework.connections import snowflake_connection

        options = snowflake_connection.get_snowflake_connection_options(load_spark_connector(connector_config))
        return partial(snowflake_connection.read_query, spark, options)


def create(settings, registry):
    return Snowflake()
