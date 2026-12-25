"""Read a Snowflake table with the reader of the framework and nothing else of it: no config/<env>, no plugin registry,
no loader, no service tables.

Runs on a Databricks cluster that has the Snowflake connector for Spark: the login comes from a secret scope.
"""
from pathlib import Path
import sys

from dbx_framework.plugins.source.snowflake.plugin import Snowflake


# Databricks runs the file of a job through exec() without `__file__`; the script path is then argv[0].
CONNECTOR = Path(globals().get("__file__", sys.argv[0])).resolve().with_name("connector.json")
QUERY = "SELECT ORDER_ID, AMOUNT FROM SHOP.ORDERS_HIST LIMIT 10"


def read_orders(spark, connector=CONNECTOR):
    """The rows of QUERY, which runs inside Snowflake, as a DataFrame."""
    read = Snowflake().connect(spark, connector)
    return read(QUERY)


if __name__ == "__main__":
    from pyspark.sql import SparkSession  # of the runtime, not a dependency of the reader

    read_orders(SparkSession.builder.getOrCreate()).show()
