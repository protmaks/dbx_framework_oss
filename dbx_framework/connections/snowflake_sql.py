"""Snowflake SQL text shared by the loader and the DQ queries: literals and column references. No connection, no Spark."""
import re


TS_FORMAT = "YYYY-MM-DD HH24:MI:SS.FF3"
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*(\.[A-Za-z_][A-Za-z0-9_$]*)*$")


def sql_string(value):
    return "'" + value.replace("'", "''") + "'"


def ts_literal(ts):
    return f"TO_TIMESTAMP_NTZ({sql_string(ts)}, '{TS_FORMAT}')"


def check_identifier(value):
    if not _IDENTIFIER.match(value):
        raise ValueError(f"Unsafe identifier: {value!r}")
    return value


def column_ref(column, alias=""):
    """Snowflake column reference; config column names are lower case, Snowflake ones upper case."""
    prefix = f"{alias}." if alias else ""
    return prefix + check_identifier(column).upper()
