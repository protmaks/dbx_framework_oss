"""Build Spark Snowflake connector options from a config/<env>/connectors/snowflake_spark.json entry."""
import re
from types import MappingProxyType
from typing import Mapping, Optional

from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives import serialization


def _dbutils():
    from databricks.sdk.runtime import dbutils

    return dbutils


def _private_key(read_secret, private_key_secret: str, password_secret: str) -> str:
    """Return the PKCS8 key body (no PEM header/footer, no newlines) expected by the connector."""
    key = serialization.load_pem_private_key(
        data=read_secret(private_key_secret).encode(),
        password=read_secret(password_secret).encode(),
        backend=default_backend(),
    )
    pem = key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    ).decode("UTF-8")
    return re.sub("-*(BEGIN|END) PRIVATE KEY-*\n", "", pem).replace("\n", "")


def get_snowflake_connection_options(
    connector: Mapping[str, str], schema: Optional[str] = None
) -> MappingProxyType[str, str]:
    """
    Options for `spark.read.format("snowflake").options(**...)`.

    Expected `connector` keys: sf_url, sf_account, sf_warehouse, database, secret_scope,
    key_vault.private_key, key_vault.private_key_password, key_vault.user.
    `schema` overrides connector["schema"] when given.
    """
    vault = connector["key_vault"]
    dbutils = _dbutils()
    scope = connector["secret_scope"]

    def read_secret(key: str) -> str:
        return dbutils.secrets.get(scope=scope, key=key)

    options = {
        "sfURL": connector["sf_url"],
        "sfAccount": connector["sf_account"],
        "sfUser": read_secret(vault["user"]),
        "sfWarehouse": connector["sf_warehouse"],
        "sfDatabase": connector["database"],
        "pem_private_key": _private_key(read_secret, vault["private_key"], vault["private_key_password"]),
    }
    schema = schema or connector.get("schema")
    if schema:
        options["sfSchema"] = schema
    return MappingProxyType(options)


def read_query(spark, options: Mapping[str, str], query: str):
    """Run `query` inside Snowflake and return the result as a DataFrame."""
    return spark.read.format("snowflake").options(**options).option("query", query).load()
