"""Load and validate connector settings from config/<env>/connectors/<name>.json, a complete file per environment.

Independent connector kinds, one JSON file each:
  * spark: direct Spark Snowflake connector (account, warehouse and Key Vault secret names)
  * salesforce: UC connection to Salesforce (connection name only)
  * lakebase: UC connection to Lakebase (PostgreSQL, connection name only)
  * sqlserver: UC connection to a SQL Server instance (connection name only)
A plugin with a connector of its own checks it with load_connector.
The SFTP server of a distribution is in config/<env>/distributions/<name>.json (dbx_framework/config/distributions.py).
"""
from dbx_framework.core.settings import read_settings

SPARK_TYPE = "snowflake_spark"
SALESFORCE_TYPE = "salesforce"
LAKEBASE_TYPE = "lakebase"
SQLSERVER_TYPE = "sqlserver"
SALESFORCE_KEYS = ("connection",)
LAKEBASE_KEYS = ("connection",)
SQLSERVER_KEYS = ("connection",)
SPARK_KEYS = ("sf_url", "sf_account", "sf_warehouse", "database", "key_vault")
KEY_VAULT_KEYS = ("user", "private_key", "private_key_password")


def load_connector(path: str, expected_type: str, required: tuple) -> dict:
    config = read_settings(path)
    if config.get("type") != expected_type:
        raise ValueError(f"Connector config {path} has type {config.get('type')!r}, expected {expected_type!r}")
    missing = [k for k in required if k not in config]
    if missing:
        raise ValueError(f"Connector config {path} is missing keys: {missing}")
    return config


def load_spark_connector(path: str) -> dict:
    config = load_connector(path, SPARK_TYPE, SPARK_KEYS)
    missing = [k for k in KEY_VAULT_KEYS if k not in config["key_vault"]]
    if missing:
        raise ValueError(f"Connector config {path} is missing key_vault keys: {missing}")
    if not str(config.get("secret_scope") or "").strip():
        raise ValueError(f"Connector config {path} has no secret_scope: set the name of the secret scope that holds "
                         "the secrets of key_vault")
    return config


def load_salesforce_connector(path: str) -> dict:
    return load_connector(path, SALESFORCE_TYPE, SALESFORCE_KEYS)


def load_lakebase_connector(path: str) -> dict:
    return load_connector(path, LAKEBASE_TYPE, LAKEBASE_KEYS)


def load_sqlserver_connector(path: str) -> dict:
    return load_connector(path, SQLSERVER_TYPE, SQLSERVER_KEYS)
