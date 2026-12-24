# Databricks notebook source
# DBTITLE 1,imports
# Delivers the pending rows of one distribution and stamps their _sent_at: the notebook of every distribution job.
# What is sent, where and how is the config of the distribution; the steps are in dbx_framework/distribution.py.
import json
import os
import sys

sys.path.insert(0, os.path.abspath(".."))

from dbx_framework.distribution import run

# COMMAND ----------

# DBTITLE 1,widgets
dbutils.widgets.text("catalog", "")
dbutils.widgets.text("env", "")
dbutils.widgets.text("config", "")
dbutils.widgets.text("delivery_mode", "volume")
dbutils.widgets.text("volume_folder", "")
dbutils.widgets.text("job_name", "")
dbutils.widgets.text("run_id", "")

catalog = dbutils.widgets.get("catalog")
env = dbutils.widgets.get("env")
config = dbutils.widgets.get("config")
delivery_mode = dbutils.widgets.get("delivery_mode")
volume_folder = dbutils.widgets.get("volume_folder")
job_name = dbutils.widgets.get("job_name")
run_id = dbutils.widgets.get("run_id")

print(f"catalog: {catalog}")
print(f"env: {env}")
print(f"config: {config}")
print(f"delivery_mode: {delivery_mode}")
print(f"volume_folder: {volume_folder}")
print(f"job_name: {job_name}")
print(f"run_id: {run_id}")

# COMMAND ----------

# DBTITLE 1,deliver
result = run(
    spark, catalog, env, config, delivery_mode=delivery_mode, volume_folder=volume_folder, job_name=job_name,
    run_id=run_id, secret=lambda scope, key: dbutils.secrets.get(scope=scope, key=key),
)

# COMMAND ----------

# DBTITLE 1,result
dbutils.notebook.exit(json.dumps(result))
