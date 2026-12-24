# Databricks notebook source
# MAGIC %md
# MAGIC ## Try one SQL check
# MAGIC Runs one check file `dq/<schema>/<object>/<check>.sql` and shows what it checks, what it expects,
# MAGIC what the query returned and the result (PASS / WARN / FAIL / ERROR). Writes nothing: the results tables are
# MAGIC filled only by the DQ job of the table, `<domain>__<object> - [dq_silver]` / `[dq_gold]`.

# COMMAND ----------

# DBTITLE 1,imports
import os
import sys

sys.path.insert(0, os.path.abspath("../../.."))

from dbx_framework.dq.sql.run_dq import parse_check, run_check  # noqa: E402

# COMMAND ----------

# DBTITLE 1,widgets
dbutils.widgets.text("catalog", "")
dbutils.widgets.text("check", "")

catalog = dbutils.widgets.get("catalog").strip()
check = dbutils.widgets.get("check").strip()
if not catalog or not check:
    raise ValueError("Set both parameters: catalog, and check, e.g. dq/silver_sales/sales_order/unique_order_id.sql")

# COMMAND ----------

# DBTITLE 1,the check
rule = parse_check(os.path.abspath(os.path.join("../../..", check)), catalog)
print(f"table:       {catalog}.{rule['target_table']}")
print(f"check:       {rule['description']}")
print(f"expect:      {rule['expect']}")
print(f"criticality: {rule['criticality']}")
print(f"query:\n{rule['query']}")

# COMMAND ----------

# DBTITLE 1,result
found, failed_rows = run_check(spark, rule)
print(f"status:      {found['status']}")
print(f"failed rows: {found['failed_rows']}")
print(f"details:     {found['details']}")
print(f"returned:    {found['metrics']}")

# COMMAND ----------

# DBTITLE 1,what the query returned
display(spark.sql(rule["query"]).limit(100))
