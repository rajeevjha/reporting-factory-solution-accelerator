# Databricks notebook source
# COMMAND ----------
# MAGIC %md
# MAGIC # Report Notification & Distribution
# MAGIC
# MAGIC Part of the **Reporting Factory Solution Accelerator**.
# MAGIC
# MAGIC This notebook:
# MAGIC - Reads certified reports and subscription metadata
# MAGIC - Invokes a stubbed notification function (to be replaced with email/Slack/API)
# MAGIC
# MAGIC Extend `src/reporting/notifications.py` with your real integrations.

# COMMAND ----------
from pyspark.sql import SparkSession
from src.reporting.notifications import notify_and_distribute
from src.common.config import get_uc_catalog

spark = SparkSession.getActiveSession()

try:
    import dbutils  # type: ignore
except ImportError:
    from pyspark.dbutils import DBUtils  # noqa
    dbutils = DBUtils(spark)

dbutils.widgets.text("uc_catalog", get_uc_catalog(), "Unity Catalog Catalog")
dbutils.widgets.text("control_schema", "control", "Control schema")

catalog = dbutils.widgets.get("uc_catalog") or get_uc_catalog()
control_schema = dbutils.widgets.get("control_schema") or "control"

spark.sql(f"USE CATALOG {catalog}")

notify_and_distribute(spark, catalog=catalog, control_schema=control_schema)
