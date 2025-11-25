# Databricks notebook source
# COMMAND ----------
# MAGIC %md
# MAGIC # Report Certification
# MAGIC
# MAGIC Part of the **Reporting Factory Solution Accelerator**.
# MAGIC
# MAGIC This notebook marks report runs as CERTIFIED or REJECTED based on
# MAGIC `report_id` and `run_hash`. It updates `<catalog>.control.report_certification_log`.

# COMMAND ----------
from pyspark.sql import SparkSession
from src.reporting import certification
from src.common.config import get_uc_catalog

spark = SparkSession.getActiveSession()

try:
    import dbutils  # type: ignore
except ImportError:
    from pyspark.dbutils import DBUtils  # noqa
    dbutils = DBUtils(spark)

dbutils.widgets.text("uc_catalog", get_uc_catalog(), "Unity Catalog Catalog")
dbutils.widgets.text("control_schema", "control", "Control schema")
dbutils.widgets.text("report_id", "", "Report ID")
dbutils.widgets.text("run_hash", "", "Run hash")
dbutils.widgets.dropdown("status", "CERTIFIED", ["CERTIFIED", "REJECTED"], "Status")
dbutils.widgets.text("certified_by", "", "Certified by")
dbutils.widgets.text("comments", "", "Comments")

catalog = dbutils.widgets.get("uc_catalog") or get_uc_catalog()
control_schema = dbutils.widgets.get("control_schema") or "control"
report_id = dbutils.widgets.get("report_id")
run_hash = dbutils.widgets.get("run_hash")
status = dbutils.widgets.get("status")
certified_by = dbutils.widgets.get("certified_by") or "unknown"
comments = dbutils.widgets.get("comments")

spark.sql(f"USE CATALOG {catalog}")

if report_id and run_hash:
    certification.update_certification_status(
        spark,
        catalog=catalog,
        control_schema=control_schema,
        report_id=report_id,
        run_hash=run_hash,
        status=status,
        certified_by=certified_by,
        comments=comments,
    )
    print(f"Updated certification for report_id={report_id}, run_hash={run_hash} to {status}.")
else:
    print("Please provide both report_id and run_hash.")
