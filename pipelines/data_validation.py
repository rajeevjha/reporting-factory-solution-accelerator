# Databricks notebook source
# COMMAND ----------
# MAGIC %md
# MAGIC # Data Validation Layer (Generic)
# MAGIC
# MAGIC This notebook defines data quality expectations on the
# MAGIC enriched data using DLT expectations.
# MAGIC
# MAGIC Adapt rules to your business requirements and data model.

# COMMAND ----------
import dlt
from pyspark.sql.functions import col

# COMMAND ----------
@dlt.view
def rf_validated_view():
    df = dlt.read_stream("rf_clean_silver")

    # Examples — adjust or extend:
    dlt.expect_or_drop("valid_amount", "amount IS NULL OR amount >= 0")
    dlt.expect("non_null_record", "record_id IS NOT NULL")

    return df

# COMMAND ----------
@dlt.table(
    name="rf_validated_qc",
    comment="Validated records that pass basic QC expectations."
)
def rf_validated_qc():
    return dlt.read_stream("rf_validated_view")
