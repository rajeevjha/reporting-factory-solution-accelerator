# Databricks notebook source
# COMMAND ----------
# MAGIC %md
# MAGIC # Ingestion Layer (Generic)
# MAGIC
# MAGIC This notebook is part of the **Reporting Factory Solution Accelerator**.
# MAGIC Configure it per use case to ingest data from your chosen source systems
# MAGIC (e.g. PassIM payloads, KYC events, core banking data, etc.).
# MAGIC
# MAGIC It uses Delta Live Tables (DLT) and Auto Loader as the
# MAGIC recommended pattern for incremental ingestion on Databricks.

# COMMAND ----------
import dlt
from pyspark.sql.functions import input_file_name

# TODO: configure these to your real S3 bucket/path and format
SOURCE_PATH = "s3://your-bucket/source-system/raw/"
SOURCE_FORMAT = "json"  # e.g. json, csv, parquet

@dlt.table(
    name="rf_raw_bronze",
    comment="Raw ingested records (bronze) from generic source system."
)
def rf_raw_bronze():
    return (
        spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", SOURCE_FORMAT)
            .load(SOURCE_PATH)
            .withColumn("ingestion_file", input_file_name())
    )
