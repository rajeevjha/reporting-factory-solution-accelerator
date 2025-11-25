# Databricks notebook source
# COMMAND ----------
# MAGIC %md
# MAGIC # Enrichment Layer (Generic)
# MAGIC
# MAGIC This notebook performs:
# MAGIC - Basic cleaning / typing
# MAGIC - Business enrichment and joins
# MAGIC - (Optional) feature engineering
# MAGIC - (Optional) ML model scoring (e.g. KYC fraud detection)
# MAGIC
# MAGIC Adapt the transformations to your specific use case.

# COMMAND ----------
import dlt
from pyspark.sql.functions import col, date_trunc
from databricks.feature_engineering import FeatureClient

from src.ml.kyc_fraud_scoring import score_transactions_stub

fc = FeatureClient()

# Optional: name of your UC-registered model (for real scoring)
# Example: 'rf_dev.ml_kyc_fraud_detection'
KYC_MODEL_NAME = "rf_dev.ml_kyc_fraud_detection"

# COMMAND ----------
@dlt.table(
    name="rf_clean_silver",
    comment="Cleaned, typed records (silver). Adapt schema to your use case."
)
def rf_clean_silver():
    raw = dlt.read_stream("rf_raw_bronze")

    # Example generic mapping; replace with your own schema logic
    df = (
        raw
          .withColumnRenamed("id", "record_id")
          .withColumnRenamed("customerId", "customer_id")
          .withColumnRenamed("amount", "amount")
          .withColumnRenamed("timestamp", "event_ts")
    )

    return df

# COMMAND ----------
@dlt.table(
    name="rf_features",
    comment="Generic features used both for ML and reporting."
)
def rf_features():
    df = dlt.read_stream("rf_clean_silver")

    # Example placeholder feature engineering: daily aggregates per customer
    daily = (
        df
          .withColumn("event_date", date_trunc("day", col("event_ts")))
          .groupBy("customer_id", "event_date")
          .agg({"amount": "sum"})
          .withColumnRenamed("sum(amount)", "total_amount_per_day")
    )

    return daily

# COMMAND ----------
@dlt.table(
    name="rf_scored_gold",
    comment="Records with an example fraud_score (gold). Replace stub with real model."
)
def rf_scored_gold():
    df = dlt.read_stream("rf_clean_silver")

    # For the accelerator, we call a stub scoring function.
    # In your implementation, replace with real model inference.
    scored = score_transactions_stub(df)

    return scored
