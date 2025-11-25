# Databricks notebook source
# COMMAND ----------
# MAGIC %md
# MAGIC # Report Generation Layer (Semantic Data Marts)
# MAGIC
# MAGIC This notebook builds curated, report-ready tables from
# MAGIC enriched and validated data.
# MAGIC
# MAGIC These tables are the main interface for BI tools and the
# MAGIC metadata-driven reporting engine.

# COMMAND ----------
import dlt
from pyspark.sql.functions import col, date_trunc

# COMMAND ----------
@dlt.table(
    name="rf_daily_metrics",
    comment="Example daily metrics at customer level. Adapt to your semantics."
)
def rf_daily_metrics():
    scored = dlt.read("rf_scored_gold")
    features = dlt.read("rf_features")

    joined = (
        scored.join(features, ["customer_id"], "left")
              .withColumn("event_date", date_trunc("day", col("event_ts")))
    )

    agg = (
        joined.groupBy("customer_id", "event_date")
              .agg(
                  {"amount": "sum", "fraud_score": "avg"}
              )
              .withColumnRenamed("sum(amount)", "total_amount")
              .withColumnRenamed("avg(fraud_score)", "avg_fraud_score")
    )

    return agg
