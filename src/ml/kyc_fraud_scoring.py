"""Placeholder utilities for ML scoring (e.g. KYC fraud detection).

In a real implementation, you would:
- Load a UC-registered ML model
- Apply it to incoming records
- Log predictions and feature lineage
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import lit

def score_transactions_stub(df: DataFrame) -> DataFrame:
    """Add a stub fraud_score column.

    Replace this with real model inference logic.
    """
    return df.withColumn("fraud_score", lit(0.5))
