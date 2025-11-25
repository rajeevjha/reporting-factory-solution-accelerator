from databricks.feature_engineering import FeatureClient

fc = FeatureClient()

def create_report_features_table(spark, catalog: str, schema: str):
    """Create a reusable feature table for report variables.

    This reads from `rf_features` in the given catalog/schema and writes a
    Feature Store table named `<catalog>.<schema>.report_features`.
    """
    base_df = spark.table(f"{catalog}.{schema}.rf_features")

    fc.create_table(
        name=f"{catalog}.{schema}.report_features",
        primary_keys=["customer_id", "event_date"],
        features_df=base_df,
        description="Reusable metrics/variables used across multiple reports"
    )
