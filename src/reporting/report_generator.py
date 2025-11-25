from pyspark.sql import SparkSession

def build_report_df(spark, row):
    """Builds a report DataFrame based on a row in <catalog>.control.report_catalog.

    Expected columns on `row`:
    - base_object (fully qualified table, e.g. rf_dev.usage_reporting.rf_daily_metrics)
    - filter_clause (optional)
    - metrics_sql (optional SQL that uses 'base_view' as source)
    """
    base_df = spark.table(row.base_object)

    if row.filter_clause:
        base_df = base_df.where(row.filter_clause)

    if row.metrics_sql:
        # Use metrics_sql as an aggregation over a temp view
        base_df.createOrReplaceTempView("base_view")
        return spark.sql(row.metrics_sql)

    # Fallback: just return the filtered base_df
    return base_df


def write_report(df, row):
    """Writes report output according to metadata.

    Expected metadata columns:
    - output_format: DELTA | CSV_S3 | VIEW
    - output_object: table name or path
    """
    fmt = row.output_format.upper()

    if fmt == "DELTA":
        df.write.mode("overwrite").format("delta").saveAsTable(row.output_object)

    elif fmt == "CSV_S3":
        df.write.mode("overwrite").option("header", "true").csv(row.output_object)

    elif fmt == "VIEW":
        df.createOrReplaceTempView(row.output_object.split(".")[-1])

    else:
        raise ValueError(f"Unsupported output_format: {fmt}")


def generate_enabled_reports(spark: SparkSession, catalog: str, control_schema: str):
    """Main entry point: generate all enabled reports based on metadata."""
    report_catalog = spark.table(f"{catalog}.{control_schema}.report_catalog")                             .where("enabled = true")

    for row in report_catalog.collect():
        df = build_report_df(spark, row)
        write_report(df, row)
