from pyspark.sql import SparkSession
from pyspark.sql.functions import sha2, concat_ws, col

def compute_run_hash(df):
    """Compute a simple hash over all columns to fingerprint a report run."""
    cols = df.columns
    return df.withColumn(
        "_run_hash",
        sha2(concat_ws("||", *[col(c).cast("string") for c in cols]), 256)
    )

def insert_pending_certification(
    spark: SparkSession,
    catalog: str,
    control_schema: str,
    report_id: str,
    output_table: str,
):
    """Insert a PENDING certification record for a newly generated report."""
    df = spark.table(output_table)
    hashed = compute_run_hash(df)

    run_hash = hashed.select("_run_hash").distinct().collect()[0]["_run_hash"]

    spark.sql(f"""
        INSERT INTO {catalog}.{control_schema}.report_certification_log
        (report_id, report_run_ts, run_hash, status)
        VALUES ('{report_id}', current_timestamp(), '{run_hash}', 'PENDING')
    """)

def update_certification_status(
    spark: SparkSession,
    catalog: str,
    control_schema: str,
    report_id: str,
    run_hash: str,
    status: str,
    certified_by: str,
    comments: str = None,
):
    """Mark a report run as CERTIFIED or REJECTED."""
    spark.sql(f"""
        UPDATE {catalog}.{control_schema}.report_certification_log
        SET status = '{status}',
            certified_by = '{certified_by}',
            certified_ts = current_timestamp(),
            comments = '{comments or ""}'
        WHERE report_id = '{report_id}'
          AND run_hash = '{run_hash}'
    """)
