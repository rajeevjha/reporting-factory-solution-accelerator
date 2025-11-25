from pyspark.sql import SparkSession

def get_ready_reports(spark: SparkSession, catalog: str, control_schema: str):
    """Return certified report runs joined with subscription info."""
    return spark.sql(f"""
        SELECT rc.report_id,
               rc.output_object,
               s.recipient,
               s.channel,
               s.frequency
        FROM {catalog}.{control_schema}.report_catalog rc
        JOIN {catalog}.{control_schema}.report_subscriptions s
          ON rc.report_id = s.report_id
        JOIN {catalog}.{control_schema}.report_certification_log l
          ON rc.report_id = l.report_id
        WHERE l.status = 'CERTIFIED'
          AND l.report_run_ts >= current_date() - INTERVAL 1 day
    """)

def send_notification_stub(row):
    """Placeholder to integrate with email / Slack / API.

    Replace this with your actual integration (e.g. REST call, internal tool).
    """
    print(f"[NOTIFY] Report {row.report_id} ({row.output_object}) "
          f"to {row.recipient} via {row.channel} ({row.frequency})")

def notify_and_distribute(spark: SparkSession, catalog: str, control_schema: str):
    """Entry point for notification job."""
    df = get_ready_reports(spark, catalog, control_schema)

    for row in df.collect():
        send_notification_stub(row)
