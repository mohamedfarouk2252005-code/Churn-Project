from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def parse_dlq_stream(dlq_raw_stream: DataFrame, dlq_schema) -> DataFrame:
    return (
        dlq_raw_stream.selectExpr("CAST(value AS STRING) AS json_str")
        .where(F.col("json_str").isNotNull())
        .withColumn("dlq_data", F.from_json(F.col("json_str"), dlq_schema))
        .select(
            F.coalesce(F.col("dlq_data.customer_id"), F.lit("unknown")).alias("customer_id"),
            F.coalesce(F.col("dlq_data.error_code"), F.lit("UNSPECIFIED_ERROR")).alias("error_code"),
            F.coalesce(F.col("dlq_data.error_reason"), F.col("json_str")).alias("error_reason"),
            F.coalesce(F.col("dlq_data.source_topic"), F.lit("churn.raw")).alias("source_topic"),
            F.col("dlq_data.event_timestamp").alias("event_timestamp"),
        )
    )


def summarize_dlq_errors(parsed_dlq_df: DataFrame) -> DataFrame:
    return (
        parsed_dlq_df.groupBy("error_code")
        .agg(F.count("*").alias("rejected_count"))
        .orderBy(F.desc("rejected_count"))
    )
