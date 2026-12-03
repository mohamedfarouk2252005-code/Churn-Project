from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def compute_support_and_usage_interactions(df: DataFrame) -> DataFrame:
    high_support_expr = F.col("customer_service_calls_1m") >= F.lit(2)
    zero_recent_purchases_expr = (F.col("tenure_in_months") >= F.lit(3)) & (F.col("purchases_3m") == F.lit(0))

    return (
        df.withColumn("high_cs_calls_1m", F.when(high_support_expr, F.lit(1)).otherwise(F.lit(0)))
        .withColumn("no_purchases_3m_flag", F.when(zero_recent_purchases_expr, F.lit(1)).otherwise(F.lit(0)))
        .withColumn(
            "support_engagement_tier",
            F.when(F.col("customer_service_calls_1m") >= F.lit(4), F.lit("high_friction"))
            .when(F.col("customer_service_calls_1m") >= F.lit(2), F.lit("elevated_support"))
            .otherwise(F.lit("normal")),
        )
    )


def summarize_interactions(df: DataFrame) -> DataFrame:
    enriched = compute_support_and_usage_interactions(df)
    return (
        enriched.groupBy("support_engagement_tier", "risk_level")
        .agg(
            F.count("*").alias("customer_count"),
            F.avg("customer_service_calls_1m").alias("avg_cs_calls_1m"),
            F.avg("cs_calls_trend").alias("avg_cs_calls_trend"),
            F.sum("no_purchases_3m_flag").alias("zero_purchases_3m_customers"),
        )
        .orderBy("support_engagement_tier", "risk_level")
    )
