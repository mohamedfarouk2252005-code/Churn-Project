from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def summarize_by_age_and_risk(df: DataFrame) -> DataFrame:
    return (
        df.groupBy("age_group", "risk_level")
        .agg(
            F.count("*").alias("customer_count"),
            F.avg("risk_score").alias("avg_risk_score"),
            F.sum(F.when(F.col("churn_label") == "Yes", 1).otherwise(0)).alias("churned_count"),
        )
        .orderBy("age_group", "risk_level")
    )


def summarize_by_contract_and_status(df: DataFrame) -> DataFrame:
    return (
        df.groupBy("contract", "customer_status", "risk_level")
        .agg(
            F.count("*").alias("customer_count"),
            F.avg("monthly_charge").alias("avg_monthly_charge"),
            F.avg("risk_score").alias("avg_risk_score"),
        )
        .orderBy("contract", "risk_level")
    )
