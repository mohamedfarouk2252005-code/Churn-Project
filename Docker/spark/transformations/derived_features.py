from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def _safe_trend(col_1m: str, col_3m: str):
    prior_avg = (F.col(col_3m).cast("double") - F.col(col_1m).cast("double")) / F.lit(2.0)
    return F.when(prior_avg == 0.0, F.lit(None).cast("double")).otherwise(
        F.col(col_1m).cast("double") / prior_avg
    )


def add_derived_features(df: DataFrame) -> DataFrame:
    age_group_expr = (
        F.when(F.col("age").isNull(), F.lit("unknown"))
        .when(F.col("age") < 25, F.lit("under_25"))
        .when((F.col("age") >= 25) & (F.col("age") <= 40), F.lit("25_40"))
        .when((F.col("age") >= 41) & (F.col("age") <= 60), F.lit("41_60"))
        .otherwise(F.lit("over_60"))
    )

    tenure_group_expr = (
        F.when(F.col("tenure_in_months") <= 6, F.lit("new"))
        .when((F.col("tenure_in_months") >= 7) & (F.col("tenure_in_months") <= 24), F.lit("regular"))
        .otherwise(F.lit("loyal"))
    )

    return (
        df.withColumn("age_group", age_group_expr)
        .withColumn("tenure_group", tenure_group_expr)
        .withColumn("calls_trend", _safe_trend("calls_1m", "calls_3m"))
        .withColumn("sms_trend", _safe_trend("sms_1m", "sms_3m"))
        .withColumn("purchases_trend", _safe_trend("purchases_1m", "purchases_3m"))
        .withColumn("data_usage_trend", _safe_trend("data_usage_gb_1m", "data_usage_gb_3m"))
        .withColumn("cs_calls_trend", _safe_trend("customer_service_calls_1m", "customer_service_calls_3m"))
    )
