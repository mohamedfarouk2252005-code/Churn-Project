import os
import sys
import pymysql
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
)

sys.path.insert(0, "/opt/spark-apps")
from transformations.derived_features import add_derived_features
from transformations.risk_scoring import add_risk_scoring


try:
    from schemas import CLEAN_SCHEMA
except ImportError:
    from spark.schemas import CLEAN_SCHEMA

TARGET_COLUMNS = [
    "customer_id", "gender", "age", "under_30", "senior_citizen", "married",
    "dependents", "number_of_dependents", "city", "referred_a_friend",
    "number_of_referrals", "tenure_in_months", "offer", "phone_service",
    "avg_monthly_long_distance_charges", "multiple_lines", "internet_service",
    "internet_type", "avg_monthly_gb_download", "premium_tech_support",
    "streaming_tv", "streaming_movies", "streaming_music", "unlimited_data",
    "contract", "paperless_billing", "payment_method", "monthly_charge",
    "total_charges", "total_refunds", "total_extra_data_charges",
    "total_long_distance_charges", "total_revenue", "satisfaction_score",
    "customer_status", "churn_label", "churn_score", "cltv",
    "churn_category", "churn_reason", "customer_service_calls_1m",
    "customer_service_calls_3m", "income", "churn_date", "calls_1m",
    "calls_3m", "sms_1m", "sms_3m", "purchases_1m", "purchases_3m",
    "data_usage_gb_1m", "data_usage_gb_3m", "event_timestamp", "age_group",
    "tenure_group", "calls_trend", "sms_trend", "purchases_trend",
    "data_usage_trend", "cs_calls_trend", "risk_score", "risk_level",
    "risk_reasons",
]


def upsert_micro_batch(batch_df: DataFrame, batch_id: int) -> None:
    if batch_df.rdd.isEmpty():
        return

    win = Window.partitionBy("customer_id").orderBy(F.col("event_timestamp").desc())
    latest_df = (
        batch_df.withColumn("_rn", F.row_number().over(win))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .withColumn(
            "churn_date",
            F.when(F.col("churn_date").isNull() | (F.trim(F.col("churn_date")) == ""), F.lit(None))
            .otherwise(F.to_date(F.col("churn_date"), "yyyy-MM-dd")),
        )
        .select(*TARGET_COLUMNS)
    )

    rows = [r.asDict(recursive=False) for r in latest_df.collect()]
    if not rows:
        return

    db_host = os.environ.get("DB_HOST", "db")
    db_port = int(os.environ.get("DB_PORT", "3306"))
    db_name = os.environ["DB_NAME"]
    db_user = os.environ["DB_USER"]
    db_password = os.environ["DB_PASSWORD"]

    cols_sql = ", ".join(f"`{c}`" for c in TARGET_COLUMNS)
    placeholders_sql = ", ".join(["%s"] * len(TARGET_COLUMNS))
    update_cols = [c for c in TARGET_COLUMNS if c not in ("customer_id", "event_timestamp")]
    guarded_update_clause = ", ".join(
        f"`{c}` = IF(VALUES(`event_timestamp`) > `customers_current_state`.`event_timestamp`, VALUES(`{c}`), `customers_current_state`.`{c}`)"
        for c in update_cols
    )

    sql = f"""
        INSERT INTO `customers_current_state` ({cols_sql})
        VALUES ({placeholders_sql})
        ON DUPLICATE KEY UPDATE
            {guarded_update_clause},
            `event_timestamp` = IF(VALUES(`event_timestamp`) > `customers_current_state`.`event_timestamp`, VALUES(`event_timestamp`), `customers_current_state`.`event_timestamp`)
    """

    values_list = [tuple(row[c] for c in TARGET_COLUMNS) for row in rows]

    conn = pymysql.connect(
        host=db_host,
        port=db_port,
        user=db_user,
        password=db_password,
        database=db_name,
        charset="utf8mb4",
        autocommit=False,
    )
    try:
        with conn.cursor() as cur:
            cur.executemany(sql, values_list)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def main() -> None:
    kafka_bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    kafka_topic = os.environ.get("KAFKA_CLEAN_TOPIC", "churn.clean")
    checkpoint_dir = os.environ.get(
        "SPARK_CHECKPOINT_DIR", "/opt/spark-checkpoints/churn_streaming_v1"
    )

    spark = (
        SparkSession.builder.appName("churn_realtime_analytics")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", kafka_topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed_df = (
        raw_stream.selectExpr("CAST(value AS STRING) AS json_str")
        .where(F.col("json_str").isNotNull())
        .withColumn("data", F.from_json(F.col("json_str"), CLEAN_SCHEMA))
        .where(F.col("data").isNotNull())
        .select("data.*")
        .where(F.col("customer_id").isNotNull() & (F.trim(F.col("customer_id")) != ""))
    )

    enriched_df = add_derived_features(parsed_df)
    scored_df = add_risk_scoring(enriched_df)

    query = (
        scored_df.writeStream.foreachBatch(upsert_micro_batch)
        .option("checkpointLocation", checkpoint_dir)
        .outputMode("update")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()

