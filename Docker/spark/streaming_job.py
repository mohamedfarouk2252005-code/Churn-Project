import os
import sys
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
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

from utils.db_upsert import upsert_micro_batch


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

