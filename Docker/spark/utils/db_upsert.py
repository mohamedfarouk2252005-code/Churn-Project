"""MySQL writer used by the Structured Streaming foreachBatch callback."""

from __future__ import annotations

import os
from datetime import date, datetime
from decimal import Decimal
from typing import Any

import pymysql
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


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
    "customer_status", "churn_label", "churn_score", "cltv", "churn_category",
    "churn_reason", "customer_service_calls_1m", "customer_service_calls_3m",
    "income", "churn_date", "calls_1m", "calls_3m", "sms_1m", "sms_3m",
    "purchases_1m", "purchases_3m", "data_usage_gb_1m", "data_usage_gb_3m",
    "event_timestamp", "age_group", "tenure_group", "calls_trend", "sms_trend",
    "purchases_trend", "data_usage_trend", "cs_calls_trend", "risk_score",
    "risk_level", "risk_reasons",
]


def _latest_rows(batch_df: DataFrame) -> list[dict[str, Any]]:
    """Return one newest row per customer from the current micro-batch."""
    window = Window.partitionBy("customer_id").orderBy(
        F.col("event_timestamp").desc()
    )

    latest_df = (
        batch_df.withColumn("_rn", F.row_number().over(window))
        .where(F.col("_rn") == 1)
        .drop("_rn")
        .withColumn(
            "churn_date",
            F.when(
                F.col("churn_date").isNull()
                | (F.trim(F.col("churn_date")) == ""),
                F.lit(None),
            ).otherwise(F.to_date(F.col("churn_date"), "yyyy-MM-dd")),
        )
        .select(*TARGET_COLUMNS)
    )

    return [row.asDict(recursive=False) for row in latest_df.collect()]


def upsert_micro_batch(batch_df: DataFrame, batch_id: int) -> None:
    """Dedupe and upsert one Spark micro-batch into MySQL.

    ``batch_id`` is part of the required foreachBatch signature. The current
    state table is protected by the event-timestamp guard, so a replayed or
    out-of-order record cannot overwrite a newer customer state.
    """
    del batch_id

    if batch_df.rdd.isEmpty():
        return

    rows = _latest_rows(batch_df)
    if not rows:
        return

    db_host = os.environ.get("DB_HOST", "db")
    db_port = int(os.environ.get("DB_PORT", "3306"))
    db_name = os.environ["DB_NAME"]
    db_user = os.environ["DB_USER"]
    db_password = os.environ["DB_PASSWORD"]

    columns_sql = ", ".join(f"`{column}`" for column in TARGET_COLUMNS)
    placeholders_sql = ", ".join(["%s"] * len(TARGET_COLUMNS))
    values = [
        tuple(_mysql_value(column, row[column]) for column in TARGET_COLUMNS)
        for row in rows
    ]

    state_updates = ", ".join(
        f"`{column}` = IF(s.`event_timestamp` > "
        f"`customers_current_state`.`event_timestamp`, s.`{column}`, "
        f"`customers_current_state`.`{column}`)"
        for column in TARGET_COLUMNS
        if column not in {"customer_id", "event_timestamp"}
    )
    state_sql = f"""
        INSERT INTO `customers_current_state` ({columns_sql})
        SELECT {columns_sql} FROM `stg_customers` AS s
        ON DUPLICATE KEY UPDATE
            {state_updates},
            `event_timestamp` = IF(
                s.`event_timestamp` > `customers_current_state`.`event_timestamp`,
                s.`event_timestamp`, `customers_current_state`.`event_timestamp`
            )
    """
    stage_sql = f"INSERT INTO `stg_customers` ({columns_sql}) VALUES ({placeholders_sql})"

    connection = pymysql.connect(
        host=db_host,
        port=db_port,
        user=db_user,
        password=db_password,
        database=db_name,
        charset="utf8mb4",
        autocommit=False,
    )
    try:
        with connection.cursor() as cursor:
            cursor.execute("DELETE FROM `stg_customers`")
            cursor.executemany(stage_sql, values)
            cursor.execute(state_sql)
            _refresh_summary_tables(cursor)
            cursor.execute("DELETE FROM `stg_customers`")
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


def _mysql_value(column: str, value: Any) -> Any:
    """Convert Spark/Python values to MySQL-safe values."""
    if value is None:
        return None
    if column == "event_timestamp" and isinstance(value, str):
        return datetime.fromisoformat(value.replace("Z", "+00:00")).replace(tzinfo=None)
    if isinstance(value, (datetime, date, Decimal, int, float, str, bool)):
        return value
    return value.item() if hasattr(value, "item") else value


def _refresh_summary_tables(cursor: Any) -> None:
    """Rebuild summaries from current state, never from raw stream rows."""
    generated = "UTC_TIMESTAMP(3)"
    cursor.execute("DELETE FROM churn_by_plan")
    cursor.execute(f"""
        INSERT INTO churn_by_plan
            (contract, customer_status, risk_level, customer_count, churned_count,
             avg_monthly_charge, avg_risk_score, generated_at)
        SELECT contract, customer_status, risk_level, COUNT(*),
               SUM(churn_label = 'Yes'), AVG(monthly_charge), AVG(risk_score), {generated}
        FROM customers_current_state
        GROUP BY contract, customer_status, risk_level
    """)

    cursor.execute("DELETE FROM churn_by_age_group")
    cursor.execute(f"""
        INSERT INTO churn_by_age_group
            (age_group, risk_level, customer_count, churned_count, avg_risk_score, generated_at)
        SELECT age_group, risk_level, COUNT(*), SUM(churn_label = 'Yes'),
               AVG(risk_score), {generated}
        FROM customers_current_state
        GROUP BY age_group, risk_level
    """)

    cursor.execute("DELETE FROM churn_by_complaint")
    cursor.execute(f"""
        INSERT INTO churn_by_complaint
            (support_engagement_tier, risk_level, customer_count, avg_cs_calls_1m,
             avg_cs_calls_trend, zero_purchases_3m_customers, generated_at)
        SELECT CASE WHEN customer_service_calls_1m >= 4 THEN 'high_friction'
                    WHEN customer_service_calls_1m >= 2 THEN 'elevated_support'
                    ELSE 'normal' END,
               risk_level, COUNT(*), AVG(customer_service_calls_1m), AVG(cs_calls_trend),
               SUM(tenure_in_months >= 3 AND purchases_3m = 0), {generated}
        FROM customers_current_state
        GROUP BY 1, risk_level
    """)

    cursor.execute("DELETE FROM churn_by_plan_change")
    cursor.execute(f"""
        INSERT INTO churn_by_plan_change
            (contract, offer, risk_level, customer_count, churned_count,
             avg_risk_score, generated_at)
        SELECT contract, COALESCE(offer, 'No Offer'), risk_level, COUNT(*),
               SUM(churn_label = 'Yes'), AVG(risk_score), {generated}
        FROM customers_current_state
        GROUP BY contract, COALESCE(offer, 'No Offer'), risk_level
    """)

    cursor.execute("DELETE FROM cs_calls_windowed")
    cursor.execute(f"""
        INSERT INTO cs_calls_windowed
            (support_engagement_tier, risk_level, customer_count, avg_cs_calls_1m,
             avg_cs_calls_3m, avg_cs_calls_trend, generated_at)
        SELECT CASE WHEN customer_service_calls_1m >= 4 THEN 'high_friction'
                    WHEN customer_service_calls_1m >= 2 THEN 'elevated_support'
                    ELSE 'normal' END,
               risk_level, COUNT(*), AVG(customer_service_calls_1m),
               AVG(customer_service_calls_3m), AVG(cs_calls_trend), {generated}
        FROM customers_current_state
        GROUP BY 1, risk_level
    """)
