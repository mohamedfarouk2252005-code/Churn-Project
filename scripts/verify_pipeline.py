"""Verify the MySQL invariants (and optional Kafka DLQ count) after a replay.

The script checks database invariants rather than hard-coding dataset counts.
Dataset-specific expected counts can be supplied explicitly via CLI flags.
"""

from __future__ import annotations

import argparse
import os
import sys

import pymysql

SUMMARY_TABLES = (
    "churn_by_plan",
    "churn_by_age_group",
    "churn_by_complaint",
    "churn_by_plan_change",
    "cs_calls_windowed",
)

ALLOWED_AGE_GROUPS = ("unknown", "under_25", "25_40", "41_60", "over_60")
ALLOWED_TENURE_GROUPS = ("new", "regular", "loyal")


def _connection():
    return pymysql.connect(
        host=os.getenv("VERIFY_DB_HOST", os.getenv("DB_HOST", "127.0.0.1")),
        port=int(os.getenv("VERIFY_DB_PORT", os.getenv("DB_HOST_PORT", "3306"))),
        user=os.environ.get("DB_USER", "churn_user"),
        password=os.environ.get("DB_PASSWORD", "churn_password"),
        database=os.environ.get("DB_NAME", "churn_db"),
        cursorclass=pymysql.cursors.DictCursor,
    )


def _check(name: str, actual, expected, failures: list[str]) -> None:
    if actual == expected:
        print(f"PASS {name}: {actual}")
    else:
        print(f"FAIL {name}: expected {expected}, got {actual}")
        failures.append(name)


def _count_kafka_topic_messages(bootstrap_servers: str, topic: str) -> int | None:
    """Return total message count across all partitions of a Kafka topic."""
    try:
        from kafka import KafkaConsumer, TopicPartition
    except ImportError:
        return None

    consumer = KafkaConsumer(
        bootstrap_servers=bootstrap_servers.split(","),
        request_timeout_ms=5000,
    )
    try:
        partitions = consumer.partitions_for_topic(topic)
        if not partitions:
            return 0
        tps = [TopicPartition(topic, p) for p in sorted(partitions)]
        beginning = consumer.beginning_offsets(tps)
        end = consumer.end_offsets(tps)
        return sum(max(0, end[tp] - beginning[tp]) for tp in tps)
    finally:
        consumer.close()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--expected-state-rows", type=int)
    parser.add_argument("--expected-dlq-rows", type=int)
    parser.add_argument("--expected-stayed", type=int)
    parser.add_argument("--expected-churned", type=int)
    parser.add_argument("--expected-joined", type=int)
    parser.add_argument(
        "--dlq-source",
        choices=("auto", "kafka", "db"),
        default="auto",
        help="Where to count DLQ rows: Kafka churn.dlq topic, MySQL dlq_errors, or auto.",
    )
    parser.add_argument(
        "--kafka-bootstrap",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"),
    )
    parser.add_argument(
        "--dlq-topic",
        default=os.getenv("KAFKA_DLQ_TOPIC", "churn.dlq"),
    )
    args = parser.parse_args()

    failures: list[str] = []
    try:
        connection = _connection()
    except Exception as exc:
        print(f"FAIL database connection: {exc}")
        return 2

    with connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT COUNT(*) AS n FROM customers_current_state")
            state_rows = cursor.fetchone()["n"]
            if state_rows > 0:
                print(f"PASS state table is non-empty: {state_rows}")
            else:
                print("FAIL state table is non-empty: expected > 0, got 0")
                failures.append("state table is non-empty")

            cursor.execute("SELECT COUNT(DISTINCT customer_id) AS n FROM customers_current_state")
            distinct_ids = cursor.fetchone()["n"]
            _check("state rows equal distinct IDs", state_rows, distinct_ids, failures)

            cursor.execute(
                "SELECT COUNT(*) AS n FROM customers_current_state "
                "WHERE customer_id = '' OR customer_id IS NULL"
            )
            _check("no empty customer IDs", cursor.fetchone()["n"], 0, failures)

            cursor.execute("SELECT COUNT(*) AS n FROM customers_current_state WHERE risk_score < 0")
            _check("risk score is non-negative", cursor.fetchone()["n"], 0, failures)

            cursor.execute("""
                SELECT COUNT(*) AS n FROM customers_current_state
                WHERE (risk_score >= 80 AND risk_level <> 'critical')
                   OR (risk_score BETWEEN 60 AND 79 AND risk_level <> 'high')
                   OR (risk_score BETWEEN 30 AND 59 AND risk_level <> 'medium')
                   OR (risk_score < 30 AND risk_level <> 'low')
            """)
            _check("risk levels match thresholds", cursor.fetchone()["n"], 0, failures)

            cursor.execute("SELECT COUNT(*) AS n FROM customers_current_state WHERE event_timestamp IS NULL")
            _check("state timestamps are present", cursor.fetchone()["n"], 0, failures)

            cursor.execute("SELECT COUNT(*) AS n FROM stg_customers")
            _check("staging table is empty after batch", cursor.fetchone()["n"], 0, failures)

            # Derived fields validation (data_contract.md Section 7)
            age_placeholders = ", ".join(["%s"] * len(ALLOWED_AGE_GROUPS))
            cursor.execute(
                f"""
                SELECT COUNT(*) AS n FROM customers_current_state
                WHERE age_group NOT IN ({age_placeholders})
                   OR age_group IS NULL
                   OR (age IS NULL AND age_group <> 'unknown')
                   OR (age < 25 AND age_group <> 'under_25')
                   OR (age BETWEEN 25 AND 40 AND age_group <> '25_40')
                   OR (age BETWEEN 41 AND 60 AND age_group <> '41_60')
                   OR (age > 60 AND age_group <> 'over_60')
                """,
                ALLOWED_AGE_GROUPS,
            )
            _check("age_group matches contract rules", cursor.fetchone()["n"], 0, failures)

            tenure_placeholders = ", ".join(["%s"] * len(ALLOWED_TENURE_GROUPS))
            cursor.execute(
                f"""
                SELECT COUNT(*) AS n FROM customers_current_state
                WHERE tenure_group NOT IN ({tenure_placeholders})
                   OR tenure_group IS NULL
                   OR (tenure_in_months <= 6 AND tenure_group <> 'new')
                   OR (tenure_in_months BETWEEN 7 AND 24 AND tenure_group <> 'regular')
                   OR (tenure_in_months > 24 AND tenure_group <> 'loyal')
                """,
                ALLOWED_TENURE_GROUPS,
            )
            _check("tenure_group matches contract rules", cursor.fetchone()["n"], 0, failures)

            # Summary tables must match customers_current_state total
            for table in SUMMARY_TABLES:
                cursor.execute(f"SELECT COALESCE(SUM(customer_count), 0) AS n FROM `{table}`")
                _check(f"summary {table} matches state rows", cursor.fetchone()["n"], state_rows, failures)

            # Customer status breakdown
            cursor.execute(
                "SELECT customer_status, COUNT(*) AS n "
                "FROM customers_current_state GROUP BY customer_status"
            )
            status_counts = {row["customer_status"]: row["n"] for row in cursor.fetchall()}
            print(
                "INFO status breakdown: "
                f"Stayed={status_counts.get('Stayed', 0)}, "
                f"Churned={status_counts.get('Churned', 0)}, "
                f"Joined={status_counts.get('Joined', 0)}"
            )

            if args.expected_state_rows is not None:
                _check("expected state rows", state_rows, args.expected_state_rows, failures)
            if args.expected_stayed is not None:
                _check("expected Stayed rows", status_counts.get("Stayed", 0), args.expected_stayed, failures)
            if args.expected_churned is not None:
                _check("expected Churned rows", status_counts.get("Churned", 0), args.expected_churned, failures)
            if args.expected_joined is not None:
                _check("expected Joined rows", status_counts.get("Joined", 0), args.expected_joined, failures)

            if args.expected_dlq_rows is not None:
                dlq_count = None
                dlq_label = "expected DLQ rows"
                if args.dlq_source in ("auto", "kafka"):
                    try:
                        dlq_count = _count_kafka_topic_messages(args.kafka_bootstrap, args.dlq_topic)
                        if dlq_count is not None:
                            dlq_label = f"expected DLQ rows (kafka:{args.dlq_topic})"
                        elif args.dlq_source == "kafka":
                            print("FAIL kafka DLQ check: kafka-python is not installed")
                            failures.append("expected DLQ rows")
                            dlq_count = -1
                    except Exception as exc:
                        if args.dlq_source == "kafka":
                            print(f"FAIL kafka DLQ check ({args.dlq_topic}): {exc}")
                            failures.append("expected DLQ rows")
                            dlq_count = -1

                if dlq_count is None and args.dlq_source in ("auto", "db"):
                    cursor.execute("SELECT COUNT(*) AS n FROM dlq_errors")
                    dlq_count = cursor.fetchone()["n"]
                    dlq_label = "expected DLQ rows (db:dlq_errors)"

                if dlq_count is not None and dlq_count >= 0:
                    _check(dlq_label, dlq_count, args.expected_dlq_rows, failures)

    print("RESULT: FAIL" if failures else "RESULT: PASS")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
