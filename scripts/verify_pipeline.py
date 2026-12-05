"""Verify the MySQL invariants produced by a full replay.

The script intentionally checks database invariants rather than hard-coding
dataset counts. Dataset-specific expected counts can be supplied explicitly.
"""

from __future__ import annotations

import argparse
import os
import sys

import pymysql


def _connection():
    return pymysql.connect(
        host=os.getenv("VERIFY_DB_HOST", os.getenv("DB_HOST", "127.0.0.1")),
        port=int(os.getenv("VERIFY_DB_PORT", os.getenv("DB_HOST_PORT", "3306"))),
        user=os.environ.get("DB_USER", "churn_user"),
        password=os.environ.get("DB_PASSWORD", "churn_password"),
        database=os.environ.get("DB_NAME", "churn_db"),
        cursorclass=pymysql.cursors.DictCursor,
    )


def _check(cursor, name, actual, expected, failures):
    if actual == expected:
        print(f"PASS {name}: {actual}")
    else:
        print(f"FAIL {name}: expected {expected}, got {actual}")
        failures.append(name)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--expected-state-rows", type=int)
    parser.add_argument("--expected-dlq-rows", type=int)
    args = parser.parse_args()

    failures = []
    try:
        connection = _connection()
    except Exception as exc:
        print(f"FAIL database connection: {exc}")
        return 2

    with connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT COUNT(*) AS n FROM customers_current_state")
            state_rows = cursor.fetchone()["n"]
            cursor.execute("SELECT COUNT(DISTINCT customer_id) AS n FROM customers_current_state")
            distinct_ids = cursor.fetchone()["n"]
            _check(cursor, "state rows equal distinct IDs", state_rows, distinct_ids, failures)

            cursor.execute("SELECT COUNT(*) AS n FROM customers_current_state WHERE customer_id = '' OR customer_id IS NULL")
            _check(cursor, "no empty customer IDs", cursor.fetchone()["n"], 0, failures)

            cursor.execute("SELECT COUNT(*) AS n FROM customers_current_state WHERE risk_score < 0")
            _check(cursor, "risk score is non-negative", cursor.fetchone()["n"], 0, failures)

            cursor.execute("""
                SELECT COUNT(*) AS n FROM customers_current_state
                WHERE (risk_score >= 80 AND risk_level <> 'critical')
                   OR (risk_score BETWEEN 60 AND 79 AND risk_level <> 'high')
                   OR (risk_score BETWEEN 30 AND 59 AND risk_level <> 'medium')
                   OR (risk_score < 30 AND risk_level <> 'low')
            """)
            _check(cursor, "risk levels match thresholds", cursor.fetchone()["n"], 0, failures)

            cursor.execute("SELECT COUNT(*) AS n FROM customers_current_state WHERE event_timestamp IS NULL")
            _check(cursor, "state timestamps are present", cursor.fetchone()["n"], 0, failures)

            cursor.execute("SELECT COUNT(*) AS n FROM stg_customers")
            _check(cursor, "staging table is empty after batch", cursor.fetchone()["n"], 0, failures)

            if args.expected_state_rows is not None:
                _check(cursor, "expected state rows", state_rows, args.expected_state_rows, failures)
            if args.expected_dlq_rows is not None:
                cursor.execute("SELECT COUNT(*) AS n FROM dlq_errors")
                _check(cursor, "expected DLQ rows", cursor.fetchone()["n"], args.expected_dlq_rows, failures)

    print("RESULT: FAIL" if failures else "RESULT: PASS")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
