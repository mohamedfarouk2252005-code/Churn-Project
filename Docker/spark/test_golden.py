import sys
sys.path.insert(0, "/opt/spark-apps")

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from transformations.derived_features import add_derived_features
from transformations.risk_scoring import add_risk_scoring

spark = SparkSession.builder.master("local[1]").appName("golden_check").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# (customer_id, tenure_in_months, contract, offer, number_of_referrals, premium_tech_support,
#  customer_service_calls_1m, purchases_3m, data_usage_gb_1m, data_usage_gb_3m)
rows = [
    ("C000000023", 3, "Month-to-Month", None, 0, "No", 5, 1, 46.6, 246.6),      # expected: 85 (critical)
    ("C000000000", 7, "Month-to-Month", None, 0, "Yes", 4, 3, 141.4, 341.4),    # expected: 25 (low)
    ("C000000026", 13, "Month-to-Month", None, 0, "No", 4, 0, 87.4, 287.4),    # expected: 50 (medium)
    ("C000000031", 1, "Month-to-Month", None, 0, "No", 2, 1, 72.6, 272.6),     # expected: 30 (medium, new customer)
    ("C000000032", 2, "Month-to-Month", "Offer E", 0, "No", 3, 2, 66.9, 266.9),# expected: 45 (medium, new customer)
    ("C000000039", 0, "One Year", None, 4, "No", 0, 0, 50.0, 250.0),           # expected: 0  (low, floored)
]

cols = [
    "customer_id", "tenure_in_months", "contract", "offer",
    "number_of_referrals", "premium_tech_support",
    "customer_service_calls_1m", "purchases_3m",
    "data_usage_gb_1m", "data_usage_gb_3m"
]

df = (
    spark.createDataFrame(rows, cols)
    .withColumn("age", F.lit(35))
    .withColumn("calls_1m", F.lit(10))
    .withColumn("calls_3m", F.lit(30))
    .withColumn("sms_1m", F.lit(5))
    .withColumn("sms_3m", F.lit(15))
    .withColumn("purchases_1m", F.lit(0))
    .withColumn("customer_service_calls_3m", F.lit(5))
)

out = add_risk_scoring(add_derived_features(df)).select(
    "customer_id", "risk_score", "risk_level", "risk_reasons"
).collect()

expected = {
    "C000000023": 85,
    "C000000000": 25,
    "C000000026": 50,
    "C000000031": 30,
    "C000000032": 45,
    "C000000039": 0,
}

for r in out:
    cid = r["customer_id"]
    score = r["risk_score"]
    print(f"{cid} -> score={score} (expected {expected[cid]}) | level={r['risk_level']} | reasons={r['risk_reasons']}")
    assert score == expected[cid], f"Mismatch for {cid}: got {score}, expected {expected[cid]}"

print("ALL GOLDEN TESTS PASSED!")
spark.stop()
