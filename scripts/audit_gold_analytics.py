
from pyspark.sql import SparkSession, functions as F

BASE = "/opt/spark/data/lakehouse/gold"

TABLES = {
    "agg_daily_transactions": ["date_key", "transaction_type"],
    "agg_alert_analysis": ["alert_key"],
    "agg_account_activity": ["account_key"],
}

spark = (
    SparkSession.builder
    .appName("AuditGoldAnalytics")
    .getOrCreate()
)

failed = 0

try:
    for table, keys in TABLES.items():
        print(f"\n========== {table} ==========")

        df = spark.read.format("delta").load(f"{BASE}/{table}")

        rows = df.count()
        null_keys = df.filter(
            F.expr(" OR ".join(f"`{k}` IS NULL" for k in keys))
        ).count()

        duplicates = (
            df.groupBy(*keys)
            .count()
            .filter(F.col("count") > 1)
            .count()
        )

        print("ROWS:", rows)
        print("COLUMNS:", df.columns)
        print("NULL_KEYS:", null_keys)
        print("DUPLICATE_KEYS:", duplicates)

        df.printSchema()

        if null_keys > 0 or duplicates > 0:
            failed += 1

    print("\n========== FINAL RESULT ==========")
    print("FAILED_TABLES:", failed)

    if failed == 0:
        print("GOLD_ANALYTICS_KEY_AUDIT_SUCCESS")
    else:
        print("GOLD_ANALYTICS_KEY_AUDIT_FAILED")

finally:
    spark.stop()
