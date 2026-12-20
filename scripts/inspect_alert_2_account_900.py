
from pyspark.sql import SparkSession, functions as F

BASE = "/opt/spark/data/lakehouse"

spark = (
    SparkSession.builder
    .appName("Inspect-Alert-2-Account-900")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    aa = spark.read.format("delta").load(
        f"{BASE}/silver/alert_accounts"
    )
    sar = spark.read.format("delta").load(
        f"{BASE}/silver/sar_accounts"
    )
    tx = spark.read.format("delta").load(
        f"{BASE}/silver/transactions"
    )
    accounts = spark.read.format("delta").load(
        f"{BASE}/silver/accounts"
    )

    print("\n=== ALERT_ACCOUNT RECORD ===")
    aa.filter(
        (F.col("alert_id") == 2) &
        (F.col("acct_id") == 900)
    ).show(truncate=False)

    print("\n=== SAR_ACCOUNT RECORDS FOR ALERT 2 ===")
    sar.filter(F.col("alert_id") == 2).show(truncate=False)

    print("\n=== ACCOUNT 900 ===")
    accounts.filter(
        F.col("acct_id") == 900
    ).show(truncate=False)

    print("\n=== TRANSACTIONS INVOLVING ACCOUNT 900 ===")
    tx.filter(
        (F.col("alert_id") == 2) &
        (
            (F.col("orig_acct") == 900) |
            (F.col("bene_acct") == 900)
        )
    ).show(50, truncate=False)

    print("\nALERT_2_ACCOUNT_900_INSPECTION_SUCCESS: True")

finally:
    spark.stop()
