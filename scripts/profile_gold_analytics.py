
from pyspark.sql import SparkSession, functions as F

BASE = "/opt/spark/data/lakehouse/gold"

spark = (
    SparkSession.builder
    .appName("ProfileGoldAnalytics")
    .getOrCreate()
)

def load(name):
    return spark.read.format("delta").load(f"{BASE}/{name}")

try:
    tx = load("fact_transactions")
    alert_tx = load("fact_alert_transactions")
    alert_accounts = load("fact_alert_accounts")
    sar_accounts = load("fact_sar_accounts")

    print("\n========== TRANSACTION PROFILE ==========")

    tx.select(
        F.count("*").alias("transactions"),
        F.sum("base_amt").alias("total_amount"),
        F.avg("base_amt").alias("average_amount"),
        F.min("base_amt").alias("min_amount"),
        F.max("base_amt").alias("max_amount"),
        F.countDistinct("origin_account_key").alias("origin_accounts"),
        F.countDistinct("beneficiary_account_key").alias("beneficiary_accounts")
    ).show(truncate=False)

    print("\n========== TRANSACTIONS BY YEAR ==========")

    tx.groupBy(
        F.year("tran_timestamp").alias("year")
    ).agg(
        F.count("*").alias("transaction_count"),
        F.sum("base_amt").alias("total_amount"),
        F.avg("base_amt").alias("average_amount")
    ).orderBy("year").show(truncate=False)

    print("\n========== SAR TRANSACTIONS ==========")

    tx.groupBy("is_sar").agg(
        F.count("*").alias("transaction_count"),
        F.sum("base_amt").alias("total_amount")
    ).show(truncate=False)

    print("\n========== ALERTS BY TYPE ==========")

    alert_tx.groupBy("alert_type").agg(
        F.countDistinct("tran_id").alias("transaction_count"),
        F.countDistinct("alert_key").alias("alert_count"),
        F.sum("base_amt").alias("total_amount")
    ).orderBy("alert_type").show(truncate=False)

    print("\n========== ALERT ACCOUNTS ==========")

    alert_accounts.groupBy("alert_type").agg(
        F.count("*").alias("membership_count"),
        F.countDistinct("account_key").alias("distinct_accounts")
    ).orderBy("alert_type").show(truncate=False)

    print("\n========== SAR ACCOUNTS ==========")

    sar_accounts.groupBy("is_sar").agg(
        F.count("*").alias("record_count"),
        F.countDistinct("account_key").alias("distinct_accounts")
    ).show(truncate=False)

    print("\n========== TRANSACTION TYPES ==========")

    tx.groupBy("transaction_type").count().show(truncate=False)

    print("\nGOLD_ANALYTICS_PROFILE_SUCCESS")

finally:
    spark.stop()
