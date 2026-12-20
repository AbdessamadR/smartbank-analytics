
from pyspark.sql import SparkSession, functions as F

BASE = "/opt/spark/data/lakehouse"

spark = (
    SparkSession.builder
    .appName("SmartBank-Gold-Model-Details")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    tx = spark.read.format("delta").load(f"{BASE}/silver/transactions")
    at = spark.read.format("delta").load(f"{BASE}/silver/alert_transactions")
    aa = spark.read.format("delta").load(f"{BASE}/silver/alert_accounts")
    sar = spark.read.format("delta").load(f"{BASE}/silver/sar_accounts")

    # 1. Compare alert-account memberships.
    aa_pairs = (
        aa.select(
            "alert_id",
            F.col("acct_id").alias("account_id")
        ).distinct()
    )

    sar_pairs = (
        sar.select("alert_id", "account_id").distinct()
    )

    aa_only = aa_pairs.join(
        sar_pairs, ["alert_id", "account_id"], "left_anti"
    )

    sar_only = sar_pairs.join(
        aa_pairs, ["alert_id", "account_id"], "left_anti"
    )

    print("\n========== ACCOUNT MEMBERSHIP DIFFERENCES ==========")
    print("ALERT_ACCOUNTS_ONLY:", aa_only.count())
    print("SAR_ACCOUNTS_ONLY:", sar_only.count())

    aa_only.show(20, False)
    sar_only.show(20, False)

    # 2. Standardize alert metadata across three sources.
    alert_metadata = (
        at.select("alert_id", "alert_type")
        .withColumn("source", F.lit("alert_transactions"))
        .unionByName(
            aa.select("alert_id", "alert_type")
            .withColumn("source", F.lit("alert_accounts"))
        )
        .unionByName(
            sar.select("alert_id", "alert_type")
            .withColumn("source", F.lit("sar_accounts"))
        )
    )

    print("\n========== ALERT TYPE CONSISTENCY ==========")

    (
        alert_metadata
        .groupBy("alert_id")
        .agg(
            F.countDistinct("alert_type").alias("type_count"),
            F.collect_set("alert_type").alias("alert_types"),
            F.collect_set("source").alias("sources")
        )
        .orderBy("alert_id")
        .show(30, False)
    )

    # 3. Transaction classification.
    print("\n========== TRANSACTION CLASSIFICATION ==========")

    (
        tx.groupBy("alert_id", "is_sar")
        .count()
        .orderBy("alert_id", "is_sar")
        .show(30, False)
    )

    print(
        "TRANSACTIONS_WITH_ALERT_ID:",
        tx.filter(F.col("alert_id").isNotNull()).count()
    )

    print(
        "TRANSACTIONS_WITHOUT_ALERT_MARKER:",
        tx.filter(F.col("alert_id") == -1).count()
    )

    print(
        "TRANSACTIONS_WITH_SAR:",
        tx.filter(F.col("is_sar") == True).count()
    )

    # 4. Validate SAR event dates.
    parsed_sar = sar.withColumn(
        "_parsed_event_date",
        F.to_date(F.col("event_date").cast("string"), "yyyyMMdd")
    )

    invalid_dates = parsed_sar.filter(
        F.col("_parsed_event_date").isNull()
   )

    print("\n========== SAR EVENT DATE ==========")
    print("INVALID_EVENT_DATES:", invalid_dates.count())

    print("GOLD_MODEL_DETAILS_SUCCESS: True")

finally:
    spark.stop()
