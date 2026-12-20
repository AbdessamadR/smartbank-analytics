from pyspark.sql import SparkSession, functions as F

BASE = "/opt/spark/data/lakehouse/gold"

spark = SparkSession.builder.appName(
        "GoldAnalyticsReconciliation"
    ).getOrCreate()

try:
        facts = spark.read.format("delta").load(
            f"{BASE}/fact_transactions"
        )

        daily = spark.read.format("delta").load(
            f"{BASE}/agg_daily_transactions"
        )

        alerts = spark.read.format("delta").load(
            f"{BASE}/agg_alert_analysis"
        )

        activity = spark.read.format("delta").load(
            f"{BASE}/agg_account_activity"
        )

        print("\n========== TRANSACTIONS ==========")

        facts.select(
            F.count("*").alias("rows"),
            F.sum("base_amt").alias("amount"),
            F.sum(F.col("is_sar").cast("long")).alias("sar_count"),
            F.sum(
                F.when(F.col("is_sar"), F.col("base_amt"))
                .otherwise(0)
            ).alias("sar_amount")
        ).show(truncate=False)

        daily.select(
            F.sum("transaction_count").alias("rows"),
            F.sum("total_amount").alias("amount"),
            F.sum("sar_transaction_count").alias("sar_count"),
            F.sum("sar_amount").alias("sar_amount"),
            F.sum("non_sar_transaction_count").alias("non_sar_count")
        ).show(truncate=False)

        print("\n========== ALERTS ==========")

        alerts.select(
            F.count("*").alias("alerts"),
            F.sum("transaction_count").alias("transactions"),
            F.sum("transaction_amount").alias("amount"),
            F.sum("affected_account_count").alias("affected_memberships"),
            F.sum("sar_account_count").alias("sar_memberships"),
            F.sum("sar_customer_count").alias("sar_customers")
        ).show(truncate=False)

        print("\n========== ACCOUNT ACTIVITY ==========")

        activity.select(
            F.count("*").alias("active_accounts"),
            F.sum("outgoing_transaction_count").alias("outgoing"),
            F.sum("incoming_transaction_count").alias("incoming"),
            F.sum("total_transaction_count").alias("movements"),
            F.sum("outgoing_amount").alias("outgoing_amount"),
            F.sum("incoming_amount").alias("incoming_amount"),
            F.sum("total_amount").alias("total_amount")
        ).show(truncate=False)

finally:
        spark.stop()