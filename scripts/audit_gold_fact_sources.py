
from pyspark.sql import SparkSession, functions as F

BASE = "/opt/spark/data/lakehouse"

spark = (
    SparkSession.builder
    .appName("SmartBank-Audit-Gold-Fact-Sources")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


def read_silver(name):
    return spark.read.format("delta").load(f"{BASE}/silver/{name}")


def audit_grain(df, name, keys):
    print(f"\n========== {name} ==========")
    print("ROWS:", df.count())

    null_condition = F.lit(False)
    for key in keys:
        null_condition = null_condition | F.col(key).isNull()

    print("NULL_KEY_ROWS:", df.filter(null_condition).count())

    duplicates = (
        df.groupBy(*keys)
        .count()
        .filter(F.col("count") > 1)
    )
    print("DUPLICATE_KEY_GROUPS:", duplicates.count())


try:
    transactions = read_silver("transactions")
    alert_transactions = read_silver("alert_transactions")
    alert_accounts = read_silver("alert_accounts")
    sar_accounts = read_silver("sar_accounts")

    audit_grain(transactions, "TRANSACTIONS", ["tran_id"])
    audit_grain(
        alert_transactions,
        "ALERT_TRANSACTIONS",
        ["alert_id", "tran_id"]
    )
    audit_grain(
        alert_accounts,
        "ALERT_ACCOUNTS",
        ["alert_id", "acct_id"]
    )
    audit_grain(
        sar_accounts,
        "SAR_ACCOUNTS",
        ["alert_id", "account_id"]
    )

    print("\n========== TRANSACTION TYPES ==========")
    transactions.groupBy("tx_type").count().orderBy("tx_type").show(
        100, False
    )

    print("\n========== TRANSACTION DATE COVERAGE ==========")
    dim_date = spark.read.format("delta").load(
        f"{BASE}/gold/dim_date"
    )

    transaction_dates = (
        transactions
        .select(F.to_date("tran_timestamp").alias("calendar_date"))
        .distinct()
        .filter(F.col("calendar_date").isNotNull())
    )

    missing_transaction_dates = (
        transaction_dates.join(
            dim_date.select("calendar_date"),
            "calendar_date",
            "left_anti"
        )
    )

    print(
        "TRANSACTION_DATES_MISSING_IN_DIM_DATE:",
        missing_transaction_dates.count()
    )

    print("\n========== SAR DATE COVERAGE ==========")
    sar_dates = (
        sar_accounts
        .select(
            F.to_date(
                F.to_timestamp(
                    F.col("event_date").cast("string"),
                    "yyyyMMdd"
                )
            ).alias("calendar_date")
        )
        .distinct()
        .filter(F.col("calendar_date").isNotNull())
    )

    missing_sar_dates = sar_dates.join(
        dim_date.select("calendar_date"),
        "calendar_date",
        "left_anti"
    )

    print(
        "SAR_DATES_MISSING_IN_DIM_DATE:",
        missing_sar_dates.count()
    )

    print("\nGOLD_FACT_SOURCE_AUDIT_FINISHED")

finally:
    spark.stop()
