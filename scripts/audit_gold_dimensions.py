
from pyspark.sql import SparkSession, functions as F

BASE = "/opt/spark/data/lakehouse"
GOLD = f"{BASE}/gold"

spark = (
    SparkSession.builder
    .appName("SmartBank-Audit-Gold-Dimensions")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


def read_delta(path):
    return spark.read.format("delta").load(path)


def audit_key(df, key, name):
    print(f"\n--- {name} : KEY AUDIT ---")

    print("ROWS:", df.count())
    print("NULL_KEYS:", df.filter(F.col(key).isNull()).count())

    duplicates = (
        df.groupBy(key)
        .count()
        .filter(F.col("count") > 1)
    )

    print("DUPLICATE_KEYS:", duplicates.count())


try:
    print("\n========== GOLD DIMENSIONS AUDIT ==========")

    # 1. DIM_ACCOUNT
    dim_account = read_delta(f"{GOLD}/dim_account")

    print("\n========== DIM_ACCOUNT ==========")
    dim_account.printSchema()
    audit_key(dim_account, "acct_id", "DIM_ACCOUNT")

    silver_accounts = read_delta(f"{BASE}/silver/accounts")

    print(
        "SILVER_ACCOUNT_KEYS:",
        silver_accounts.select("acct_id").distinct().count()
    )

    print(
        "GOLD_ACCOUNT_KEYS:",
        dim_account.select("acct_id").distinct().count()
    )

    print(
        "ACCOUNTS_MISSING_IN_GOLD:",
        silver_accounts.select("acct_id").distinct()
        .join(dim_account.select("acct_id").distinct(),
              "acct_id", "left_anti").count()
    )

    # 2. DIM_TRANSACTION_TYPE
    dim_tx_type = read_delta(f"{GOLD}/dim_transaction_type")

    print("\n========== DIM_TRANSACTION_TYPE ==========")
    dim_tx_type.printSchema()
    audit_key(
        dim_tx_type,
        "transaction_type",
        "DIM_TRANSACTION_TYPE"
    )
    dim_tx_type.orderBy("transaction_type").show(100, False)

    # 3. DIM_ALERT
    dim_alert = read_delta(f"{GOLD}/dim_alert")

    print("\n========== DIM_ALERT ==========")
    dim_alert.printSchema()
    audit_key(dim_alert, "alert_id", "DIM_ALERT")
    dim_alert.orderBy("alert_id").show(30, False)

    print(
        "NO_ALERT_ROWS:",
        dim_alert.filter(F.col("alert_id") == -1).count()
    )

    # 4. DIM_DATE
    dim_date = read_delta(f"{GOLD}/dim_date")

    print("\n========== DIM_DATE ==========")
    dim_date.printSchema()
    audit_key(dim_date, "date_key", "DIM_DATE")

    print(
        "DATE_RANGE:",
        dim_date.agg(
            F.min("calendar_date").alias("min_date"),
            F.max("calendar_date").alias("max_date")
        ).first()
    )

    print("DATE_ROWS:", dim_date.count())

    print(
        "DATE_KEY_MISMATCHES:",
        dim_date.filter(
            F.col("date_key") !=
            F.date_format("calendar_date", "yyyyMMdd").cast("int")
        ).count()
    )

    print(
        "GOLD_DIMENSION_AUDIT_SUCCESS: True"
    )

finally:
    spark.stop()
