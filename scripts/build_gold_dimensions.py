
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    BooleanType,
)


# ============================================================
# SMARTBANK ANALYTICS
# GOLD LAYER - DIMENSION TABLES
# ============================================================

BASE = "/opt/spark/data/lakehouse"
GOLD = f"{BASE}/gold"


# ============================================================
# 1. LOAD SILVER TABLES
# ============================================================

def load(spark, table):
    path = f"{BASE}/silver/{table}"

    return (
        spark.read
        .format("delta")
        .load(path)
    )


# ============================================================
# 2. SAVE GOLD DIMENSIONS
# ============================================================

def save_dimension(spark, df, name):
    path = f"{GOLD}/dim_{name}"

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(path)
    )

    saved = (
        spark.read
        .format("delta")
        .load(path)
    )

    count = saved.count()

    print(f"DIM_{name.upper()}_ROWS:", count)

    return count


# ============================================================
# 3. DIM_ACCOUNT
# ============================================================

def build_dim_account(spark):
    accounts = load(spark, "accounts")

    # Exclude direct customer identifiers and personal details.
    # Keep only attributes useful for AML analysis.

    dim_account = (
        accounts
        .select(
            F.col("acct_id"),

            F.col("type").alias("account_type"),

            F.col("acct_stat").alias("account_status"),

            F.col("acct_rptng_crncy").alias(
                "reporting_currency"
            ),

            F.col("prior_sar_count"),

            F.col("branch_id"),

            F.col("bank_id"),

            F.col("country"),
        )
        .dropDuplicates(["acct_id"])
    )

    return dim_account


# ============================================================
# 4. DIM_TRANSACTION_TYPE
# ============================================================

def build_dim_transaction_type(spark):
    transactions = load(spark, "transactions")

    dim_transaction_type = (
        transactions
        .select(
            F.trim(
                F.col("tx_type")
            ).alias("transaction_type")
        )
        .filter(
            F.col("transaction_type").isNotNull()
            & (F.col("transaction_type") != "")
        )
        .distinct()
        .orderBy("transaction_type")
    )

    return dim_transaction_type


# ============================================================
# 5. DIM_ALERT
# ============================================================

def build_dim_alert(spark):

    alert_transactions = load(
        spark, "alert_transactions"
    )

    alert_accounts = load(
        spark, "alert_accounts"
    )

    sar_accounts = load(
        spark, "sar_accounts"
    )

    # Build a unified list of real alerts.
    # Alert types have already been checked for consistency.

    all_alerts = (
        alert_transactions.select(
            "alert_id", "alert_type"
        )
        .unionByName(
            alert_accounts.select(
                "alert_id", "alert_type"
            )
        )
        .unionByName(
            sar_accounts.select(
                "alert_id", "alert_type"
            )
        )
    )

    # One row per alert_id.
    base = (
        all_alerts
        .groupBy("alert_id")
        .agg(
            F.min("alert_type").alias("alert_type")
        )
    )

    # Identify alerts represented in each source.

    transaction_ids = (
        alert_transactions
        .select("alert_id")
        .distinct()
        .withColumn(
            "has_alert_transactions",
            F.lit(True)
        )
    )

    account_ids = (
        alert_accounts
        .select("alert_id")
        .distinct()
        .withColumn(
            "has_alert_accounts",
            F.lit(True)
        )
    )

    sar_ids = (
        sar_accounts
        .select("alert_id")
        .distinct()
        .withColumn(
            "has_sar_accounts",
            F.lit(True)
        )
    )

    # Combine alert information.

    alerts = (
        base
        .join(
            transaction_ids,
            "alert_id",
            "left"
        )
        .join(
            account_ids,
            "alert_id",
            "left"
        )
        .join(
            sar_ids,
            "alert_id",
            "left"
        )
        .fillna(
            False,
            subset=[
                "has_alert_transactions",
                "has_alert_accounts",
                "has_sar_accounts",
            ]
        )
    )

    # Special member for transactions without an alert.
    # The source uses alert_id = -1 for these transactions.

    no_alert_schema = StructType([
        StructField(
            "alert_id",
            IntegerType(),
            False
        ),
        StructField(
            "alert_type",
            StringType(),
            False
        ),
        StructField(
            "has_alert_transactions",
            BooleanType(),
            False
        ),
        StructField(
            "has_alert_accounts",
            BooleanType(),
            False
        ),
        StructField(
            "has_sar_accounts",
            BooleanType(),
            False
        ),
    ])

    no_alert = spark.createDataFrame(
        [
            (-1, "NO_ALERT", False, False, False)
        ],
        schema=no_alert_schema
    )

    # Final dimension: 10 real alerts + 1 special member.

    dim_alert = (
        alerts
        .unionByName(no_alert)
        .orderBy("alert_id")
    )

    return dim_alert


# ============================================================
# 6. DIM_DATE
# ============================================================

def build_dim_date(spark):

    transactions = load(spark, "transactions")

    sar_accounts = load(spark, "sar_accounts")

    # Dates from transactions.

    transaction_dates = (
        transactions
        .select(
            F.to_date(
                F.col("tran_timestamp")
            ).alias("calendar_date")
        )
    )

    # Dates from SAR accounts.
    # event_date follows YYYYMMDD format.

    sar_dates = (
        sar_accounts
        .select(
            F.to_date(
                F.col("event_date").cast("string"),
                "yyyyMMdd"
            ).alias("calendar_date")
        )
    )

    # Combine all valid dates.

    all_dates = (
        transaction_dates
        .unionByName(sar_dates)
        .filter(
            F.col("calendar_date").isNotNull()
        )
    )

    # Determine calendar boundaries.

    bounds = all_dates.agg(
        F.min("calendar_date").alias("min_date"),
        F.max("calendar_date").alias("max_date")
    ).first()

    if bounds["min_date"] is None:
        raise RuntimeError(
            "No valid dates found for DIM_DATE"
        )

    # Generate a continuous calendar.

    calendar = spark.range(1).select(
        F.explode(
            F.sequence(
                F.lit(bounds["min_date"]).cast("date"),
                F.lit(bounds["max_date"]).cast("date"),
                F.expr("INTERVAL 1 DAY")
            )
        ).alias("calendar_date")
    )

    # Build date attributes.

    dim_date = calendar.select(
        F.date_format(
            "calendar_date",
            "yyyyMMdd"
        ).cast("int").alias("date_key"),

        F.col("calendar_date"),

        F.year("calendar_date").alias("year"),

        F.quarter("calendar_date").alias("quarter"),

        F.month("calendar_date").alias("month"),

        F.date_format(
            "calendar_date",
            "MMMM"
        ).alias("month_name"),

        F.dayofmonth("calendar_date").alias("day"),

        F.dayofweek("calendar_date").alias("day_of_week"),

        F.date_format(
            "calendar_date",
            "EEEE"
        ).alias("day_name"),

        F.weekofyear("calendar_date").alias("week_of_year"),

        F.dayofweek("calendar_date")
        .isin(1, 7)
        .alias("is_weekend"),
    )

    return dim_date


# ============================================================
# 7. MAIN EXECUTION
# ============================================================

def main():

    spark = (
        SparkSession.builder
        .appName("SmartBank-Gold-Dimensions")
        .config(
            "spark.sql.session.timeZone",
            "UTC"
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        print("\n========== GOLD DIMENSIONS ==========")

        dimensions = {
            "account": build_dim_account(spark),

            "transaction_type": build_dim_transaction_type(spark),

            "alert": build_dim_alert(spark),

            "date": build_dim_date(spark),
        }

        results = {}

        for name, df in dimensions.items():

            print(f"\nDIMENSION: {name.upper()}")

            df.printSchema()

            results[name] = save_dimension(
                spark,
                df,
                name
            )

        # Final expected counts.

        print("\n========== GOLD DIMENSIONS SUMMARY ==========")

        for name, count in results.items():

            print(
                f"DIM_{name.upper()}_ROWS: {count}"
            )

        expected_alert_count = results["alert"] == 11

        if not expected_alert_count:
            raise RuntimeError(
                "Expected 11 rows in DIM_ALERT"
            )

        print("\nGOLD_DIMENSIONS_SUCCESS: True")

    finally:

        spark.stop()


# ============================================================
# ENTRY POINT
# ============================================================

if __name__ == "__main__":
    main()
