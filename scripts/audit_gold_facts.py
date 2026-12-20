
from pyspark.sql import SparkSession, functions as F

BASE = "/opt/spark/data/lakehouse/gold"

EXPECTED_ROWS = {
    "fact_transactions": 121457,
    "fact_alert_transactions": 65,
    "fact_alert_accounts": 73,
    "fact_sar_accounts": 72,
}

spark = (
    SparkSession.builder
    .appName("AuditGoldFacts")
    .getOrCreate()
)

errors = 0


def report(label, condition, details=""):
    global errors
    status = "PASS" if condition else "FAIL"
    print(f"[{status}] {label} {details}")
    if not condition:
        errors += 1


def load(name):
    return spark.read.format("delta").load(f"{BASE}/{name}")


def check_rows(name, df):
    actual = df.count()
    expected = EXPECTED_ROWS[name]
    report(
        f"{name} row count",
        actual == expected,
        f"| expected={expected} actual={actual}"
    )


def check_nulls(name, df, columns):
    for column in columns:
        count = df.filter(F.col(column).isNull()).count()
        report(
            f"{name} null {column}",
            count == 0,
            f"| nulls={count}"
        )


def check_unique(name, df, columns):
    duplicates = (
        df.groupBy(*columns)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )
    report(
        f"{name} unique {columns}",
        duplicates == 0,
        f"| duplicate_groups={duplicates}"
    )


def check_fk(name, df, fact_col, dimension, dimension_col):
    source = (
        df.select(F.col(fact_col).alias("_key"))
        .filter(F.col("_key").isNotNull())
        .distinct()
    )

    target = (
        dimension.select(F.col(dimension_col).alias("_key"))
        .filter(F.col("_key").isNotNull())
        .distinct()
    )

    unmatched = source.join(target, "_key", "left_anti").count()

    report(
        f"{name} FK {fact_col} -> {dimension_col}",
        unmatched == 0,
        f"| unmatched_keys={unmatched}"
    )


try:
    print("========== LOAD GOLD TABLES ==========")

    facts = {
        name: load(name)
        for name in EXPECTED_ROWS
    }

    dim_account = load("dim_account")
    dim_alert = load("dim_alert")
    dim_date = load("dim_date")
    dim_transaction_type = load("dim_transaction_type")

    print("\n========== ROW COUNTS ==========")

    for name, df in facts.items():
        check_rows(name, df)

    print("\n========== NULL CHECKS ==========")

    check_nulls(
        "fact_transactions",
        facts["fact_transactions"],
        [
            "tran_id",
            "origin_account_key",
            "beneficiary_account_key",
            "date_key",
            "transaction_type",
            "base_amt",
            "is_sar",
            "alert_key",
            "tran_timestamp",
        ]
    )

    check_nulls(
        "fact_alert_transactions",
        facts["fact_alert_transactions"],
        [
            "alert_key",
            "tran_id",
            "origin_account_key",
            "beneficiary_account_key",
            "date_key",
            "alert_type",
            "is_sar",
            "transaction_type",
            "base_amt",
            "tran_timestamp",
        ]
    )

    check_nulls(
        "fact_alert_accounts",
        facts["fact_alert_accounts"],
        [
            "alert_key",
            "account_key",
            "alert_type",
            "is_sar",
        ]
    )

    check_nulls(
        "fact_sar_accounts",
        facts["fact_sar_accounts"],
        [
            "alert_key",
            "account_key",
            "date_key",
            "alert_type",
            "is_sar",
            "event_date",
        ]
    )

    print("\n========== GRAIN / DUPLICATE CHECKS ==========")

    check_unique(
        "fact_transactions",
        facts["fact_transactions"],
        ["tran_id"]
    )

    check_unique(
        "fact_alert_transactions",
        facts["fact_alert_transactions"],
        ["alert_key", "tran_id"]
    )

    check_unique(
        "fact_alert_accounts",
        facts["fact_alert_accounts"],
        ["alert_key", "account_key"]
    )

    check_unique(
        "fact_sar_accounts",
        facts["fact_sar_accounts"],
        ["alert_key", "account_key"]
    )

    print("\n========== FOREIGN KEY CHECKS ==========")

    account_keys = dim_account.select(
        F.col("acct_id").alias("account_key")
    )

    alert_keys = dim_alert.select(
        F.col("alert_id").alias("alert_key")
    )

    date_keys = dim_date.select("date_key")

    transaction_types = dim_transaction_type.select(
        F.col("transaction_type")
    )

    for name in ["fact_transactions", "fact_alert_transactions"]:
        df = facts[name]

        check_fk(
            name, df, "origin_account_key",
            account_keys, "account_key"
        )

        check_fk(
            name, df, "beneficiary_account_key",
            account_keys, "account_key"
        )

        check_fk(
            name, df, "alert_key",
            alert_keys, "alert_key"
        )

        check_fk(
            name, df, "date_key",
            date_keys, "date_key"
        )

        check_fk(
            name, df, "transaction_type",
            transaction_types, "transaction_type"
        )

    for name in ["fact_alert_accounts", "fact_sar_accounts"]:
        df = facts[name]

        check_fk(
            name, df, "account_key",
            account_keys, "account_key"
        )

        check_fk(
            name, df, "alert_key",
            alert_keys, "alert_key"
        )

    check_fk(
        "fact_sar_accounts",
        facts["fact_sar_accounts"],
        "date_key",
        date_keys,
        "date_key"
    )

    print("\n========== FACT RELATIONSHIP CHECKS ==========")

    check_fk(
        "fact_alert_transactions",
        facts["fact_alert_transactions"],
        "tran_id",
        facts["fact_transactions"],
        "tran_id"
    )

    print("\n========== BUSINESS CONSISTENCY ==========")

    transactions = facts["fact_transactions"]

    mismatch = transactions.filter(
        (F.col("alert_key") == -1) & (F.col("is_sar") == True)
        | (F.col("alert_key") != -1) & (F.col("is_sar") == False)
    ).count()

    report(
        "transaction alert / is_sar consistency",
        mismatch == 0,
        f"| mismatches={mismatch}"
    )

    sar_values = (
        facts["fact_sar_accounts"]
        .groupBy("is_sar")
        .count()
        .collect()
    )

    print("SAR source values:", [
        (row["is_sar"], row["count"]) for row in sar_values
    ])

    invalid_sar = facts["fact_sar_accounts"].filter(
        F.col("is_sar") != "YES"
    ).count()

    report(
        "fact_sar_accounts is_sar values",
        invalid_sar == 0,
        f"| values_different_from_YES={invalid_sar}"
    )

    print("\n========== AUDIT SUMMARY ==========")
    print("TOTAL_FAILED_CHECKS:", errors)

    if errors == 0:
        print("GOLD_FACTS_AUDIT_SUCCESS")
    else:
        print("GOLD_FACTS_AUDIT_FAILED")

finally:
    spark.stop()
