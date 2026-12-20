
from pyspark.sql import SparkSession, functions as F

BASE = "/opt/spark/data/lakehouse"

spark = (
    SparkSession.builder
    .appName("SmartBank-Gold-Relationship-Profiling")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


def load(name):
    return spark.read.format("delta").load(
        f"{BASE}/silver/{name}"
    )


def unmatched(left, right, left_key, right_key):
    return (
        left.select(F.col(left_key).alias("key")).distinct()
        .join(
            right.select(F.col(right_key).alias("key")).distinct(),
            "key",
            "left_anti"
        )
        .count()
    )


try:
    transactions = load("transactions")
    accounts = load("accounts")
    alert_transactions = load("alert_transactions")
    alert_accounts = load("alert_accounts")
    sar_accounts = load("sar_accounts")

    sources = {
        "ALERT_TRANSACTIONS": alert_transactions,
        "ALERT_ACCOUNTS": alert_accounts,
        "SAR_ACCOUNTS": sar_accounts,
    }

    print("\n========== DISTINCT ALERT IDS ==========")

    alert_id_sets = {}

    for name, df in sources.items():
        ids = df.select("alert_id").distinct()
        alert_id_sets[name] = ids

        print(name, "DISTINCT_ALERTS:", ids.count())

    names = list(alert_id_sets)

    for i in range(len(names)):
        for j in range(i + 1, len(names)):
            a, b = names[i], names[j]

            overlap = (
                alert_id_sets[a]
                .join(alert_id_sets[b], "alert_id", "inner")
                .count()
            )

            print(f"OVERLAP_{a}_{b}:", overlap)

    all_alerts = (
        alert_id_sets[names[0]]
        .union(alert_id_sets[names[1]])
        .union(alert_id_sets[names[2]])
        .distinct()
    )

    print("TOTAL_DISTINCT_ALERT_IDS:", all_alerts.count())

    print("\n========== FOREIGN KEYS ==========")

    print(
        "ALERT_TRANSACTIONS_UNKNOWN_TRAN:",
        unmatched(
            alert_transactions, transactions,
            "tran_id", "tran_id"
        )
    )

    print(
        "ALERT_TRANSACTIONS_UNKNOWN_ORIGIN:",
        unmatched(
            alert_transactions, accounts,
            "orig_acct", "acct_id"
        )
    )

    print(
        "ALERT_TRANSACTIONS_UNKNOWN_BENEFICIARY:",
        unmatched(
            alert_transactions, accounts,
            "bene_acct", "acct_id"
        )
    )

    print(
        "ALERT_ACCOUNTS_UNKNOWN_ACCOUNT:",
        unmatched(
            alert_accounts, accounts,
            "acct_id", "acct_id"
        )
    )

    print(
        "SAR_ACCOUNTS_UNKNOWN_ACCOUNT:",
        unmatched(
            sar_accounts, accounts,
            "account_id", "acct_id"
        )
    )

    print("\n========== TRANSACTION ALERT MAPPING ==========")

    matched = (
        transactions.alias("t")
        .join(
            alert_transactions.alias("a"),
            F.col("t.tran_id") == F.col("a.tran_id"),
            "inner"
        )
    )

    print("MATCHED_TRANSACTION_ALERT_ROWS:", matched.count())

    print(
        "ALERT_ID_MISMATCHES:",
        matched.filter(
            F.col("t.alert_id") != F.col("a.alert_id")
        ).count()
    )

    print("\n========== SAR VALUES ==========")

    for name, df in sources.items():
        print(f"\n{name}")

        if "is_sar" in df.columns:
            df.groupBy("is_sar").count().show(20, False)

    print("\n========== ALERT TYPES ==========")

    for name, df in sources.items():
        if "alert_type" in df.columns:
            print(name)
            df.groupBy("alert_type").count().show(30, False)

    print("\n========== INTEGER DATE FIELDS ==========")

    for name, columns in {
        "alert_accounts": ["start", "end"],
        "sar_accounts": ["event_date"],
    }.items():
        df = load(name)

        for column in columns:
            df.select(
                F.min(column).alias("MIN"),
                F.max(column).alias("MAX")
            ).show()

    print("\nGOLD_RELATIONSHIP_PROFILE_SUCCESS: True")

finally:
    spark.stop()
