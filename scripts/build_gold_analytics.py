
import os
import uuid
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.storagelevel import StorageLevel


BASE = Path("/opt/spark/data/lakehouse/gold")

SOURCES = {
    "transactions": "fact_transactions",
    "alert_transactions": "fact_alert_transactions",
    "alert_accounts": "fact_alert_accounts",
    "sar_accounts": "fact_sar_accounts",
}

OUTPUTS = [
    "agg_daily_transactions",
    "agg_alert_analysis",
    "agg_account_activity",
]

EXPECTED_SOURCE_COUNTS = {
    "transactions": 121457,
    "alert_transactions": 65,
    "alert_accounts": 73,
    "sar_accounts": 72,
}

EXPECTED_ALERT_COUNT = 10


def assert_unique(df, keys, table_name):
    duplicate = (
        df.groupBy(*keys)
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    )

    if duplicate:
        raise ValueError(
            f"Duplicate keys in {table_name}: {keys}"
        )


def assert_no_nulls(df, columns, table_name):
    condition = None

    for column in columns:
        current = F.col(column).isNull()
        condition = (
            current if condition is None
            else condition | current
        )

    if df.filter(condition).limit(1).count():
        raise ValueError(
            f"Null key detected in {table_name}: {columns}"
        )


def assert_consistent_alert_types(df, table_name):
    inconsistent = (
        df.groupBy("alert_key")
        .agg(
            F.countDistinct("alert_type").alias("type_count")
        )
        .filter(F.col("type_count") > 1)
        .limit(1)
        .count()
    )

    if inconsistent:
        raise ValueError(
            f"Inconsistent alert types in {table_name}"
        )


def get_count(df):
    return df.count()


def validate_source_counts(sources):
    print("\n========== SOURCE COUNTS ==========")

    for name, expected in EXPECTED_SOURCE_COUNTS.items():
        actual = get_count(sources[name])

        print(
            f"{name}: {actual} | EXPECTED: {expected}"
        )

        if actual != expected:
            raise ValueError(
                f"Unexpected source count for {name}: "
                f"{actual} instead of {expected}"
            )


def build_daily_transactions(tx):
    print("\n========== AGG DAILY TRANSACTIONS ==========")

    return (
        tx.groupBy("date_key", "transaction_type")
        .agg(
            F.count("*").alias("transaction_count"),

            F.sum("base_amt").alias("total_amount"),

            F.avg("base_amt").alias("average_amount"),

            F.sum(
                F.when(F.col("is_sar") == True, 1)
                .otherwise(0)
            ).alias("sar_transaction_count"),

            F.sum(
                F.when(
                    F.col("is_sar") == True,
                    F.col("base_amt"),
                ).otherwise(0.0)
            ).alias("sar_amount"),

            F.sum(
                F.when(F.col("is_sar") == False, 1)
                .otherwise(0)
            ).alias("non_sar_transaction_count"),
        )
    )


def build_alert_analysis(alert_tx, alert_accounts, sar_accounts):
    print("\n========== AGG ALERT ANALYSIS ==========")

    # Transactions per alert.
    alert_tx_agg = (
        alert_tx.groupBy("alert_key")
        .agg(
            F.countDistinct("tran_id")
            .alias("transaction_count"),

            F.sum("base_amt")
            .alias("transaction_amount"),
        )
    )

    # Affected accounts per alert.
    alert_account_agg = (
        alert_accounts.groupBy("alert_key")
        .agg(
            F.countDistinct("account_key")
            .alias("affected_account_count")
        )
    )

    # SAR accounts and customers per alert.
    sar_account_agg = (
        sar_accounts
        .filter(
            F.upper(F.trim(F.col("is_sar"))) == "YES"
        )
        .groupBy("alert_key")
        .agg(
            F.countDistinct("account_key")
            .alias("sar_account_count"),

            F.countDistinct("customer_id")
            .alias("sar_customer_count"),
        )
    )

    # Collect alert keys and types from all sources.
    alert_keys = (
        alert_tx.select("alert_key", "alert_type")
        .unionByName(
            alert_accounts.select("alert_key", "alert_type")
        )
        .unionByName(
            sar_accounts.select("alert_key", "alert_type")
        )
        .groupBy("alert_key")
        .agg(
            F.first("alert_type", ignorenulls=True)
            .alias("alert_type")
        )
    )

    # Join already aggregated datasets.
    alerts = (
        alert_keys
        .join(alert_tx_agg, "alert_key", "left")
        .join(alert_account_agg, "alert_key", "left")
        .join(sar_account_agg, "alert_key", "left")
        .fillna({
            "transaction_count": 0,
            "transaction_amount": 0.0,
            "affected_account_count": 0,
            "sar_account_count": 0,
            "sar_customer_count": 0,
        })
    )

    return alerts


def build_account_activity(tx):
    print("\n========== AGG ACCOUNT ACTIVITY ==========")

    # Outgoing activity.
    outgoing = (
        tx.groupBy(
            F.col("origin_account_key").alias("account_key")
        )
        .agg(
            F.countDistinct("tran_id")
            .alias("outgoing_transaction_count"),

            F.sum("base_amt")
            .alias("outgoing_amount"),

            F.sum(
                F.when(F.col("is_sar") == True, 1)
                .otherwise(0)
            ).alias("sar_outgoing_count"),
        )
    )

    # Incoming activity.
    incoming = (
        tx.groupBy(
            F.col("beneficiary_account_key").alias("account_key")
        )
        .agg(
            F.countDistinct("tran_id")
            .alias("incoming_transaction_count"),

            F.sum("base_amt")
            .alias("incoming_amount"),

            F.sum(
                F.when(F.col("is_sar") == True, 1)
                .otherwise(0)
            ).alias("sar_incoming_count"),
        )
    )

    # Keep accounts with at least one incoming or outgoing transaction.
    activity = (
        outgoing.join(
            incoming,
            on="account_key",
            how="full_outer",
        )
        .fillna({
            "outgoing_transaction_count": 0,
            "outgoing_amount": 0.0,
            "sar_outgoing_count": 0,
            "incoming_transaction_count": 0,
            "incoming_amount": 0.0,
            "sar_incoming_count": 0,
        })
        .withColumn(
            "total_transaction_count",
            F.col("outgoing_transaction_count")
            + F.col("incoming_transaction_count"),
        )
        .withColumn(
            "total_amount",
            F.col("outgoing_amount")
            + F.col("incoming_amount"),
        )
    )

    return activity


def validate_alert_results(alerts):
    print("\n========== ALERT VALIDATION ==========")

    alert_count = alerts.count()

    if alert_count != EXPECTED_ALERT_COUNT:
        raise ValueError(
            f"Expected {EXPECTED_ALERT_COUNT} alerts, "
            f"found {alert_count}"
        )

    totals = alerts.agg(
        F.sum("transaction_count").alias("transactions"),
        F.sum("affected_account_count").alias("accounts"),
        F.sum("sar_account_count").alias("sar_accounts"),
    ).first()

    print("ALERT_COUNT:", alert_count)
    print("ALERT_TRANSACTIONS:", totals["transactions"])
    print("AFFECTED_ACCOUNT_MEMBERSHIPS:", totals["accounts"])
    print("SAR_ACCOUNT_MEMBERSHIPS:", totals["sar_accounts"])

    if totals["transactions"] != 65:
        raise ValueError("Unexpected alert transaction total")

    if totals["accounts"] != 73:
        raise ValueError("Unexpected affected account total")

    if totals["sar_accounts"] != 72:
        raise ValueError("Unexpected SAR account total")


def validate_aggregations(daily, alerts, activity):
    print("\n========== PRE-WRITE VALIDATION ==========")

    assert_no_nulls(
        daily,
        ["date_key", "transaction_type"],
        "agg_daily_transactions",
    )

    assert_unique(
        daily,
        ["date_key", "transaction_type"],
        "agg_daily_transactions",
    )

    assert_no_nulls(
        alerts,
        ["alert_key", "alert_type"],
        "agg_alert_analysis",
    )

    assert_unique(
        alerts,
        ["alert_key"],
        "agg_alert_analysis",
    )

    assert_no_nulls(
        activity,
        ["account_key"],
        "agg_account_activity",
    )

    assert_unique(
        activity,
        ["account_key"],
        "agg_account_activity",
    )

    validate_alert_results(alerts)

    print("PRE_WRITE_VALIDATION_SUCCESS")


def write_staging_tables(spark, datasets, staging_paths):
    print("\n========== WRITE STAGING DELTA TABLES ==========")

    for name, df in datasets.items():
        path = staging_paths[name]

        df.write.format("delta").mode("errorifexists").save(
            str(path)
        )

        print("STAGING_CREATED:", name)


def audit_staging_tables(spark, staging_paths):
    print("\n========== STAGING READ-BACK AUDIT ==========")

    expected_keys = {
        "agg_daily_transactions": [
            "date_key",
            "transaction_type",
        ],
        "agg_alert_analysis": ["alert_key"],
        "agg_account_activity": ["account_key"],
    }

    row_counts = {}

    for name, keys in expected_keys.items():
        df = spark.read.format("delta").load(
            str(staging_paths[name])
        )

        count = df.count()

        if count == 0:
            raise ValueError(f"Empty output table: {name}")

        assert_no_nulls(df, keys, name)
        assert_unique(df, keys, name)

        row_counts[name] = count

        print(f"AUDIT_OK: {name} | ROWS: {count}")

    return row_counts


def promote_staging_tables(staging_paths):
    print("\n========== PROMOTE ANALYTICS TABLES ==========")

    promoted = []

    try:
        for name in OUTPUTS:
            source = staging_paths[name]
            destination = BASE / name

            if destination.exists():
                raise FileExistsError(
                    f"Destination appeared during build: {destination}"
                )

            os.rename(str(source), str(destination))
            promoted.append(name)

            print("TABLE_CREATED:", name)

    except Exception:
        print("\nPROMOTION_FAILED: attempting rollback")

        for name in reversed(promoted):
            source = BASE / name
            destination = staging_paths[name]

            try:
                if source.exists() and not destination.exists():
                    os.rename(str(source), str(destination))
                    print("ROLLBACK_OK:", name)
            except Exception as rollback_error:
                print(
                    "ROLLBACK_WARNING:",
                    name,
                    str(rollback_error),
                )

        raise


def main():
    spark = (
        SparkSession.builder
        .appName("BuildGoldAnalytics")
        .getOrCreate()
    )

    staging_paths = {}
    cached_datasets = []

    try:
        print("========== PREFLIGHT ==========")

        # Check all source tables.
        for name in SOURCES.values():
            path = BASE / name

            if not path.exists():
                raise FileNotFoundError(
                    f"Missing source table: {path}"
                )

            print("SOURCE_OK:", name)

        # Refuse to overwrite any final destination.
        for name in OUTPUTS:
            path = BASE / name

            if path.exists():
                raise FileExistsError(
                    f"Destination already exists: {path}"
                )

            print("DESTINATION_AVAILABLE:", name)

        # Create unique staging paths.
        run_id = uuid.uuid4().hex[:12]

        for name in OUTPUTS:
            staging_paths[name] = (
                BASE / f"_staging_{run_id}_{name}"
            )

            if staging_paths[name].exists():
                raise FileExistsError(
                    f"Staging path already exists: {staging_paths[name]}"
                )

        print("\n========== LOAD SOURCES ==========")

        sources = {
            key: spark.read.format("delta").load(
                str(BASE / name)
            )
            for key, name in SOURCES.items()
        }

        validate_source_counts(sources)

        tx = sources["transactions"]
        alert_tx = sources["alert_transactions"]
        alert_accounts = sources["alert_accounts"]
        sar_accounts = sources["sar_accounts"]

        # Check consistency within each alert source.
        print("\n========== ALERT TYPE CONSISTENCY ==========")

        for df, name in [
            (alert_tx, "fact_alert_transactions"),
            (alert_accounts, "fact_alert_accounts"),
            (sar_accounts, "fact_sar_accounts"),
        ]:
            assert_consistent_alert_types(df, name)

        # Check consistency across all alert sources.
        all_alert_types = (
            alert_tx.select("alert_key", "alert_type")
            .unionByName(
                alert_accounts.select("alert_key", "alert_type")
            )
            .unionByName(
                sar_accounts.select("alert_key", "alert_type")
            )
        )

        assert_consistent_alert_types(
            all_alert_types,
            "all alert sources",
        )

        # Build aggregations.
        daily = build_daily_transactions(tx)
        alerts = build_alert_analysis(
            alert_tx,
            alert_accounts,
            sar_accounts,
        )
        activity = build_account_activity(tx)

        datasets = {
            "agg_daily_transactions": daily,
            "agg_alert_analysis": alerts,
            "agg_account_activity": activity,
        }

        # Persist to avoid repeatedly recalculating aggregations.
        for df in datasets.values():
            df.persist(StorageLevel.MEMORY_AND_DISK)
            cached_datasets.append(df)

        validate_aggregations(daily, alerts, activity)

        # Write to unique staging locations, not final destinations.
        write_staging_tables(
            spark,
            datasets,
            staging_paths,
        )

        # Validate written Delta data before promotion.
        row_counts = audit_staging_tables(
            spark,
            staging_paths,
        )

        # Promote only after all three staging tables pass audit.
        promote_staging_tables(staging_paths)

        print("\n========== FINAL RESULT ==========")

        for name, count in row_counts.items():
            print(f"FINAL_TABLE: {name} | ROWS: {count}")

        print("\nGOLD_ANALYTICS_BUILD_SUCCESS")

    except Exception as error:
        print("\nGOLD_ANALYTICS_BUILD_FAILED")
        print("ERROR:", str(error))
        print(
            "Any remaining staging directories have been "
            "preserved for inspection."
        )
        raise

    finally:
        for df in cached_datasets:
            df.unpersist()

        spark.stop()


if __name__ == "__main__":
    main()
