
from pyspark.sql import SparkSession, functions as F
from pyspark.storagelevel import StorageLevel

BASE = "/opt/spark/data/lakehouse"
SILVER = f"{BASE}/silver"
GOLD = f"{BASE}/gold"

EXPECTED = {
    "transactions": 121457,
    "alert_transactions": 65,
    "alert_accounts": 73,
    "sar_accounts": 72,
}

spark = (
    SparkSession.builder
    .appName("SmartBank-Build-Gold-Facts")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")


def read_delta(path):
    return spark.read.format("delta").load(path)


def assert_unique(df, keys, name):
    duplicates = (
        df.groupBy(*keys)
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    )
    if duplicates:
        raise ValueError(f"{name}: duplicate grain {keys}")


def assert_no_nulls(df, keys, name):
    condition = F.lit(False)
    for key in keys:
        condition = condition | F.col(key).isNull()

    if df.filter(condition).limit(1).count():
        raise ValueError(f"{name}: null key in {keys}")


def assert_fk(df, column, dimension, dimension_column, name):
    missing = (
        df.select(F.col(column).alias("_key"))
        .distinct()
        .filter(F.col("_key").isNotNull())
        .join(
            dimension.select(
                F.col(dimension_column).alias("_key")
            ).distinct(),
            "_key",
            "left_anti"
        )
        .limit(1)
        .count()
    )
    if missing:
        raise ValueError(f"{name}: unmatched foreign key {column}")


def save_fact(df, name, keys):
    path = f"{GOLD}/fact_{name}"

    fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(
        spark._jsc.hadoopConfiguration()
    )
    target = spark._jvm.org.apache.hadoop.fs.Path(path)

    if fs.exists(target):
        raise RuntimeError(f"STOP: destination already exists: {path}")

    df = df.persist(StorageLevel.MEMORY_AND_DISK)

    try:
        assert_no_nulls(df, keys, name)
        assert_unique(df, keys, name)

        actual = df.count()
        if actual != EXPECTED[name]:
            raise ValueError(
                f"{name}: expected {EXPECTED[name]}, got {actual}"
            )

        df.write.format("delta").mode("errorifexists").save(path)
        print(f"FACT_CREATED: fact_{name} | ROWS: {actual}")

    finally:
        df.unpersist()


try:
    print("========== LOAD DIMENSIONS ==========")

    accounts = read_delta(f"{GOLD}/dim_account")
    alerts = read_delta(f"{GOLD}/dim_alert")
    dates = read_delta(f"{GOLD}/dim_date")
    types = read_delta(f"{GOLD}/dim_transaction_type")

    account_keys = accounts.select("acct_id").distinct()
    alert_keys = alerts.select("alert_id").distinct()
    date_keys = dates.select("date_key").distinct()
    type_keys = types.select("transaction_type").distinct()

    # 1. FACT TRANSACTIONS
    print("========== FACT TRANSACTIONS ==========")

    src = read_delta(f"{SILVER}/transactions").alias("s")

    fact = (
        src
        .join(
            account_keys.alias("o"),
            F.col("s.orig_acct") == F.col("o.acct_id"),
            "left"
        )
        .join(
            account_keys.alias("b"),
            F.col("s.bene_acct") == F.col("b.acct_id"),
            "left"
        )
        .join(
            dates.alias("d"),
            F.to_date(F.col("s.tran_timestamp"))
            == F.col("d.calendar_date"),
            "left"
        )
        .join(
            alert_keys.alias("a"),
            F.col("s.alert_id") == F.col("a.alert_id"),
            "left"
        )
        .join(
            type_keys.alias("t"),
            F.col("s.tx_type") == F.col("t.transaction_type"),
            "left"
        )
        .select(
            F.col("s.tran_id"),
            F.col("o.acct_id").alias("origin_account_key"),
            F.col("b.acct_id").alias("beneficiary_account_key"),
            F.col("d.date_key"),
            F.col("t.transaction_type"),
            F.col("s.base_amt"),
            F.col("s.is_sar"),
            F.col("a.alert_id").alias("alert_key"),
            F.col("s.tran_timestamp")
        )
    )

    assert_fk(src, "orig_acct", accounts, "acct_id", "transactions")
    assert_fk(src, "bene_acct", accounts, "acct_id", "transactions")
    assert_fk(
        src.withColumn("date_key", F.date_format(
            "tran_timestamp", "yyyyMMdd").cast("int")),
        "date_key", dates, "date_key", "transactions"
    )
    assert_fk(src, "alert_id", alerts, "alert_id", "transactions")
    assert_fk(src, "tx_type", types, "transaction_type", "transactions")

    save_fact(fact, "transactions", ["tran_id"])

    # 2. FACT ALERT TRANSACTIONS
    print("========== FACT ALERT TRANSACTIONS ==========")

    src = read_delta(f"{SILVER}/alert_transactions").alias("s")

    fact = (
        src
        .join(
            account_keys.alias("o"),
            F.col("s.orig_acct") == F.col("o.acct_id"),
            "left"
        )
        .join(
            account_keys.alias("b"),
            F.col("s.bene_acct") == F.col("b.acct_id"),
            "left"
        )
        .join(
            dates.alias("d"),
            F.to_date(F.col("s.tran_timestamp"))
            == F.col("d.calendar_date"),
            "left"
        )
        .join(
            alert_keys.alias("a"),
            F.col("s.alert_id") == F.col("a.alert_id"),
            "left"
        )
        .select(
            F.col("a.alert_id").alias("alert_key"),
            F.col("s.tran_id"),
            F.col("o.acct_id").alias("origin_account_key"),
            F.col("b.acct_id").alias("beneficiary_account_key"),
            F.col("d.date_key"),
            F.col("s.alert_type"),
            F.col("s.is_sar"),
            F.col("s.tx_type").alias("transaction_type"),
            F.col("s.base_amt"),
            F.col("s.tran_timestamp")
        )
    )

    assert_fk(src, "alert_id", alerts, "alert_id", "alert_transactions")
    assert_fk(src, "orig_acct", accounts, "acct_id", "alert_transactions")
    assert_fk(src, "bene_acct", accounts, "acct_id", "alert_transactions")

    save_fact(
        fact, "alert_transactions", ["alert_key", "tran_id"]
    )

    # 3. FACT ALERT ACCOUNTS
    print("========== FACT ALERT ACCOUNTS ==========")

    src = read_delta(f"{SILVER}/alert_accounts").alias("s")

    fact = (
        src
        .join(
            account_keys.alias("a"),
            F.col("s.acct_id") == F.col("a.acct_id"),
            "left"
        )
        .join(
            alert_keys.alias("l"),
            F.col("s.alert_id") == F.col("l.alert_id"),
            "left"
        )
        .select(
            F.col("l.alert_id").alias("alert_key"),
            F.col("a.acct_id").alias("account_key"),
            F.col("s.alert_type"),
            F.col("s.is_sar"),
            F.col("s.model_id"),
            F.col("s.schedule_id"),
            F.col("s.bank_id"),
            F.col("s.start"),
            F.col("s.end")
        )
    )

    assert_fk(src, "acct_id", accounts, "acct_id", "alert_accounts")
    assert_fk(src, "alert_id", alerts, "alert_id", "alert_accounts")

    save_fact(
        fact, "alert_accounts", ["alert_key", "account_key"]
    )

    # 4. FACT SAR ACCOUNTS
    print("========== FACT SAR ACCOUNTS ==========")

    src = read_delta(f"{SILVER}/sar_accounts").alias("s")

    sar_date = F.to_date(
        F.to_timestamp(
            F.col("s.event_date").cast("string"),
            "yyyyMMdd"
        )
    )

    fact = (
        src
        .join(
            account_keys.alias("a"),
            F.col("s.account_id") == F.col("a.acct_id"),
            "left"
        )
        .join(
            alert_keys.alias("l"),
            F.col("s.alert_id") == F.col("l.alert_id"),
            "left"
        )
        .join(
            dates.alias("d"),
            sar_date == F.col("d.calendar_date"),
            "left"
        )
        .select(
            F.col("l.alert_id").alias("alert_key"),
            F.col("a.acct_id").alias("account_key"),
            F.col("d.date_key"),
            F.col("s.customer_id"),
            F.col("s.alert_type"),
            F.col("s.account_type"),
            F.col("s.is_sar"),
            F.col("s.event_date")
        )
    )

    assert_fk(src, "account_id", accounts, "acct_id", "sar_accounts")
    assert_fk(src, "alert_id", alerts, "alert_id", "sar_accounts")

    save_fact(
        fact, "sar_accounts", ["alert_key", "account_key"]
    )

    print("========== GOLD FACTS BUILD SUCCESS ==========")

finally:
    spark.stop()
