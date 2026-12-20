
from pyspark.sql import SparkSession, functions as F

BASE = "/opt/spark/data/lakehouse"

TABLES = {
    "transactions": ["tran_id"],
    "accounts": ["acct_id"],
    "alert_transactions": ["alert_id", "tran_id"],
    "alert_accounts": ["alert_id", "acct_id"],
    "sar_accounts": ["alert_id", "account_id"],
}

def main():
    spark = (
        SparkSession.builder
        .appName("SmartBank-Gold-Source-Inspection")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        for table, keys in TABLES.items():

            path = f"{BASE}/silver/{table}"
            df = spark.read.format("delta").load(path)

            total = df.count()

            null_condition = F.lit(False)
            for key in keys:
                null_condition = null_condition | F.col(key).isNull()

            null_keys = df.filter(null_condition).count()

            duplicates = (
                df.groupBy(*keys)
                .count()
                .filter(F.col("count") > 1)
                .count()
            )

            print(f"\n========== {table.upper()} ==========")
            df.printSchema()

            print("TOTAL_ROWS:", total)
            print("BUSINESS_KEYS:", keys)
            print("NULL_KEY_ROWS:", null_keys)
            print("DUPLICATE_KEY_GROUPS:", duplicates)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
