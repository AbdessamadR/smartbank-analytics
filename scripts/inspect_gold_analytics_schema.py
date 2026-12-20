
from pyspark.sql import SparkSession

BASE = "/opt/spark/data/lakehouse/gold"

TABLES = [
    "agg_daily_transactions",
    "agg_alert_analysis",
    "agg_account_activity",
]

spark = SparkSession.builder.appName(
    "InspectGoldAnalyticsSchema"
).getOrCreate()

try:
    for table in TABLES:
        print(f"\n========== {table} ==========")
        df = spark.read.format("delta").load(f"{BASE}/{table}")
        print("ROWS:", df.count())
        print("COLUMNS:", df.columns)
        df.printSchema()
finally:
    spark.stop()
