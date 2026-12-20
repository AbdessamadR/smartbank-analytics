
from pyspark.sql import SparkSession

BASE = "/opt/spark/data/lakehouse/gold"

FACTS = [
    "fact_transactions",
    "fact_alert_transactions",
    "fact_alert_accounts",
    "fact_sar_accounts",
]

spark = SparkSession.builder.appName("InspectGoldFactsSchema").getOrCreate()

try:
    for name in FACTS:
        path = f"{BASE}/{name}"
        print(f"\n========== {name} ==========")

        df = spark.read.format("delta").load(path)

        print("ROWS:", df.count())
        print("COLUMNS:", df.columns)
        df.printSchema()

    print("\nGOLD_FACTS_SCHEMA_INSPECTION_SUCCESS")

finally:
    spark.stop()
