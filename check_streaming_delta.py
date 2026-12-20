from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("CheckStreamingDelta").getOrCreate()

path = "/opt/spark/data/lakehouse/bronze/streaming_transactions"

df = spark.read.format("delta").load(path)

print("TOTAL_ROWS:", df.count())
print("DISTINCT_TRANSACTIONS:", df.select("tran_id").distinct().count())

df.show(5, truncate=False)

spark.stop()