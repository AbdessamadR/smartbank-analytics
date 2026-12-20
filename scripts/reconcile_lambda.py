
from pyspark.sql import SparkSession, functions as F

BASE = "/opt/spark/data/lakehouse"

BATCH_PATH = f"{BASE}/silver/transactions"
STREAM_PATH = f"{BASE}/silver_streaming/transactions"

spark = (
    SparkSession.builder
    .appName("SmartBankLambdaReconciliation")
    .getOrCreate()
)

try:
    batch = (
        spark.read.format("delta").load(BATCH_PATH)
        .select("tran_id", "base_amt")
    )

    streaming = (
        spark.read.format("delta").load(STREAM_PATH)
        .select("tran_id", "base_amt")
    )

    batch_ids = batch.select("tran_id").distinct()
    stream_ids = streaming.select("tran_id").distinct()

    batch_count = batch.count()
    stream_count = streaming.count()

    batch_duplicates = batch.count() - batch_ids.count()
    stream_duplicates = streaming.count() - stream_ids.count()

    common = batch_ids.join(stream_ids, "tran_id", "inner")
    stream_only = stream_ids.join(batch_ids, "tran_id", "left_anti")
    batch_only = batch_ids.join(stream_ids, "tran_id", "left_anti")

    common_count = common.count()
    stream_only_count = stream_only.count()
    batch_only_count = batch_only.count()

    amount_differences = (
        batch.alias("b")
        .join(streaming.alias("s"), "tran_id")
        .filter(
            ~F.col("b.base_amt").eqNullSafe(F.col("s.base_amt"))
        )
        .count()
    )

    print("\n========== LAMBDA RECONCILIATION ==========")
    print("BATCH_ROWS:", batch_count)
    print("STREAMING_ROWS:", stream_count)
    print("BATCH_DUPLICATES:", batch_duplicates)
    print("STREAMING_DUPLICATES:", stream_duplicates)
    print("COMMON_IDS:", common_count)
    print("STREAMING_ONLY_IDS:", stream_only_count)
    print("BATCH_ONLY_IDS:", batch_only_count)
    print("AMOUNT_DIFFERENCES:", amount_differences)

    success = (
        batch_duplicates == 0
        and stream_duplicates == 0
        and stream_only_count == 500
        and batch_only_count == 0
        and common_count == batch_ids.count()
        and amount_differences == 0
    )

    print("LAMBDA_RECONCILIATION_SUCCESS:", success)

finally:
    spark.stop()
