
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window
from pyspark.storagelevel import StorageLevel
from delta.tables import DeltaTable


BASE = "/opt/spark/data/lakehouse"

BRONZE_PATH = f"{BASE}/bronze/streaming_transactions"
ACCOUNTS_PATH = f"{BASE}/silver/accounts"

SILVER_PATH = f"{BASE}/silver_streaming/transactions"
QUARANTINE_PATH = f"{BASE}/quarantine_streaming/transactions"

# Nouveau checkpoint : le v1 reste intact.
CHECKPOINT_PATH = (
    f"{BASE}/checkpoints/silver_streaming_transactions_v2"
)


def align_to_target(spark, dataframe, path):
    """Aligne les colonnes et types sur le schéma Delta existant."""

    target_schema = (
        spark.read.format("delta")
        .load(path)
        .schema
    )

    expressions = []

    for field in target_schema.fields:
        name = field.name

        if name in dataframe.columns:
            expression = F.col(name).cast(field.dataType)
        else:
            expression = F.lit(None).cast(field.dataType)

        expressions.append(expression.alias(name))

    return dataframe.select(*expressions)


def merge_insert_only(spark, dataframe, path, condition):
    """Insère uniquement les clés absentes, sans écraser l'historique."""

    if dataframe.limit(1).count() == 0:
        return

    if not DeltaTable.isDeltaTable(spark, path):
        raise RuntimeError(
            f"Table Delta absente : {path}. "
            "Création automatique interdite pour protéger les données."
        )

    aligned = align_to_target(spark, dataframe, path)

    target_schema = (
        spark.read.format("delta")
        .load(path)
        .schema
    )

    insert_values = {
        field.name: F.col(f"source.`{field.name}`")
        for field in target_schema.fields
    }

    target = DeltaTable.forPath(spark, path)

    (
        target.alias("target")
        .merge(aligned.alias("source"), condition)
        .whenNotMatchedInsert(values=insert_values)
        .execute()
    )


def process_batch(batch_df, batch_id, spark):

    if batch_df.limit(1).count() == 0:
        print(f"BATCH {batch_id}: EMPTY")
        return

    batch_df = batch_df.persist(StorageLevel.MEMORY_AND_DISK)

    try:
        raw_count = batch_df.count()

        typed = (
            batch_df
            .withColumn("tx_type", F.trim(F.col("tx_type")))
            .withColumn(
                "_processed_at",
                F.current_timestamp()
            )
            .withColumn(
                "_ingestion_id",
                F.lit(f"silver-streaming-batch-{batch_id}")
            )
        )

        accounts = (
            spark.read.format("delta")
            .load(ACCOUNTS_PATH)
            .select(
                F.col("acct_id").cast("long").alias("ref_acct_id")
            )
            .filter(F.col("ref_acct_id").isNotNull())
            .distinct()
        )

        joined = (
            typed.alias("t")
            .join(
                accounts.alias("orig"),
                F.col("t.orig_acct") == F.col("orig.ref_acct_id"),
                "left"
            )
            .join(
                accounts.alias("bene"),
                F.col("t.bene_acct") == F.col("bene.ref_acct_id"),
                "left"
            )
            .select(
                *[F.col(f"t.`{c}`") for c in typed.columns],
                F.col("orig.ref_acct_id").isNotNull().alias("_orig_exists"),
                F.col("bene.ref_acct_id").isNotNull().alias("_bene_exists")
            )
        )

        reasons = F.concat_ws(
            "|",
            F.when(
                F.col("tran_id").isNull(),
                F.lit("INVALID_TRAN_ID")
            ),
            F.when(
                F.col("orig_acct").isNull(),
                F.lit("INVALID_ORIG_ACCT")
            ),
            F.when(
                F.col("bene_acct").isNull(),
                F.lit("INVALID_BENE_ACCT")
            ),
            F.when(
                F.col("tx_type").isNull() |
                (F.col("tx_type") == ""),
                F.lit("INVALID_TX_TYPE")
            ),
            F.when(
                F.col("base_amt").isNull(),
                F.lit("INVALID_BASE_AMOUNT")
            ),
            F.when(
                F.col("base_amt") < 0,
                F.lit("NEGATIVE_BASE_AMOUNT")
            ),
            F.when(
                F.col("tran_timestamp").isNull(),
                F.lit("INVALID_TIMESTAMP")
            ),
            F.when(
                F.col("is_sar").isNull(),
                F.lit("INVALID_IS_SAR")
            ),
            F.when(
                F.col("alert_id").isNull(),
                F.lit("INVALID_ALERT_ID")
            ),
            F.when(
                ~F.col("_orig_exists"),
                F.lit("UNKNOWN_ORIG_ACCT")
            ),
            F.when(
                ~F.col("_bene_exists"),
                F.lit("UNKNOWN_BENE_ACCT")
            )
        )

        checked = joined.withColumn(
            "_rejection_reason",
            reasons
        )

        invalid = checked.filter(
            F.length(F.col("_rejection_reason")) > 0
        )

        valid = checked.filter(
            F.length(F.col("_rejection_reason")) == 0
        )

        invalid_count = invalid.count()
        valid_count = valid.count()

        if raw_count != invalid_count + valid_count:
            raise RuntimeError(
                f"Batch {batch_id}: reconciliation failed"
            )

        # Quarantine : conserve le schéma historique.
        quarantine = (
            invalid
            .drop("_orig_exists", "_bene_exists")
            .withColumn(
                "_source_table",
                F.lit("transactions")
            )
            .withColumn(
                "_rejected_at",
                F.current_timestamp()
            )
        )

        merge_insert_only(
            spark,
            quarantine,
            QUARANTINE_PATH,
            "target.tran_id = source.tran_id"
        )

        # Déduplication interne au micro-batch.
        window = (
            Window.partitionBy("tran_id")
            .orderBy(
                F.col("_ingested_at").desc_nulls_last(),
                F.col("_kafka_batch_id").desc()
            )
        )

        deduplicated = (
            valid
            .withColumn("_rn", F.row_number().over(window))
            .filter(F.col("_rn") == 1)
            .drop(
                "_rn",
                "_orig_exists",
                "_bene_exists",
                "_rejection_reason",
                "_kafka_batch_id"
            )
        )

        unique_count = deduplicated.count()
        duplicate_count = valid_count - unique_count

        # Les anciennes colonnes Kafka absentes de Bronze
        # seront ajoutées avec NULL par align_to_target.
        merge_insert_only(
            spark,
            deduplicated,
            SILVER_PATH,
            "target.tran_id = source.tran_id"
        )

        print(
            f"\n========== SILVER STREAMING BATCH {batch_id} =========="
        )
        print("SOURCE_RECORDS:", raw_count)
        print("VALID_RECORDS:", valid_count)
        print("DEDUPLICATED_RECORDS:", duplicate_count)
        print("UNIQUE_RECORDS:", unique_count)
        print("QUARANTINED_RECORDS:", invalid_count)
        print(
            "RECONCILIATION_SUCCESS:",
            raw_count == valid_count + invalid_count
        )

    finally:
        batch_df.unpersist()


def main():

    spark = (
        SparkSession.builder
        .appName("SmartBank-Silver-Streaming")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        print("Starting Silver Structured Streaming...")
        print("Bronze source:", BRONZE_PATH)
        print("Silver target:", SILVER_PATH)
        print("Checkpoint:", CHECKPOINT_PATH)

        if not DeltaTable.isDeltaTable(spark, SILVER_PATH):
            raise RuntimeError("Silver Delta table not found")

        if not DeltaTable.isDeltaTable(spark, QUARANTINE_PATH):
            raise RuntimeError("Quarantine Delta table not found")

        bronze_stream = (
            spark.readStream
            .format("delta")
            .option("maxFilesPerTrigger", 1)
            .load(BRONZE_PATH)
        )

        query = (
            bronze_stream.writeStream
            .foreachBatch(
                lambda dataframe, batch_id:
                    process_batch(dataframe, batch_id, spark)
            )
            .option("checkpointLocation", CHECKPOINT_PATH)
            .trigger(availableNow=True)
            .start()
        )

        query.awaitTermination()

        silver_count = (
            spark.read.format("delta")
            .load(SILVER_PATH)
            .count()
        )

        quarantine_count = (
            spark.read.format("delta")
            .load(QUARANTINE_PATH)
            .count()
        )

        print("\n========== SILVER STREAMING SUMMARY ==========")
        print("TOTAL_SILVER_ROWS:", silver_count)
        print("TOTAL_QUARANTINED_ROWS:", quarantine_count)
        print("SILVER_STREAMING_SUCCESS: True")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
