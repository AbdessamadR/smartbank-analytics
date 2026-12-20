
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
)
from delta.tables import DeltaTable


KAFKA_BOOTSTRAP_SERVERS = "kafka:19092"
KAFKA_TOPIC = "bank.transactions"

LAKEHOUSE = "/opt/spark/data/lakehouse"
OUTPUT_PATH = f"{LAKEHOUSE}/bronze/streaming_transactions"
CHECKPOINT_PATH = (
    f"{LAKEHOUSE}/checkpoints/kafka_transactions_v2"
)

MAX_OFFSETS_PER_TRIGGER = 1000

SCHEMA = StructType([
    StructField("tran_id", StringType(), True),
    StructField("orig_acct", StringType(), True),
    StructField("bene_acct", StringType(), True),
    StructField("tx_type", StringType(), True),
    StructField("base_amt", StringType(), True),
    StructField("tran_timestamp", StringType(), True),
    StructField("is_sar", StringType(), True),
    StructField("alert_id", StringType(), True),
])


def create_spark_session():
    return (
        SparkSession.builder
        .appName("SmartBank-Kafka-Streaming")
        .getOrCreate()
    )


def process_batch(batch_df, batch_id):

    if batch_df.isEmpty():
        print(f"Batch {batch_id}: empty")
        return

    spark = batch_df.sparkSession

    # Conserver les données originales et les métadonnées Kafka.
    parsed = (
        batch_df
        .select(
            F.col("key").cast("string").alias("kafka_key"),
            F.col("value").cast("string").alias("raw_payload"),
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.from_json(
                F.col("value").cast("string"),
                SCHEMA
            ).alias("data")
        )
        .select(
            "kafka_key",
            "raw_payload",
            "kafka_topic",
            "kafka_partition",
            "kafka_offset",
            "kafka_timestamp",
            "data.*"
        )
        .withColumn("tran_id", F.col("tran_id").cast("long"))
        .withColumn("orig_acct", F.col("orig_acct").cast("long"))
        .withColumn("bene_acct", F.col("bene_acct").cast("long"))
        .withColumn("base_amt", F.col("base_amt").cast("double"))
        .withColumn("alert_id", F.col("alert_id").cast("long"))
        .withColumn(
            "tran_timestamp",
            F.to_timestamp(
                "tran_timestamp",
                "yyyy-MM-dd'T'HH:mm:ssX"
            )
        )
        .withColumn(
            "is_sar",
            F.when(
                F.lower(F.trim(F.col("is_sar"))).isin(
                    "true", "1", "yes"
                ),
                F.lit(True)
            ).when(
                F.lower(F.trim(F.col("is_sar"))).isin(
                    "false", "0", "no"
                ),
                F.lit(False)
            ).otherwise(F.lit(None).cast("boolean"))
        )
        .withColumn("_kafka_batch_id", F.lit(batch_id))
        .withColumn("_ingested_at", F.current_timestamp())
    )

    # Vérifier la table Bronze.
    if not DeltaTable.isDeltaTable(spark, OUTPUT_PATH):
        (
            parsed.write
            .format("delta")
            .mode("errorifexists")
            .save(OUTPUT_PATH)
        )
    else:
        # Évolution du schéma lors du MERGE.
        delta_table = DeltaTable.forPath(spark, OUTPUT_PATH)

        (
            delta_table.alias("target")
            .merge(
                parsed.alias("source"),
                """
                target.kafka_topic = source.kafka_topic
                AND target.kafka_partition = source.kafka_partition
                AND target.kafka_offset = source.kafka_offset
                """
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

    print(
        f"Batch {batch_id}: "
        f"{parsed.count()} Kafka messages processed"
    )


def main():

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        # Vérification de l'évolution du schéma Delta.
        spark.conf.set(
            "spark.databricks.delta.schema.autoMerge.enabled",
            "true"
        )

        kafka_df = (
            spark.readStream
            .format("kafka")
            .option(
                "kafka.bootstrap.servers",
                KAFKA_BOOTSTRAP_SERVERS
            )
            .option("subscribe", KAFKA_TOPIC)
            .option("startingOffsets", "earliest")
            .option(
                "maxOffsetsPerTrigger",
                MAX_OFFSETS_PER_TRIGGER
            )
            .load()
        )

        query = (
            kafka_df.writeStream
            .foreachBatch(process_batch)
            .option(
                "checkpointLocation",
                CHECKPOINT_PATH
            )
            .trigger(processingTime="10 seconds")
            .start()
        )

        print("SmartBank Kafka Streaming started.")
        print(f"Topic: {KAFKA_TOPIC}")
        print(f"Delta destination: {OUTPUT_PATH}")

        query.awaitTermination()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
