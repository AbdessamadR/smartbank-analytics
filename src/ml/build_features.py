
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, avg, sum, max as spark_max,
    dayofweek, month, coalesce, lit
)
from pyspark.sql.window import Window

# ==========================================
# 1. Initialisation Spark + Delta Lake
# ==========================================

spark = (
    SparkSession.builder
    .appName("SmartBank-ML-FeatureEngineering")
    .config("spark.jars.ivy", "/tmp/ivy")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

BASE_PATH = "/opt/spark/data/lakehouse"

# ==========================================
# 2. Chargement des transactions Silver
# ==========================================

print("Chargement des transactions...")

df = (
    spark.read.format("delta")
    .load(f"{BASE_PATH}/silver/transactions")
)

df = df.select(
    "tran_id",
    "orig_acct",
    "bene_acct",
    "base_amt",
    "tran_timestamp",
    "is_sar"
)

# Suppression des lignes incomplètes
df = df.dropna(
    subset=[
        "tran_id",
        "orig_acct",
        "base_amt",
        "tran_timestamp",
        "is_sar"
    ]
)

# ==========================================
# 3. Fenêtre historique
# ==========================================

# Uniquement les transactions précédentes
window_account = (
    Window
    .partitionBy("orig_acct")
    .orderBy(
        col("tran_timestamp").cast("long"),
        col("tran_id")
    )
    .rowsBetween(Window.unboundedPreceding, -1)
)

print("Calcul des variables historiques...")

df = (
    df
    .withColumn(
        "previous_tx_count",
        count(lit(1)).over(window_account)
    )
    .withColumn(
        "previous_avg_amount",
        avg("base_amt").over(window_account)
    )
    .withColumn(
        "previous_total_amount",
        sum("base_amt").over(window_account)
    )
    .withColumn(
        "previous_max_amount",
        spark_max("base_amt").over(window_account)
    )
)

# Les comptes sans historique commencent à zéro
df = (
    df
    .fillna(0, subset=[
        "previous_tx_count",
        "previous_avg_amount",
        "previous_total_amount",
        "previous_max_amount"
    ])
)

# ==========================================
# 4. Variables temporelles
# ==========================================

df = (
    df
    .withColumn("day_of_week", dayofweek("tran_timestamp"))
    .withColumn("month", month("tran_timestamp"))
)

# ==========================================
# 5. Dataset final ML
# ==========================================

ml_dataset = df.select(
    "base_amt",
    "day_of_week",
    "month",
    "previous_tx_count",
    "previous_avg_amount",
    "previous_total_amount",
    "previous_max_amount",
    col("is_sar").cast("integer").alias("label")
)

# ==========================================
# 6. Enregistrement Delta Gold
# ==========================================

output_path = f"{BASE_PATH}/gold/ml_dataset_v2"

print("Enregistrement du dataset Delta...")

(
    ml_dataset.write
    .format("delta")
    .mode("overwrite")
    .save(output_path)
)

# ==========================================
# 7. Vérification
# ==========================================

result = spark.read.format("delta").load(output_path)

print("\nDimensions :")
print("Nombre de transactions :", result.count())

print("\nRépartition des labels :")
result.groupBy("label").count().show()

print("\nAperçu du dataset :")
result.show(10, truncate=False)

print("\nDataset créé avec succès :", output_path)

spark.stop()
