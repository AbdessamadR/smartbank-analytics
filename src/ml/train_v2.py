
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    lit,
    when,
    monotonically_increasing_id,
    sum as spark_sum
)
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array

# ==========================================
# 1. INITIALISATION SPARK
# ==========================================

spark = (
    SparkSession.builder
    .appName("SmartBank-RandomForest-V2")
    .config("spark.jars.ivy", "/tmp/ivy")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

PATH = "/opt/spark/data/lakehouse/gold/ml_dataset_v2"

# ==========================================
# 2. CHARGEMENT DU DATASET DELTA
# ==========================================

print("Chargement du dataset Delta...")

df = spark.read.format("delta").load(PATH)

features = [
    "base_amt",
    "day_of_week",
    "month",
    "previous_tx_count",
    "previous_avg_amount",
    "previous_total_amount",
    "previous_max_amount"
]

df = df.select(*features, "label")

df = df.withColumn(
    "_row_id",
    monotonically_increasing_id()
)

# ==========================================
# 3. SEPARATION STRATIFIEE 80/20
# ==========================================

print("Séparation stratifiée...")

train = df.stat.sampleBy(
    "label",
    fractions={0: 0.8, 1: 0.8},
    seed=42
)

test = df.join(
    train.select("_row_id"),
    on="_row_id",
    how="left_anti"
)

print("Transactions train :", train.count())
print("Transactions test :", test.count())

print("Répartition train :")
train.groupBy("label").count().show()

print("Répartition test :")
test.groupBy("label").count().show()

# ==========================================
# 4. PONDERATION DES CLASSES
# ==========================================

counts = {
    row["label"]: row["count"]
    for row in train.groupBy("label").count().collect()
}

n0 = counts.get(0, 0)
n1 = counts.get(1, 0)

if n0 == 0 or n1 == 0:
    raise ValueError("Une classe est absente du train.")

total = n0 + n1

weight_0 = total / (2.0 * n0)
weight_1 = total / (2.0 * n1)

train = train.withColumn(
    "class_weight",
    when(col("label") == 1, lit(weight_1))
    .otherwise(lit(weight_0))
)

print("Poids classe 0 :", weight_0)
print("Poids classe 1 :", weight_1)

# ==========================================
# 5. PREPARATION DES FEATURES
# ==========================================

assembler = VectorAssembler(
    inputCols=features,
    outputCol="features"
)

rf = RandomForestClassifier(
    labelCol="label",
    featuresCol="features",
    weightCol="class_weight",
    numTrees=150,
    maxDepth=8,
    seed=42
)

pipeline = Pipeline(stages=[assembler, rf])

# ==========================================
# 6. ENTRAINEMENT
# ==========================================

print("\nEntraînement Random Forest...")

model = pipeline.fit(train)

print("Entraînement terminé.")

# ==========================================
# 7. PREDICTIONS ET PR-AUC
# ==========================================

print("\nCalcul des prédictions...")

predictions = model.transform(test)

evaluator = BinaryClassificationEvaluator(
    labelCol="label",
    rawPredictionCol="rawPrediction",
    metricName="areaUnderPR"
)

pr_auc = evaluator.evaluate(predictions)

print("\nPR-AUC :", pr_auc)

# Conversion du vecteur MLlib en tableau
predictions = predictions.withColumn(
    "probability_1",
    vector_to_array(col("probability"))[1]
)

# ==========================================
# 8. EVALUATION DES SEUILS
# ==========================================

print("\nÉvaluation des seuils :")

thresholds = [
    0.01,
    0.02,
    0.05,
    0.10,
    0.20,
    0.30,
    0.50
]

for threshold in thresholds:

    evaluated = predictions.withColumn(
        "prediction_custom",
        when(
            col("probability_1") >= threshold,
            1
        ).otherwise(0)
    )

    result = evaluated.agg(
        spark_sum(
            (
                (col("label") == 1) &
                (col("prediction_custom") == 1)
            ).cast("int")
        ).alias("tp"),

        spark_sum(
            (
                (col("label") == 0) &
                (col("prediction_custom") == 1)
            ).cast("int")
        ).alias("fp"),

        spark_sum(
            (
                (col("label") == 1) &
                (col("prediction_custom") == 0)
            ).cast("int")
        ).alias("fn")
    ).first()

    tp = result["tp"] or 0
    fp = result["fp"] or 0
    fn = result["fn"] or 0

    precision = (
        tp / (tp + fp)
        if tp + fp > 0 else 0
    )

    recall = (
        tp / (tp + fn)
        if tp + fn > 0 else 0
    )

    f1 = (
        2 * precision * recall / (precision + recall)
        if precision + recall > 0 else 0
    )

    print(
        f"Seuil={threshold:.2f} | "
        f"TP={tp} | "
        f"FP={fp} | "
        f"FN={fn} | "
        f"Precision={precision:.4f} | "
        f"Recall={recall:.4f} | "
        f"F1={f1:.4f}"
    )

# ==========================================
# 9. IMPORTANCE DES VARIABLES
# ==========================================

print("\nImportance des variables :")

rf_model = model.stages[-1]

for name, importance in sorted(
    zip(features, rf_model.featureImportances.toArray()),
    key=lambda x: x[1],
    reverse=True
):
    print(f"{name}: {importance:.4f}")

# ==========================================
# 10. SAUVEGARDE DU MODELE
# ==========================================

model_path = (
    "/opt/spark/work-dir/src/ml/random_forest_v2"
)

model.write().overwrite().save(model_path)

print("\nModèle sauvegardé :", model_path)

print("\nENTRAINEMENT ET EVALUATION TERMINES.")

spark.stop()
