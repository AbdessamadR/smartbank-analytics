
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, lit

from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import RandomForestClassifier

from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.evaluation import MulticlassClassificationEvaluator


# 1. Initialisation Spark
spark = (
    SparkSession.builder
    .appName("SmartBank-ML-Training")
    .config("spark.jars.ivy", "/tmp/ivy")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# 2. Lecture du Lakehouse Delta
DATA_PATH = "/opt/spark/data/lakehouse/gold/ml_dataset"

df = spark.read.format("delta").load(DATA_PATH)

print("\n===== DATASET =====")
print("Nombre de transactions :", df.count())

# 3. Préparation des données
features = ["base_amt", "hour", "day_of_week", "month"]

df = df.select(
    *[col(c).cast("double") for c in features],
    col("label").cast("double")
).dropna()

# 4. Séparation entraînement / test
train, test = df.randomSplit([0.8, 0.2], seed=42)

# 5. Pondération des classes pour gérer le déséquilibre
counts = {
    row["label"]: row["count"]
    for row in train.groupBy("label").count().collect()
}

total = sum(counts.values())

if 0.0 not in counts or 1.0 not in counts:
    raise ValueError("Une classe est absente du jeu d'entraînement.")

weight_0 = total / (2.0 * counts[0.0])
weight_1 = total / (2.0 * counts[1.0])

train = train.withColumn(
    "class_weight",
    when(col("label") == 1.0, lit(weight_1))
    .otherwise(lit(weight_0))
)

print("\n===== REPARTITION =====")
print("Train :", train.count())
print("Test :", test.count())
print("Poids classe 0 :", weight_0)
print("Poids classe 1 :", weight_1)

# 6. Transformation des variables
assembler = VectorAssembler(
    inputCols=features,
    outputCol="features"
)

# 7. Modèle Random Forest
rf = RandomForestClassifier(
    labelCol="label",
    featuresCol="features",
    weightCol="class_weight",
    numTrees=100,
    maxDepth=8,
    seed=42
)

pipeline = Pipeline(stages=[assembler, rf])

# 8. Entraînement
print("\n===== ENTRAINEMENT =====")

model = pipeline.fit(train)

print("Entraînement terminé !")

# 9. Prédictions
predictions = model.transform(test)

print("\n===== MATRICE DE CONFUSION =====")

predictions.groupBy("label", "prediction").count().orderBy(
    "label", "prediction"
).show()

# 10. Évaluation
pr_evaluator = BinaryClassificationEvaluator(
    labelCol="label",
    rawPredictionCol="rawPrediction",
    metricName="areaUnderPR"
)

precision_evaluator = MulticlassClassificationEvaluator(
    labelCol="label",
    predictionCol="prediction",
    metricName="precisionByLabel",
    metricLabel=1.0
)

recall_evaluator = MulticlassClassificationEvaluator(
    labelCol="label",
    predictionCol="prediction",
    metricName="recallByLabel",
    metricLabel=1.0
)

f1_evaluator = MulticlassClassificationEvaluator(
    labelCol="label",
    predictionCol="prediction",
    metricName="fMeasureByLabel",
    metricLabel=1.0
)

print("\n===== RESULTATS =====")
print("PR-AUC :", pr_evaluator.evaluate(predictions))
print("Precision classe 1 :", precision_evaluator.evaluate(predictions))
print("Recall classe 1 :", recall_evaluator.evaluate(predictions))
print("F1-score classe 1 :", f1_evaluator.evaluate(predictions))

# 11. Sauvegarde du modèle
MODEL_PATH = "/opt/spark/work-dir/src/ml/random_forest_model"

model.write().overwrite().save(MODEL_PATH)

print("\nModèle sauvegardé :", MODEL_PATH)

spark.stop()
