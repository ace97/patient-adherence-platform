# Databricks notebook source
# MAGIC %md
# MAGIC # ML - Adherence Risk Model
# MAGIC
# MAGIC Trains a logistic regression to predict whether a patient will become
# MAGIC non-adherent (PDC < 0.60) in the next 30 days, based on features from
# MAGIC the past 60 days of refill + app + HCP engagement events.
# MAGIC
# MAGIC The model is logged to MLflow and registered to Unity Catalog. A separate
# MAGIC scoring job (or Model Serving endpoint) consumes the registered model.
# MAGIC
# MAGIC NOTE: Model sophistication is not the point here - the point is the MLOps
# MAGIC discipline: tracked experiments, versioned artifacts, governance.

# COMMAND ----------

dbutils.widgets.text("env", "dev", "Environment")
env = dbutils.widgets.get("env")

dbutils.widgets.text("catalog", f"adherence_{env}", "Catalog name")
CATALOG = dbutils.widgets.get("catalog")

# COMMAND ----------

import mlflow
import mlflow.spark
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.sql import functions as F

mlflow.set_registry_uri("databricks-uc")
mlflow.set_experiment(f"/adherence-risk-model-{env}")
MODEL_NAME = f"{CATALOG}.ml.adherence_risk_model"

# COMMAND ----------

# Build the training set from gold features. In a real implementation this would
# come from a feature store (Databricks Feature Engineering / Feature Store).
features = spark.read.table(f"{CATALOG}.gold.patient_features_60d")
labels   = spark.read.table(f"{CATALOG}.gold.patient_adherence_scores") \
                     .filter("as_of_date = current_date()") \
                     .select("patient_id", "therapy_area",
                             (F.col("pdc") < 0.60).cast("int").alias("label"))

training = features.join(labels, ["patient_id", "therapy_area"], "inner")

n_rows = training.count()
MIN_TRAINING_ROWS = 20
if n_rows < MIN_TRAINING_ROWS:
    print(f"Insufficient training data ({n_rows} rows, need {MIN_TRAINING_ROWS}). Skipping model training.")
    dbutils.notebook.exit(f"skipped: only {n_rows} training rows available")

train, test = training.randomSplit([0.8, 0.2], seed=42)

# COMMAND ----------

categorical = ["therapy_area", "patient_age_band", "patient_gender", "insurance_plan"]
numeric     = ["refills_60d", "missed_dose_count_60d", "app_logins_60d",
               "hcp_touches_60d", "avg_copay_usd", "days_since_last_refill"]

stages = []
for col in categorical:
    stages.append(StringIndexer(inputCol=col, outputCol=f"{col}_idx", handleInvalid="keep"))
    stages.append(OneHotEncoder(inputCol=f"{col}_idx", outputCol=f"{col}_ohe", dropLast=False))

assembler = VectorAssembler(
    inputCols=[f"{c}_ohe" for c in categorical] + numeric,
    outputCol="features",
    handleInvalid="skip",
)
lr = LogisticRegression(featuresCol="features", labelCol="label", maxIter=20, regParam=0.01)
pipeline = Pipeline(stages=stages + [assembler, lr])

# COMMAND ----------

with mlflow.start_run(run_name=f"adherence-risk-{env}") as run:
    model = pipeline.fit(train)
    preds = model.transform(test)

    auc  = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC").evaluate(preds)
    aupr = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderPR").evaluate(preds)

    mlflow.log_metric("auc",  auc)
    mlflow.log_metric("aupr", aupr)
    mlflow.log_param("reg_param", 0.01)
    mlflow.log_param("max_iter", 20)
    mlflow.log_param("training_rows", training.count())

    mlflow.spark.log_model(
        model, artifact_path="model",
        registered_model_name=MODEL_NAME,
    )
    print(f"Logged model. AUC={auc:.3f}, AUPR={aupr:.3f}")
