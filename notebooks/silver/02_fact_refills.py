# Databricks notebook source
# MAGIC %md
# MAGIC # Silver - Pharmacy Refills (Cleansed + Conformed)
# MAGIC
# MAGIC Reads from Bronze, applies:
# MAGIC   - Deduplication on `event_id`
# MAGIC   - Watermarking (15 min) for late-arriving events
# MAGIC   - Joins to dim_patient (SCD-2) and dim_drug
# MAGIC   - Data-quality expectations
# MAGIC
# MAGIC **Inputs:**  `adherence.bronze.pharmacy_refills`
# MAGIC **Outputs:** `adherence.silver.fact_refills`

# COMMAND ----------

dbutils.widgets.text("env", "dev", "Environment")
env = dbutils.widgets.get("env")

dbutils.widgets.text("catalog", f"adherence_{env}", "Catalog name")
CATALOG       = dbutils.widgets.get("catalog")
BRONZE_TABLE  = f"{CATALOG}.bronze.pharmacy_refills"
SILVER_TABLE  = f"{CATALOG}.silver.fact_refills"
DIM_PATIENT   = f"{CATALOG}.silver.dim_patient"
DIM_DRUG      = f"{CATALOG}.silver.dim_drug"
CHECKPOINT    = f"abfss://checkpoints@adherence{env}.dfs.core.windows.net/silver/fact_refills"

# COMMAND ----------

from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable

bronze = (
    spark.readStream
    .format("delta")
    .option("ignoreChanges", "true")
    .table(BRONZE_TABLE)
    .withWatermark("event_ts", "15 minutes")
)

# Deduplicate. event_id is unique per event in the producer, but at-least-once
# delivery from Kafka means we can see duplicates here. Watermark + dropDuplicates
# bounds state size.
deduped = bronze.dropDuplicates(["event_id"])

# Look up patient and drug attributes from the conformed dimensions.
# Dimensions are batch-loaded by ADF; we read them as static DataFrames and
# broadcast for join performance.
dim_patient = spark.read.table(DIM_PATIENT).filter("is_current = true")
dim_drug    = spark.read.table(DIM_DRUG)

enriched = (
    deduped.alias("e")
    .join(F.broadcast(dim_patient).alias("p"), F.col("e.patient_id") == F.col("p.patient_id"), "left")
    .join(F.broadcast(dim_drug).alias("d"),    F.col("e.ndc") == F.col("d.ndc"), "left")
    .select(
        "e.event_id", "e.event_ts", "e.bronze_ingest_ts",
        "e.patient_id",
        F.col("p.age_band").alias("patient_age_band"),
        F.col("p.gender").alias("patient_gender"),
        F.col("p.state").alias("patient_state"),
        "e.ndc", "e.drug_name", "e.therapy_area",
        F.col("d.is_specialty").alias("drug_is_specialty"),
        "e.days_supply", "e.days_since_last_fill",
        "e.pharmacy_chain", "e.insurance_plan",
        "e.copay_usd", "e.is_new_rx",
        F.when(F.col("e.days_since_last_fill") > F.col("e.days_supply") + 7, F.lit("late_refill"))
         .when(F.col("e.is_new_rx"), F.lit("new_rx"))
         .otherwise(F.lit("on_time")).alias("refill_status"),
        F.current_timestamp().alias("silver_ts"),
        F.to_date("e.event_ts").alias("event_date"),
    )
)

# Data quality expectations. In Delta Live Tables this would be @expect_or_drop;
# in plain Structured Streaming we filter and log to a quarantine table.
quarantine = enriched.filter(
    F.col("patient_id").isNull() | F.col("ndc").isNull() | (F.col("days_supply") <= 0)
)

clean = enriched.filter(
    F.col("patient_id").isNotNull() & F.col("ndc").isNotNull() & (F.col("days_supply") > 0)
)

# Write the clean stream to the Silver fact table.
(
    clean.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT)
    .option("mergeSchema", "true")
    .partitionBy("event_date")
    .trigger(availableNow=True)
    .toTable(SILVER_TABLE)
).awaitTermination()
