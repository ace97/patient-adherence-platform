# Databricks notebook source
# MAGIC %md
# MAGIC # Gold - Patient Adherence Scores (PDC)
# MAGIC
# MAGIC Computes Proportion of Days Covered (PDC) over a rolling 90-day window
# MAGIC for each patient/therapy-area combination. PDC is the industry-standard
# MAGIC measure of medication adherence and is the headline metric on the
# MAGIC executive dashboards.
# MAGIC
# MAGIC PDC = (days covered by Rx in window) / (total days in window)
# MAGIC
# MAGIC A PDC >= 0.80 is considered adherent.

# COMMAND ----------

dbutils.widgets.text("env", "dev", "Environment")
dbutils.widgets.text("window_days", "90", "Rolling Window (days)")
env = dbutils.widgets.get("env")
window_days = int(dbutils.widgets.get("window_days"))

dbutils.widgets.text("catalog", f"adherence_{env}", "Catalog name")
CATALOG       = dbutils.widgets.get("catalog")
SILVER_FACT    = f"{CATALOG}.silver.fact_refills"
GOLD_TABLE     = f"{CATALOG}.gold.patient_adherence_scores"
FEATURES_TABLE = f"{CATALOG}.gold.patient_features_60d"

# COMMAND ----------

from pyspark.sql import functions as F, Window

refills = spark.read.table(SILVER_FACT)

# For each refill, compute the day range it covers.
covered = (
    refills
    .withColumn("coverage_start", F.col("event_ts").cast("date"))
    .withColumn("coverage_end",   F.expr("date_add(coverage_start, days_supply)"))
)

# Limit to the last `window_days`. In production this is parameterized off
# the watermark / a "scoring as of" date passed in by the orchestrator.
as_of = F.current_date()
window_start = F.date_sub(as_of, window_days)

windowed = covered.filter(F.col("coverage_start") >= window_start)

# PDC: count distinct days within the window that are covered by at least one Rx.
exploded = (
    windowed
    .withColumn("covered_day", F.explode(F.sequence("coverage_start", "coverage_end")))
    .filter((F.col("covered_day") >= window_start) & (F.col("covered_day") <= as_of))
    .select("patient_id", "therapy_area", "patient_age_band", "patient_gender", "covered_day")
    .dropDuplicates(["patient_id", "therapy_area", "covered_day"])
)

scored = (
    exploded
    .groupBy("patient_id", "therapy_area", "patient_age_band", "patient_gender")
    .agg(
        F.countDistinct("covered_day").alias("days_covered"),
        F.lit(window_days).alias("window_days"),
    )
    .withColumn("pdc", F.round(F.col("days_covered") / F.col("window_days"), 4))
    .withColumn("is_adherent", F.col("pdc") >= 0.80)
    .withColumn("risk_segment",
        F.when(F.col("pdc") >= 0.80, F.lit("adherent"))
         .when(F.col("pdc") >= 0.60, F.lit("at_risk"))
         .otherwise(F.lit("non_adherent"))
    )
    .withColumn("scored_at", F.current_timestamp())
    .withColumn("as_of_date", as_of)
)

# Merge into Gold (slowly-changing snapshot keyed on patient + therapy area + as_of_date).
from delta.tables import DeltaTable

if not spark.catalog.tableExists(GOLD_TABLE):
    scored.write.format("delta").partitionBy("as_of_date").saveAsTable(GOLD_TABLE)
else:
    target = DeltaTable.forName(spark, GOLD_TABLE)
    (
        target.alias("t")
        .merge(
            scored.alias("s"),
            "t.patient_id = s.patient_id AND t.therapy_area = s.therapy_area AND t.as_of_date = s.as_of_date"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

print(f"PDC scoring complete for window={window_days} days, table={GOLD_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Patient Feature Table (60-day window for ML training)

# COMMAND ----------

feature_window_start = F.date_sub(as_of, 60)

features_60d = (
    refills
    .filter(F.col("event_ts").cast("date") >= feature_window_start)
    .groupBy("patient_id", "therapy_area", "patient_age_band", "patient_gender", "insurance_plan")
    .agg(
        F.count("event_id").alias("refills_60d"),
        F.round(F.avg("copay_usd"), 2).alias("avg_copay_usd"),
        F.datediff(as_of, F.max(F.col("event_ts").cast("date"))).alias("days_since_last_refill"),
    )
    .withColumn("missed_dose_count_60d", F.lit(0))
    .withColumn("app_logins_60d",        F.lit(0))
    .withColumn("hcp_touches_60d",       F.lit(0))
    .withColumn("feature_date",          as_of)
)

if not spark.catalog.tableExists(FEATURES_TABLE):
    features_60d.write.format("delta").partitionBy("feature_date").saveAsTable(FEATURES_TABLE)
else:
    target = DeltaTable.forName(spark, FEATURES_TABLE)
    (
        target.alias("t")
        .merge(
            features_60d.alias("s"),
            "t.patient_id = s.patient_id AND t.therapy_area = s.therapy_area AND t.feature_date = s.feature_date"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

print(f"Feature table written: {FEATURES_TABLE}")
