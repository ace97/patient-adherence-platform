# Databricks notebook source
# MAGIC %md
# MAGIC # Dev Seed — Dimension Tables
# MAGIC
# MAGIC Creates `dim_patient` and `dim_drug` with the correct schema if they do not
# MAGIC already exist. In production these are populated by ADF; this notebook exists
# MAGIC only to unblock the Silver task in dev/CI before ADF has run.
# MAGIC
# MAGIC **Idempotent:** Yes — uses CREATE TABLE IF NOT EXISTS.

# COMMAND ----------

dbutils.widgets.text("env",     "dev",                                "Environment")
dbutils.widgets.text("catalog", "<YOUR_DEV_CATALOG_NAME>", "Catalog name")

CATALOG = dbutils.widgets.get("catalog")

DIM_PATIENT = f"{CATALOG}.silver.dim_patient"
DIM_DRUG    = f"{CATALOG}.silver.dim_drug"

print(f"Seeding dimensions in catalog: {CATALOG}")

# COMMAND ----------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {DIM_PATIENT} (
        patient_id          STRING  NOT NULL,
        is_current          BOOLEAN NOT NULL,
        age_band            STRING,
        gender              STRING,
        state               STRING,
        effective_start_ts  TIMESTAMP,
        effective_end_ts    TIMESTAMP
    )
    USING DELTA
    COMMENT 'SCD-2 patient dimension — batch-loaded by ADF, seeded empty for dev'
""")
print(f"  {DIM_PATIENT} ready.")

# COMMAND ----------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {DIM_DRUG} (
        ndc             STRING  NOT NULL,
        drug_name       STRING,
        therapy_area    STRING,
        is_specialty    BOOLEAN,
        manufacturer    STRING
    )
    USING DELTA
    COMMENT 'Drug/NDC reference dimension — batch-loaded by ADF, seeded empty for dev'
""")
print(f"  {DIM_DRUG} ready.")

# COMMAND ----------

print("Dimension tables seeded. Silver will left-join against them (nulls expected until ADF loads real data).")
