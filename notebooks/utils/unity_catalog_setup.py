# Databricks notebook source
# MAGIC %md
# MAGIC # Unity Catalog Setup
# MAGIC
# MAGIC One-time admin setup for the `adherence_{env}` catalog.
# MAGIC
# MAGIC **Run as:** Databricks account admin or metastore admin
# MAGIC **Idempotent:** Yes — all statements use `IF NOT EXISTS`
# MAGIC
# MAGIC **Creates:**
# MAGIC - Catalog `adherence_{env}`
# MAGIC - Schemas: `bronze`, `silver`, `gold`, `ml`
# MAGIC - Grants for the `data_engineers` and `data_scientists` groups

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters

# COMMAND ----------

dbutils.widgets.text("env",              "dev",                                  "Environment (dev | prod)")
dbutils.widgets.text("storage_account", "<YOUR_DEV_STORAGE_ACCOUNT>",           "ADLS Gen2 storage account name")
dbutils.widgets.text("catalog",         "<YOUR_DEV_CATALOG_NAME>",   "Catalog name")

env             = dbutils.widgets.get("env")
storage_account = dbutils.widgets.get("storage_account")
CATALOG         = dbutils.widgets.get("catalog")

CATALOG_LOCATION = f"abfss://unity-catalog@{storage_account}.dfs.core.windows.net/{CATALOG}"

print(f"Catalog:          {CATALOG}")
print(f"Managed location: {CATALOG_LOCATION}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 — Create catalog
# MAGIC
# MAGIC **Prerequisites:** A Unity Catalog metastore must be attached to this workspace.
# MAGIC If your account does not have a storage root configured, create the catalog via
# MAGIC the UI first (Catalog explorer → **+** → Add a catalog → name it `adherence_dev`)
# MAGIC and then run cells 2–4 only.

# COMMAND ----------

try:
    spark.sql(f"""
        CREATE CATALOG IF NOT EXISTS {CATALOG}
        MANAGED LOCATION '{CATALOG_LOCATION}'
        COMMENT 'Patient adherence platform — {env} environment'
    """)
    print(f"Catalog '{CATALOG}' created via SQL.")
except Exception as e:
    # INVALID_STATE means no storage credential / external location is registered yet.
    # Create the catalog via Catalog Explorer in the UI, then re-run from cell 2.
    print(f"CREATE CATALOG failed — create '{CATALOG}' via the UI then continue:\n  {e}")

spark.sql(f"USE CATALOG {CATALOG}")
print(f"Using catalog '{CATALOG}'.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 — Create schemas

# COMMAND ----------

schemas = {
    "bronze": "Raw, append-only events landed from Kafka / Event Hubs. Never modified after write.",
    "silver": "Deduplicated, watermarked, quality-checked, and dimension-enriched records.",
    "gold":   "Analytics-ready PDC scores, risk segments, and feature tables for reporting and ML.",
    "ml":     "MLflow-registered models and experiment artifacts managed via Unity Catalog.",
}

for schema, comment in schemas.items():
    spark.sql(f"""
        CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}
        COMMENT '{comment}'
    """)
    print(f"  Schema '{CATALOG}.{schema}' ready.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 — Grant permissions
# MAGIC
# MAGIC Adjust group names to match your account's groups.
# MAGIC Skip this cell if you manage grants through a separate SCIM / IaC process.

# COMMAND ----------

# data_engineers: full read/write on bronze and silver; read on gold and ml
engineer_grants = [
    f"GRANT USE CATALOG ON CATALOG {CATALOG} TO `data_engineers`",
    f"GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON SCHEMA {CATALOG}.bronze TO `data_engineers`",
    f"GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON SCHEMA {CATALOG}.silver TO `data_engineers`",
    f"GRANT USE SCHEMA, SELECT ON SCHEMA {CATALOG}.gold TO `data_engineers`",
    f"GRANT USE SCHEMA, SELECT ON SCHEMA {CATALOG}.ml   TO `data_engineers`",
]

# data_scientists: read on silver and gold; full access on ml for experiment tracking
scientist_grants = [
    f"GRANT USE CATALOG ON CATALOG {CATALOG} TO `data_scientists`",
    f"GRANT USE SCHEMA, SELECT ON SCHEMA {CATALOG}.silver TO `data_scientists`",
    f"GRANT USE SCHEMA, SELECT ON SCHEMA {CATALOG}.gold   TO `data_scientists`",
    f"GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON SCHEMA {CATALOG}.ml TO `data_scientists`",
]

for stmt in engineer_grants + scientist_grants:
    try:
        spark.sql(stmt)
    except Exception as e:
        # Groups may not exist yet in a fresh environment — warn but don't fail.
        print(f"  WARN: {e}")

print("Grants applied.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 — Verify

# COMMAND ----------

display(spark.sql(f"SHOW SCHEMAS IN {CATALOG}"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Expected output
# MAGIC
# MAGIC | schema_name |
# MAGIC |-------------|
# MAGIC | bronze      |
# MAGIC | silver      |
# MAGIC | gold        |
# MAGIC | ml          |
# MAGIC
# MAGIC Once this notebook completes, downstream notebooks (`01_pharmacy_refills_streaming.py`,
# MAGIC `02_fact_refills.py`, `03_patient_adherence_scores.py`, `04_train_adherence_risk_model.py`)
# MAGIC can write to their respective schemas using:
# MAGIC
# MAGIC ```python
# MAGIC CATALOG = f"adherence_{env}"   # e.g. adherence_dev
# MAGIC ```
