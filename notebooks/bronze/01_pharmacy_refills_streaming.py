# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze - Pharmacy Refills Streaming Ingestion
# MAGIC
# MAGIC Reads the `pharmacy.refills` topic from Kafka / Event Hubs and lands events
# MAGIC into the Bronze Delta table with minimal transformation. Schema enforcement
# MAGIC is intentionally lenient so we never lose source data.
# MAGIC
# MAGIC **Inputs:**  Kafka topic `pharmacy.refills`
# MAGIC **Outputs:** `adherence.bronze.pharmacy_refills`  (Delta, append-only)
# MAGIC
# MAGIC **Trigger:** Continuous (production) | AvailableNow (dev/CI)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters

# COMMAND ----------

dbutils.widgets.text("env",             "dev",           "Environment")
dbutils.widgets.text("kafka_bootstrap", "kafka:29092",   "Kafka Bootstrap Servers")
dbutils.widgets.text("trigger_mode",    "availableNow",  "Trigger Mode (availableNow|continuous)")

env            = dbutils.widgets.get("env")
kafka_bootstrap = dbutils.widgets.get("kafka_bootstrap")
trigger_mode   = dbutils.widgets.get("trigger_mode")

dbutils.widgets.text("catalog", f"adherence_{env}", "Catalog name")
CATALOG = dbutils.widgets.get("catalog")
BRONZE_TABLE = f"{CATALOG}.bronze.pharmacy_refills"
CHECKPOINT = f"abfss://checkpoints@adherence{env}.dfs.core.windows.net/bronze/pharmacy_refills"

print(f"Writing to: {BRONZE_TABLE}")
print(f"Checkpoint:  {CHECKPOINT}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read the Kafka stream

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, BooleanType, TimestampType

# We define the JSON schema explicitly instead of inferring. This is the contract
# between the producer and Bronze; schema evolution is handled by versioning the
# `schema_version` field and adding columns in a backward-compatible way.
refill_schema = StructType([
    StructField("event_id",             StringType(),   False),
    StructField("event_ts",             StringType(),   False),
    StructField("ingest_ts",            StringType(),   False),
    StructField("patient_id",           StringType(),   False),
    StructField("ndc",                  StringType(),   False),
    StructField("drug_name",            StringType(),   True),
    StructField("therapy_area",         StringType(),   True),
    StructField("days_supply",          IntegerType(),  True),
    StructField("days_since_last_fill", IntegerType(),  True),
    StructField("pharmacy_chain",       StringType(),   True),
    StructField("pharmacy_zip",         StringType(),   True),
    StructField("insurance_plan",       StringType(),   True),
    StructField("copay_usd",            DoubleType(),   True),
    StructField("is_new_rx",            BooleanType(),  True),
    StructField("schema_version",       StringType(),   True),
])

kafka_options = {
    "kafka.bootstrap.servers": kafka_bootstrap,
    "subscribe":               "pharmacy.refills",
    "startingOffsets":         "earliest",
    "failOnDataLoss":          "false",
    "maxOffsetsPerTrigger":    "50000",
}

# Azure Event Hubs requires SASL_SSL; plain Kafka (local docker) does not.
if ".servicebus.windows.net" in kafka_bootstrap:
    eh_conn_str = dbutils.secrets.get(scope=f"adherence-{env}", key="eventhubs-connection-string")
    kafka_options.update({
        "kafka.security.protocol": "SASL_SSL",
        "kafka.sasl.mechanism":    "PLAIN",
        "kafka.sasl.jaas.config":  (
            "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required "
            'username="$ConnectionString" '
            f'password="{eh_conn_str}";'
        ),
    })

raw = spark.readStream.format("kafka").options(**kafka_options).load()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parse + enrich with ingest metadata
# MAGIC
# MAGIC We keep both the raw Kafka envelope AND the parsed payload in Bronze so we
# MAGIC can replay events if downstream parsing logic changes.

# COMMAND ----------

parsed = (
    raw
    .select(
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("kafka_ts"),
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("raw_value"),
    )
    .withColumn("payload", F.from_json("raw_value", refill_schema))
    .select(
        "topic", "partition", "offset", "kafka_ts", "kafka_key",
        "raw_value", "payload.*",
        F.current_timestamp().alias("bronze_ingest_ts"),
        F.lit(env).alias("source_env"),
    )
    .withColumn("event_ts",  F.to_timestamp("event_ts"))
    .withColumn("ingest_ts", F.to_timestamp("ingest_ts"))
    .withColumn("event_date", F.to_date("event_ts"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write to Bronze Delta table

# COMMAND ----------

writer = (
    parsed.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT)
    .option("mergeSchema", "true")
    .partitionBy("event_date")
    .queryName(f"bronze_pharmacy_refills_{env}")
)

if trigger_mode == "continuous":
    query = writer.trigger(processingTime="30 seconds").toTable(BRONZE_TABLE)
else:
    query = writer.trigger(availableNow=True).toTable(BRONZE_TABLE)

query.awaitTermination()
