# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Parameters
dbutils.widgets.text("catalog", "telemetry")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------

# Bronze: Auto Loader ingests new JSON files from the landing volume.

from pyspark.sql import functions as F

BASE = f"/Volumes/{catalog}/raw/landing"
CHK = f"/Volumes/{catalog}/raw/checkpoints"


def ingest(src, table):
    q = (spark.readStream.format("cloudFiles")
         .option("cloudFiles.format", "json")
         .option("cloudFiles.schemaLocation", f"{CHK}/{table}/schema")
         .option("cloudFiles.inferColumnTypes", "true")
         .load(f"{BASE}/{src}")
         .withColumn("_ingest_ts", F.current_timestamp())
         .withColumn("_source_file", F.col("_metadata.file_path"))
         .writeStream
         .option("checkpointLocation", f"{CHK}/{table}/cp")
         .trigger(availableNow=True)
         .toTable(f"{catalog}.bronze.{table}"))
    q.awaitTermination()


ingest("devices", "devices_raw")
ingest("readings", "readings_raw")

# COMMAND ----------

display(spark.sql(f"""
  SELECT 'devices_raw' AS tbl, count(*) AS n FROM {catalog}.bronze.devices_raw
  UNION ALL
  SELECT 'readings_raw', count(*) FROM {catalog}.bronze.readings_raw"""))
