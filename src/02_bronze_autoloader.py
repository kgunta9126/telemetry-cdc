# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# Bronze: Auto Loader ingests new JSON files from the landing volume.

from pyspark.sql import functions as F

BASE = "/Volumes/telemetry/raw/landing"
CHK = "/Volumes/telemetry/raw/checkpoints"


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
         .toTable(f"telemetry.bronze.{table}"))
    q.awaitTermination()


ingest("devices", "devices_raw")
ingest("readings", "readings_raw")

# COMMAND ----------

display(spark.sql("""
  SELECT 'devices_raw' AS tbl, count(*) AS n FROM telemetry.bronze.devices_raw
  UNION ALL
  SELECT 'readings_raw', count(*) FROM telemetry.bronze.readings_raw"""))
