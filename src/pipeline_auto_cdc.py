# Databricks notebook source
# Lakeflow Declarative Pipeline: the same SCD2 table built with AUTO CDC.
# Create under Jobs & Pipelines -> ETL pipeline, default catalog `telemetry`, schema `silver`.
# Older runtimes: replace dlt.create_auto_cdc_flow(...) with dlt.apply_changes(...), same arguments.

import dlt
from pyspark.sql import functions as F


@dlt.view
def devices_feed():
    return (spark.readStream.table("telemetry.bronze.devices_raw")
            .withColumn("updated_ts", F.to_timestamp("updated_ts")))


dlt.create_streaming_table("dim_device_auto")

dlt.create_auto_cdc_flow(
    target="dim_device_auto",
    source="devices_feed",
    keys=["device_id"],
    sequence_by=F.col("updated_ts"),
    apply_as_deletes=F.expr("op = 'D'"),
    except_column_list=["op", "_ingest_ts", "_source_file", "_rescued_data"],
    stored_as_scd_type=2)


@dlt.table(comment="Readings that pass the quality rule")
@dlt.expect_or_drop("valid_temp", "temp_c BETWEEN -40 AND 120")
def readings_clean():
    return (spark.readStream.table("telemetry.bronze.readings_raw")
            .withColumn("event_ts", F.to_timestamp("event_ts")))
