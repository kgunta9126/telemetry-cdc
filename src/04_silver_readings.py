# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Parameters
dbutils.widgets.text("catalog", "telemetry")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------

# Silver: readings deduplicated with an insert-only MERGE; bad rows go to quarantine.

from pyspark.sql import functions as F
from delta.tables import DeltaTable

CHK = f"/Volumes/{catalog}/raw/checkpoints"
COLS = ["device_id", "event_ts", "temp_c", "compressor_on", "door_open", "error_code"]
BAD_RULE = "temp_c IS NULL OR temp_c NOT BETWEEN -40 AND 120"


def upsert_readings(batch_df, batch_id):
    sp = batch_df.sparkSession
    src = (batch_df
           .withColumn("event_ts", F.to_timestamp("event_ts"))
           .withColumn("temp_c", F.col("temp_c").cast("double"))
           .dropDuplicates(["device_id", "event_ts"]))

    (src.filter(BAD_RULE)
        .select(*COLS, "_source_file",
                F.lit("temp_c missing or out of range").alias("reason"),
                F.current_timestamp().alias("quarantined_ts"))
        .write.mode("append").saveAsTable(f"{catalog}.silver.readings_quarantine"))

    good = src.filter(f"NOT ({BAD_RULE})").select(*COLS)
    (DeltaTable.forName(sp, f"{catalog}.silver.readings").alias("t")
        .merge(good.alias("s"), "t.device_id = s.device_id AND t.event_ts = s.event_ts")
        .whenNotMatchedInsertAll()
        .execute())


(spark.readStream.table(f"{catalog}.bronze.readings_raw")
    .writeStream.foreachBatch(upsert_readings)
    .option("checkpointLocation", f"{CHK}/readings")
    .trigger(availableNow=True)
    .start().awaitTermination())
