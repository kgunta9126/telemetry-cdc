# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Parameters
dbutils.widgets.text("catalog", "telemetry")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------

# Silver: SCD2 device dimension with Delta MERGE (deletes, in-batch duplicates, late records).

from pyspark.sql import functions as F
from delta.tables import DeltaTable
import inspect, transforms

# Serverless runs foreachBatch in a server-side worker that cannot import workspace files,
# so ship transforms.py's source with the function and load it there.
TRANSFORMS_SRC = inspect.getsource(transforms)

TARGET = f"{catalog}.silver.dim_device"
CHK = f"/Volumes/{catalog}/raw/checkpoints"
TRACK = ["store_id", "equipment_type", "firmware", "status"]


def upsert_scd2(batch_df, batch_id):
    sp = batch_df.sparkSession
    tf = {}
    exec(TRANSFORMS_SRC, tf)
    src = (batch_df.withColumn("updated_ts", F.to_timestamp("updated_ts"))
           .transform(lambda d: tf["latest_per_key"](d, "device_id", "updated_ts"))
           .transform(lambda d: tf["add_row_hash"](d, TRACK)))

    # Pass 1: expire changed or deleted current rows; ignore changes older than the current row
    (DeltaTable.forName(sp, TARGET).alias("t")
        .merge(src.alias("s"), "t.device_id = s.device_id AND t.is_current = true")
        .whenMatchedUpdate(
            condition="s.updated_ts > t.effective_ts AND (s.op = 'D' OR t.row_hash <> s.row_hash)",
            set={"is_current": "false", "end_ts": "s.updated_ts"})
        .execute())

    # Pass 2: insert new current versions (not deletes, not late arrivals)
    tgt = sp.table(TARGET)
    current = tgt.filter("is_current").select("device_id")
    last_end = tgt.groupBy("device_id").agg(F.max("end_ts").alias("last_end"))
    new_rows = (src.filter("op <> 'D'")
                .join(current, "device_id", "left_anti")
                .join(last_end, "device_id", "left")
                .filter("last_end IS NULL OR updated_ts >= last_end")
                .select("device_id", *TRACK, "row_hash",
                        F.col("updated_ts").alias("effective_ts"),
                        F.lit(None).cast("timestamp").alias("end_ts"),
                        F.lit(True).alias("is_current")))
    new_rows.write.mode("append").saveAsTable(TARGET)


(spark.readStream.table(f"{catalog}.bronze.devices_raw")
    .writeStream.foreachBatch(upsert_scd2)
    .option("checkpointLocation", f"{CHK}/dim_device")
    .trigger(availableNow=True)
    .start().awaitTermination())

# COMMAND ----------

display(spark.table(TARGET).orderBy("device_id", "effective_ts"))
