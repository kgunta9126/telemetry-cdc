# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Parameters
dbutils.widgets.text("catalog", "telemetry")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------

# Gold: rolling features and device health (OK / AT_RISK / NO_SIGNAL).
# "Now" = latest event time in the data, because the data is simulated.

from pyspark.sql import functions as F, Window

r = spark.table(f"{catalog}.silver.readings")
d = (spark.table(f"{catalog}.silver.dim_device").filter("is_current")
     .select("device_id", "store_id", "equipment_type"))
thresholds = spark.createDataFrame(
    [("cooler", 5.0), ("freezer", -12.0), ("coffee", 96.0), ("fountain", 5.0), ("hvac", 27.0)],
    ["equipment_type", "max_temp"])

by_time = Window.partitionBy("device_id").orderBy("event_ts")
feat = (r.join(d, "device_id")
        .withColumn("temp_avg_30m", F.avg("temp_c").over(by_time.rowsBetween(-5, 0)))
        .withColumn("temp_delta", F.col("temp_c") - F.lag("temp_c").over(by_time))
        .withColumn("door_open_ratio_30m",
                    F.avg(F.col("door_open").cast("int")).over(by_time.rowsBetween(-5, 0))))
feat.write.mode("overwrite").saveAsTable(f"{catalog}.gold.device_features")

# COMMAND ----------

data_now = r.agg(F.max("event_ts")).first()[0]
newest = Window.partitionBy("device_id").orderBy(F.col("event_ts").desc())
latest = (feat.withColumn("rn", F.row_number().over(newest)).filter("rn = 1")
          .select("device_id", "store_id", "equipment_type",
                  F.col("event_ts").alias("last_seen"), "temp_avg_30m"))
errors = (r.filter(F.col("error_code").isNotNull()
                   & (F.col("event_ts") >= F.lit(data_now) - F.expr("INTERVAL 1 HOUR")))
          .groupBy("device_id").agg(F.count("*").alias("errors_last_hour")))

health = (latest.join(thresholds, "equipment_type")
          .join(errors, "device_id", "left").fillna(0, ["errors_last_hour"])
          .withColumn("anomaly", F.col("temp_avg_30m") > F.col("max_temp"))
          .withColumn("silent", F.col("last_seen") < F.lit(data_now) - F.expr("INTERVAL 30 MINUTES"))
          .withColumn("health_status",
                      F.when(F.col("silent"), "NO_SIGNAL")
                       .when(F.col("anomaly") | (F.col("errors_last_hour") > 0), "AT_RISK")
                       .otherwise("OK")))
health.write.mode("overwrite").saveAsTable(f"{catalog}.gold.device_health")
display(health.filter("health_status <> 'OK'"))
