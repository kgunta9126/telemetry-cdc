# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Parameters
dbutils.widgets.text("catalog", "telemetry")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------

# Outbox: at-risk devices become idempotent incident rows, ready for the ServiceNow API.

from pyspark.sql import functions as F
from delta.tables import DeltaTable

spark.sql(f"""CREATE TABLE IF NOT EXISTS {catalog}.gold.incident_outbox (
  incident_key STRING, device_id STRING, store_id STRING, health_status STRING,
  short_description STRING, send_status STRING, created_ts TIMESTAMP)""")

incidents = (spark.table(f"{catalog}.gold.device_health")
    .filter("health_status <> 'OK'")
    .select(F.sha2(F.concat_ws("|", "device_id", "health_status",
                               F.to_date("last_seen").cast("string")), 256).alias("incident_key"),
            "device_id", "store_id", "health_status",
            F.format_string("%s %s at store %s: %s", "equipment_type", "device_id",
                            "store_id", "health_status").alias("short_description"),
            F.lit("PENDING").alias("send_status"),
            F.current_timestamp().alias("created_ts")))

(DeltaTable.forName(spark, f"{catalog}.gold.incident_outbox").alias("t")
    .merge(incidents.alias("s"), "t.incident_key = s.incident_key")
    .whenNotMatchedInsertAll()
    .execute())
display(spark.table(f"{catalog}.gold.incident_outbox"))
