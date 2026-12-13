-- Databricks notebook source
-- Checks to run after each batch. Expected values are in README.md.

SELECT count(*) AS total_rows, count_if(is_current) AS current_rows
FROM telemetry.silver.dim_device;

-- COMMAND ----------

SELECT device_id, firmware, status, effective_ts, end_ts, is_current
FROM telemetry.silver.dim_device
WHERE device_id IN ('D001', 'D002', 'D003', 'D020', 'D021')
ORDER BY device_id, effective_ts;

-- COMMAND ----------

SELECT
  (SELECT count(*) FROM telemetry.silver.readings) AS readings,
  (SELECT count(*) FROM telemetry.silver.readings_quarantine) AS quarantined;

-- COMMAND ----------

-- AUTO CDC vs MERGE: expect 0 rows (run after the pipeline)
SELECT device_id, firmware, status FROM telemetry.silver.dim_device WHERE is_current
EXCEPT
SELECT device_id, firmware, status FROM telemetry.silver.dim_device_auto WHERE __END_AT IS NULL;

-- COMMAND ----------

-- Change Data Feed on the SCD2 table
SELECT device_id, firmware, status, is_current, _change_type, _commit_version
FROM table_changes('telemetry.silver.dim_device', 0)
ORDER BY _commit_version, device_id;
