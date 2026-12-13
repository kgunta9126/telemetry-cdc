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

-- COMMAND ----------

-- DBTITLE 1,First Run Validation Report
-- MAGIC %md
-- MAGIC # Telemetry CDC First Run: Batch 1 Validation Results
-- MAGIC
-- MAGIC The first batch loaded cleanly through the bronze-to-silver stages, and the device dimension matches the README's expected batch 1 result. The device dimension holds 20 current devices, the readings table holds 240 rows, and none were quarantined. The AUTO CDC comparison has not been run yet, so that check is still open.
-- MAGIC
-- MAGIC ## Results of the first run
-- MAGIC
-- MAGIC | Check | Result | Status |
-- MAGIC | --- | --- | --- |
-- MAGIC | Device dimension rows (total / current) | 20 / 20 | Loaded as expected for a first batch |
-- MAGIC | Readings loaded | 240 | Loaded |
-- MAGIC | Readings quarantined | 0 | No rejects |
-- MAGIC | Change feed on device dimension | 20 inserts, 0 updates or deletes | Consistent with a first batch |
-- MAGIC | AUTO CDC vs MERGE comparison | Not yet run | Open |
-- MAGIC
-- MAGIC ## Device dimension (SCD2)
-- MAGIC
-- MAGIC The device dimension has 20 rows in total, and all 20 are flagged as current. No device has more than one version yet, which is what a first batch should produce. :citation[notebook_cell.eba0d0aa-8885-4fe7-a795-9e4f0d0fe2be]
-- MAGIC
-- MAGIC :::{embed}
-- MAGIC notebook-output/v1/cell/eba0d0aa-8885-4fe7-a795-9e4f0d0fe2be/result/0
-- MAGIC :::
-- MAGIC
-- MAGIC The spot check of devices D001, D002, D003 and D020 shows each with a single open-ended version: firmware 1.0, status active, effective from 2026-12-01 08:00 UTC, and no end timestamp. :citation[notebook_cell.e29f96dd-8415-4922-8c08-f092f69db6d3] The spot check also listed D021, but no D021 row came back, which fits a 20-device dimension.
-- MAGIC
-- MAGIC :::{embed}
-- MAGIC notebook-output/v1/cell/e29f96dd-8415-4922-8c08-f092f69db6d3/result/0
-- MAGIC :::
-- MAGIC
-- MAGIC ## Readings and quarantine
-- MAGIC
-- MAGIC All 240 readings reached the silver readings table, and the quarantine table is empty. No records were rejected by the quality rules in this batch. :citation[notebook_cell.4afd1c67-7d84-4cae-88f3-7f94e778b983]
-- MAGIC
-- MAGIC :::{embed}
-- MAGIC notebook-output/v1/cell/4afd1c67-7d84-4cae-88f3-7f94e778b983/result/0
-- MAGIC :::
-- MAGIC
-- MAGIC ## Change Data Feed
-- MAGIC
-- MAGIC The change feed on the device dimension lists 20 rows (D001 to D020), all inserts with firmware 1.0 and status active, in one commit (version 2). :citation[notebook_cell.0bd28161-5f2a-4a93-96cf-80209787a0c8] There are no updates or deletes, so no device has changed firmware or status yet. Later batches should show up here as new versions.
-- MAGIC
-- MAGIC :::{embed}
-- MAGIC notebook-output/v1/cell/0bd28161-5f2a-4a93-96cf-80209787a0c8/result/0
-- MAGIC :::
-- MAGIC
-- MAGIC ## Open items
-- MAGIC
-- MAGIC * The AUTO CDC vs MERGE comparison, which should return 0 rows once the pipeline has run, has not been executed. :citation[notebook_cell.cdd554d1-274a-4021-aa9d-d85ed1e74880]
-- MAGIC * The repository README states one expected value for batch 1: `dim_device` with 20 rows and 20 current, which matches. It gives no batch 1 expected values for readings, quarantine or the change feed. The README's batch 2 figures (480 readings, 2 quarantined) are consistent with 240 readings and 0 quarantined after batch 1, but that is an inference, not a stated check.
-- MAGIC * Batches 2 and 3 have not been loaded, so history tracking (multiple versions per device) is untested.
