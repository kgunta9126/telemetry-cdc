-- Athena access for the telemetry_ext external Delta tables
-- Bucket: s3://telemetry-cdc-lakehouse (us-west-2)
-- VALIDATED 2026-12-15: all 10 Athena row counts match Databricks.
--
-- Why there is no CREATE TABLE here:
--   Athena DDL (CREATE EXTERNAL TABLE ... TBLPROPERTIES ('table_type'='DELTA'))
--   only registers Delta tables with reader version <= 1. All 10 tables are
--   reader v3 (deletion vectors), so that DDL fails. They are registered with
--   AWS Glue crawlers instead. Athena QUERIES read reader v3 including
--   deletion vectors, so no change to the Databricks tables is needed.
--
-- Setup (AWS console, region us-west-2):
--   1. Athena workgroup: primary, engine version 3, Athena managed query results
--      (results kept 24 h; download the CSV to keep them).
--   2. Glue databases: run the 3 CREATE DATABASE statements below.
--   3. IAM role AWSGlueServiceRole-telemetry (trusted service: Glue):
--        - managed policy AWSGlueServiceRole
--        - inline policy telemetry-bronze-s3-access (read-only):
--            s3:GetObject on telemetry-cdc-lakehouse/bronze/*, /silver/*, /gold/*
--            s3:ListBucket on telemetry-cdc-lakehouse, s3:prefix bronze/*, silver/*, gold/*
--        No s3:PutObject: it is only needed when "Enable write manifest" is on.
--   4. Three Glue crawlers. Data source type Delta Lake, "Create Native tables" ON,
--      "Enable write manifest" OFF, role AWSGlueServiceRole-telemetry, schedule On demand.
--      All paths are under s3://telemetry-cdc-lakehouse/
--        telemetry-bronze-crawler -> telemetry_bronze:
--          bronze/devices_raw/, bronze/readings_raw/
--        telemetry-silver-crawler -> telemetry_silver:
--          silver/dim_device/, silver/dim_device_auto/, silver/readings/,
--          silver/readings_clean/, silver/readings_quarantine/
--        telemetry-gold-crawler -> telemetry_gold:
--          gold/device_features/, gold/device_health/, gold/incident_outbox/
--   5. Run each crawler once (2 + 5 + 3 tables; column counts match Databricks).
--      Schema is read from _delta_log and data at query time, so job runs are
--      visible immediately. Re-run a crawler only for schema changes or new tables.
--   6. Run the validation query at the end of this file.
--
-- Notes:
--   * Read-only from Athena (no INSERT/UPDATE/DELETE, no time travel).
--   * Unity Catalog permissions do not apply in Athena; IAM on the bucket does.
--   * Run one statement at a time and copy it without the -- comment lines;
--     Athena's parser is strict.

-- 1. Glue databases (one per layer)
CREATE DATABASE IF NOT EXISTS telemetry_bronze;
CREATE DATABASE IF NOT EXISTS telemetry_silver;
CREATE DATABASE IF NOT EXISTS telemetry_gold;

-- 2. Tables: created by the three Glue crawlers above, not by DDL.

-- 3. Validation (run after the crawlers). Expected counts, which matched in
--    Athena on 2026-12-15: devices_raw 31, readings_raw 739, dim_device 28,
--    dim_device_auto 30, readings 732, readings_clean 737, readings_quarantine 4,
--    device_features 720, device_health 21, incident_outbox 3.
SELECT 'devices_raw' t, count(*) n FROM telemetry_bronze.devices_raw
UNION ALL SELECT 'readings_raw', count(*) FROM telemetry_bronze.readings_raw
UNION ALL SELECT 'dim_device', count(*) FROM telemetry_silver.dim_device
UNION ALL SELECT 'dim_device_auto', count(*) FROM telemetry_silver.dim_device_auto
UNION ALL SELECT 'readings', count(*) FROM telemetry_silver.readings
UNION ALL SELECT 'readings_clean', count(*) FROM telemetry_silver.readings_clean
UNION ALL SELECT 'readings_quarantine', count(*) FROM telemetry_silver.readings_quarantine
UNION ALL SELECT 'device_features', count(*) FROM telemetry_gold.device_features
UNION ALL SELECT 'device_health', count(*) FROM telemetry_gold.device_health
UNION ALL SELECT 'incident_outbox', count(*) FROM telemetry_gold.incident_outbox;
