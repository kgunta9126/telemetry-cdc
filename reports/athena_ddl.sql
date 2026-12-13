-- Athena DDL for the telemetry_ext external Delta tables
-- Bucket: s3://telemetry-cdc-lakehouse (us-west-2)
--
-- Requirements:
--   * Athena engine version 3 (native Delta Lake reads, reader v3 incl. deletion vectors)
--   * Create the Glue databases in us-west-2 (same region as the bucket)
--   * Athena caller needs s3:GetObject + s3:ListBucket on telemetry-cdc-lakehouse,
--     plus write access to the Athena query-results location
--   * Run each statement separately (the Athena console runs one statement at a time)
--
-- Notes:
--   * No column list is needed: Athena reads the schema from the Delta transaction log.
--   * Read-only from Athena (no INSERT/UPDATE/DELETE, no time travel).
--   * New job runs are visible immediately. If a table's schema changes in Databricks,
--     DROP and re-CREATE the table here.
--   * Locations verified against DESCRIBE DETAIL in Databricks on 2026-12-13.

-- 1. Glue databases (one per layer)
CREATE DATABASE IF NOT EXISTS telemetry_bronze;
CREATE DATABASE IF NOT EXISTS telemetry_silver;
CREATE DATABASE IF NOT EXISTS telemetry_gold;

-- 2. Bronze
CREATE EXTERNAL TABLE telemetry_bronze.devices_raw
LOCATION 's3://telemetry-cdc-lakehouse/bronze/devices_raw'
TBLPROPERTIES ('table_type' = 'DELTA');

CREATE EXTERNAL TABLE telemetry_bronze.readings_raw
LOCATION 's3://telemetry-cdc-lakehouse/bronze/readings_raw'
TBLPROPERTIES ('table_type' = 'DELTA');

-- 3. Silver
CREATE EXTERNAL TABLE telemetry_silver.dim_device
LOCATION 's3://telemetry-cdc-lakehouse/silver/dim_device'
TBLPROPERTIES ('table_type' = 'DELTA');

CREATE EXTERNAL TABLE telemetry_silver.dim_device_auto
LOCATION 's3://telemetry-cdc-lakehouse/silver/dim_device_auto'
TBLPROPERTIES ('table_type' = 'DELTA');

CREATE EXTERNAL TABLE telemetry_silver.readings
LOCATION 's3://telemetry-cdc-lakehouse/silver/readings'
TBLPROPERTIES ('table_type' = 'DELTA');

CREATE EXTERNAL TABLE telemetry_silver.readings_clean
LOCATION 's3://telemetry-cdc-lakehouse/silver/readings_clean'
TBLPROPERTIES ('table_type' = 'DELTA');

CREATE EXTERNAL TABLE telemetry_silver.readings_quarantine
LOCATION 's3://telemetry-cdc-lakehouse/silver/readings_quarantine'
TBLPROPERTIES ('table_type' = 'DELTA');

-- 4. Gold
CREATE EXTERNAL TABLE telemetry_gold.device_features
LOCATION 's3://telemetry-cdc-lakehouse/gold/device_features'
TBLPROPERTIES ('table_type' = 'DELTA');

CREATE EXTERNAL TABLE telemetry_gold.device_health
LOCATION 's3://telemetry-cdc-lakehouse/gold/device_health'
TBLPROPERTIES ('table_type' = 'DELTA');

CREATE EXTERNAL TABLE telemetry_gold.incident_outbox
LOCATION 's3://telemetry-cdc-lakehouse/gold/incident_outbox'
TBLPROPERTIES ('table_type' = 'DELTA');

-- 5. Validation: compare with Databricks counts (as of 2026-12-13, S3 job run 694979382904301)
SELECT 'devices_raw' t, count(*) n FROM telemetry_bronze.devices_raw                      -- expect 31
UNION ALL SELECT 'readings_raw', count(*) FROM telemetry_bronze.readings_raw              -- expect 739
UNION ALL SELECT 'dim_device', count(*) FROM telemetry_silver.dim_device                  -- expect 28
UNION ALL SELECT 'dim_device_auto', count(*) FROM telemetry_silver.dim_device_auto        -- expect 30
UNION ALL SELECT 'readings', count(*) FROM telemetry_silver.readings                      -- expect 732
UNION ALL SELECT 'readings_clean', count(*) FROM telemetry_silver.readings_clean          -- expect 737
UNION ALL SELECT 'readings_quarantine', count(*) FROM telemetry_silver.readings_quarantine -- expect 4
UNION ALL SELECT 'device_features', count(*) FROM telemetry_gold.device_features          -- expect 720
UNION ALL SELECT 'device_health', count(*) FROM telemetry_gold.device_health              -- expect 21
UNION ALL SELECT 'incident_outbox', count(*) FROM telemetry_gold.incident_outbox;         -- expect 3
