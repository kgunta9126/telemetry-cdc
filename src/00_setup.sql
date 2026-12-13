-- Databricks notebook source
-- Unity Catalog objects for the telemetry CDC project.
-- If CREATE CATALOG is refused, replace `telemetry` with `workspace` in every file.

CREATE CATALOG IF NOT EXISTS telemetry;
CREATE SCHEMA IF NOT EXISTS telemetry.raw;
CREATE SCHEMA IF NOT EXISTS telemetry.bronze;
CREATE SCHEMA IF NOT EXISTS telemetry.silver;
CREATE SCHEMA IF NOT EXISTS telemetry.gold;
CREATE VOLUME IF NOT EXISTS telemetry.raw.landing;
CREATE VOLUME IF NOT EXISTS telemetry.raw.checkpoints;

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS telemetry.silver.dim_device (
  device_sk      BIGINT GENERATED ALWAYS AS IDENTITY,
  device_id      STRING,
  store_id       STRING,
  equipment_type STRING,
  firmware       STRING,
  status         STRING,
  row_hash       STRING,
  effective_ts   TIMESTAMP,
  end_ts         TIMESTAMP,
  is_current     BOOLEAN
) TBLPROPERTIES (delta.enableChangeDataFeed = true);

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS telemetry.silver.readings (
  device_id     STRING,
  event_ts      TIMESTAMP,
  temp_c        DOUBLE,
  compressor_on BOOLEAN,
  door_open     BOOLEAN,
  error_code    STRING
) CLUSTER BY (device_id, event_ts);
