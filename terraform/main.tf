# Optional: Unity Catalog setup as code (replaces src/00_setup.sql).
# Auth comes from env vars: DATABRICKS_HOST, DATABRICKS_CLIENT_ID, DATABRICKS_CLIENT_SECRET.

terraform {
  required_providers {
    databricks = {
      source = "databricks/databricks"
    }
  }
}

provider "databricks" {}

resource "databricks_catalog" "telemetry" {
  name = "telemetry"
  # If apply says the metastore has no default storage, uncomment and point at a
  # registered external location:
  # storage_root = "s3://<bucket>/telemetry"
}

resource "databricks_schema" "layer" {
  for_each     = toset(["raw", "bronze", "silver", "gold"])
  catalog_name = databricks_catalog.telemetry.name
  name         = each.key
}

resource "databricks_volume" "landing" {
  name         = "landing"
  catalog_name = databricks_catalog.telemetry.name
  schema_name  = databricks_schema.layer["raw"].name
  volume_type  = "MANAGED"
}

resource "databricks_volume" "checkpoints" {
  name         = "checkpoints"
  catalog_name = databricks_catalog.telemetry.name
  schema_name  = databricks_schema.layer["raw"].name
  volume_type  = "MANAGED"
}
