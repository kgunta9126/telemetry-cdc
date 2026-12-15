# Telemetry CDC Lakehouse on Databricks (AWS)

An end-to-end change data capture (CDC) lakehouse for predictive maintenance of retail store equipment, built with PySpark on Databricks on AWS.

## Business use case

A retail chain runs refrigeration and beverage equipment in its stores: coolers, freezers, coffee machines, fountain drink dispensers and HVAC units. A failing freezer or a cooler with a stuck door means spoiled stock and lost sales, and today a problem is usually noticed only after it has happened.

This project turns raw equipment telemetry into an early-warning system:

- Every device streams sensor readings (temperature, compressor state, door state, error codes) every 5 minutes.
- The device master data (which store a device is in, its firmware, its status) changes over time and arrives as CDC events.
- The pipeline keeps a full history of every device, cleans and deduplicates the readings, and scores each device's health as `OK`, `AT_RISK` or `NO_SIGNAL`.

## What data we load

Two JSON feeds land in a Unity Catalog volume (`raw/landing`). `src/01_generate_data.py` produces realistic test data for 22 devices across 5 stores in 3 daily batches.

| Feed | Grain | Key fields | CDC / quality behavior |
|---|---|---|---|
| `devices` | one row per change to a device | `device_id`, `store_id`, `equipment_type`, `firmware`, `status`, `op` (`I` insert / `U` update / `D` delete), `updated_ts` | Inserts, updates, deletes, two changes to the same device in one batch, and late, out-of-order updates |
| `readings` | one row per device per 5 minutes | `device_id`, `event_ts`, `temp_c`, `compressor_on`, `door_open`, `error_code` | Exact duplicates, late-arriving readings, null or out-of-range temperatures, and devices that stop sending |

The three batches are designed to test each CDC case:

- **Batch 1:** initial load of 20 devices.
- **Batch 2:** firmware updates, a second change to D003 in the same batch, new devices D021 and D022, D020 deleted, duplicate and bad readings, and D005's readings held back.
- **Batch 3:** a late, stale update for D001 (must be ignored), D002 put into maintenance, a temperature anomaly with error codes on D010, D011 going silent, and D005's late readings arriving.

## Tables

The medallion layers live in the `telemetry` catalog (Databricks-managed storage) and, as a copy on our own S3 bucket, in the `telemetry_ext` catalog. All tables are Delta.

| Layer | Table | Type | What it holds |
|---|---|---|---|
| Bronze | `devices_raw` | Append-only, loaded by Auto Loader | Every device CDC event exactly as received |
| Bronze | `readings_raw` | Append-only, loaded by Auto Loader | Every sensor reading exactly as received, duplicates included |
| Silver | `dim_device` | SCD Type 2 dimension, with Delta MERGE in `foreachBatch` | Full device history: one row per version with effective dates and a current flag; surrogate key `device_sk` |
| Silver | `readings` | Deduplicated fact, with insert-only MERGE | One clean row per device and timestamp |
| Silver | `readings_quarantine` | Append-only | Readings rejected by validation (temperature missing or outside -40 to 120 °C), with the reason and time |
| Silver | `dim_device_auto` | SCD Type 2, AUTO CDC (Lakeflow Spark Declarative Pipelines) | The same device history built declaratively, for comparison with `dim_device` |
| Silver | `readings_clean` | Streaming table with expectations | Readings that pass the pipeline's data quality expectations |
| Gold | `device_features` | Derived features | Rolling 30-minute temperature average, temperature change and door-open ratio per reading |
| Gold | `device_health` | One row per current device | Latest reading, features and health status: `OK`, `AT_RISK` or `NO_SIGNAL` |
| Gold | `incident_outbox` | Idempotent outbox (staging queue) | Equipment incidents waiting to be sent to ServiceNow: one row per unhealthy device, status (`AT_RISK` or `NO_SIGNAL`) and day, with `send_status` `PENDING` or `SENT`. The tickets themselves live in ServiceNow's `incident` table, linked by `correlation_id` = `incident_key` |

Health rules:

- `NO_SIGNAL`: the device's last reading is more than 30 minutes older than the newest data.
- `AT_RISK`: the 30-minute average temperature is above the limit for that equipment type, or the device reported an error code in the last hour.
- `OK`: everything else.

## How the CDC loads work

- **Incremental ingestion:** Auto Loader keeps checkpoints, so each run only picks up new files. A rerun with no new files changes nothing.
- **Change detection:** a hash of the device attributes decides whether an update is a real change. Unchanged updates don't create new versions.
- **SCD2 MERGE:** a real change closes the current version and inserts a new one. A delete closes the current version without adding a new one.
- **In-batch dedupe:** when one batch has several changes for the same device, only the latest (by `updated_ts`) is applied.
- **Late-record protection:** an update older than the device's current version is ignored, so stale data can't overwrite newer data.
- **Readings:** an insert-only MERGE on device and timestamp drops duplicates. Late readings are accepted, and invalid rows are sent to quarantine instead of being lost.
- **Exactly-once incidents:** each incident gets a key made from the device, its health status and the date. An insert-only MERGE on that key means a rerun never adds the same incident twice. `07_send_servicenow` posts only `PENDING` rows and marks them `SENT`.

## How it runs

| Job | Catalog / storage | Trigger |
|---|---|---|
| `telemetry-cdc-prod` | `telemetry` (Databricks-managed storage) | Daily at 6 AM UTC |
| `telemetry-cdc-s3-prod` | `telemetry_ext` (`s3://telemetry-cdc-lakehouse`, also queryable from Amazon Athena) | Manual |
| `telemetry-auto-cdc-daily` | AUTO CDC pipeline on `telemetry` | Daily at 6 AM UTC |

The two `telemetry-cdc` jobs each run 6 tasks: bronze, then silver devices and silver readings in parallel, then gold, outbox and send to ServiceNow. The S3 job (`telemetry-cdc-s3-prod`) adds a seventh task, `dbt_build`, which rebuilds silver and gold with dbt. The AUTO CDC job runs the pipeline as a single task. The `telemetry-cdc` jobs are deployed with Declarative Automation Bundles from GitHub Actions and run as a service principal. Terraform for the Unity Catalog setup is also included.


**Project overview:** [docs/PROJECT_OVERVIEW.md](docs/PROJECT_OVERVIEW.md) is the single map of everything in this project: components, resources, reports, validation and operations.

## Pipeline architecture

```mermaid
flowchart LR
    subgraph Landing["UC Volume (landing)"]
        F1[devices JSON]
        F2[readings JSON]
    end

    subgraph Bronze
        B[02_bronze_autoloader\nAuto Loader]
    end

    subgraph Silver
        S1[03_silver_scd2\ndim_device SCD2]
        S2[04_silver_readings\nreadings dedup]
        Q[readings_quarantine\nbad rows]
    end

    subgraph Gold
        G[05_gold_health\ndevice_health]
        O[06_outbox\nincident_outbox]
    end

    subgraph ServiceNow
        SN[07_send_servicenow\nTable API POST]
    end

    F1 & F2 --> B
    B --> S1
    B --> S2
    S2 -.->|invalid temp| Q
    S1 & S2 --> G
    G --> O
    O --> SN
```

## Repo layout

```
databricks.yml               bundle config (dev and prod targets)
resources/job.yml            the job: bronze -> silver -> gold -> outbox -> send_servicenow
src/00_setup.sql             catalog, schemas, volumes, tables
src/01_generate_data.py      3 batches of test data (widget: batch)
src/02_bronze_autoloader.py
src/03_silver_scd2.py
src/04_silver_readings.py
src/05_gold_health.py
src/06_outbox.py
src/07_send_servicenow.py    posts PENDING outbox rows to ServiceNow (last job task)
src/08_validate.sql          checks after each batch
src/pipeline_auto_cdc.py     AUTO CDC pipeline source
src/transforms.py            shared functions, unit tested
tests/test_transforms.py
terraform/main.tf            optional UC setup as code
dbt/                         dbt Core trial of the silver+gold transforms (isolated dbt_* schemas)
aws/athena_validation_lambda.py  AWS Lambda: daily Athena row-count check of the S3 tables, emailed via SNS
mcp/                         MCP server on Databricks Apps (mcp-telemetry-ops): read-only pipeline-ops tools for an agent
.github/workflows/deploy.yml tests, validate, deploy
```

## Setup

1. Start a Databricks workspace on AWS (free trial from databricks.com or AWS Marketplace).
2. Push this folder to a GitHub repo, then in Databricks: **Workspace -> Create -> Git folder** and link the repo.
3. Run `src/00_setup.sql` (or `terraform apply` in `terraform/`).
4. Replace `https://<name>.cloud.databricks.com` in `databricks.yml` with your workspace URL.

## Run order

| Step | Run | Then check |
|---|---|---|
| 1 | `01_generate_data` with batch = 1, then the job (or notebooks 02 to 06) | `08_validate` |
| 2 | `01_generate_data` with batch = 2, then the job | `08_validate` |
| 3 | `01_generate_data` with batch = 3, then the job | `08_validate` |
| 4 | Create and run the AUTO CDC pipeline from `pipeline_auto_cdc.py` | EXCEPT query returns 0 rows |

## Expected results

| After | Table | Expected |
|---|---|---|
| Batch 1 | `dim_device` | 20 rows, 20 current |
| Batch 2 | `dim_device` | 27 rows, 21 current; D003 firmware 1.2; D020 has no current row |
| Batch 2 | `readings` / quarantine | 480 rows / 2 rows; duplicates not loaded |
| Batch 3 | `dim_device` | 28 rows, 21 current; D001 still 1.1 (late 0.9 ignored); D002 `maintenance` |
| Batch 3 | `device_health` | D010 AT_RISK, D011 NO_SIGNAL, others OK |
| Batch 3 | `incident_outbox` | 2 rows; a rerun adds none |
| Rerun with no new files | all tables | no count changes |

## CI/CD

1. In the workspace: **Settings -> Identity and access -> Service principals**, create `telemetry-cicd`, generate an OAuth secret (scope: all APIs), and give it access to the workspace and catalog.
2. In GitHub, add repo secrets `DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID`, `DATABRICKS_CLIENT_SECRET`.
3. Pull requests run unit tests and `bundle validate`; a push to `main` also runs `bundle deploy -t prod`.
4. The deployed job (`telemetry-cdc-prod`) runs automatically on a daily schedule at **6 AM UTC**.

Local:

```bash
pip install -r requirements-dev.txt && pytest -q
databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run telemetry_cdc_job -t dev
```

## Reports

Detailed notes from the walkthrough are in `reports/`:

| Report | What it covers |
|---|---|
| [batch1_results.md](reports/batch1_results.md) | Batch 1 load: bronze ingestion, SCD2 MERGE, readings dedup, gold health, 08_validate results |
| [batch2_results.md](reports/batch2_results.md) | Batch 2: incremental CDC, firmware update (SCD2 type 2), D020 soft-delete, quarantine rows |
| [batch3_results.md](reports/batch3_results.md) | Batch 3: late-record protection, maintenance flag, D010 AT_RISK / D011 NO_SIGNAL in gold |
| [auto_cdc_results.md](reports/auto_cdc_results.md) | AUTO CDC pipeline (Lakeflow Declarative Pipelines): dim_device_auto vs dim_device comparison |
| [cicd_setup.md](reports/cicd_setup.md) | CI/CD setup: service principal, OAuth secret scope, duplicate SP gotcha, GitHub Actions workflow, JDK 17 fix |
| [servicenow_integration.md](reports/servicenow_integration.md) | ServiceNow PDI setup, Databricks Secrets, 07 notebook update, 6-task job run, outbox verification |
| [aws_s3_external_setup.md](reports/aws_s3_external_setup.md) | Own AWS S3 bucket: IAM role, storage credential, external location, telemetry_ext catalog, readable external tables, gotchas |
| [outbox_showcase_results.md](reports/outbox_showcase_results.md) | Outbox idempotency proof: incident table (all SENT) and re-run check showing 0 new rows |
| [dbt_integration.md](reports/dbt_integration.md) | dbt Core trial: project layout, dbt_build job task, access control, verification vs notebook pipeline, gotchas |
| [mcp_phase1_results.md](reports/mcp_phase1_results.md) | MCP server on Databricks Apps: 3 read-only pipeline-ops tools, permissions, live endpoint test results |
| [athena_ddl.sql](reports/athena_ddl.sql) | Amazon Athena setup (validated 2026-12-15): Glue databases, Glue crawler setup for all 10 telemetry_ext Delta tables, and the row-count validation query |
