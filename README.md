# Telemetry CDC Lakehouse on Databricks (AWS)

A small predictive-maintenance lakehouse for retail equipment telemetry (coolers, freezers, coffee, fountain, HVAC), built with PySpark on Databricks on AWS.

- **Bronze:** Auto Loader ingests device and sensor JSON from a Unity Catalog volume.
- **Silver:** `dim_device` as SCD2 with Delta MERGE in `foreachBatch` (hash change detection, deletes, in-batch dedupe, late-record protection). `readings` deduplicated with an insert-only MERGE; bad rows go to quarantine.
- **Gold:** rolling 30-minute features and device health (`OK`, `AT_RISK`, `NO_SIGNAL`).
- **Outbox:** idempotent incident rows for the ServiceNow Table API.
- **Also:** the same SCD2 table built with AUTO CDC (Lakeflow Declarative Pipelines), Change Data Feed, Asset Bundles, GitHub Actions and Terraform.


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
| [athena_ddl.sql](reports/athena_ddl.sql) | Amazon Athena (engine v3) DDL: Glue databases and native Delta external tables for all 10 telemetry_ext tables, plus a row-count validation query |
