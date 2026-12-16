# Telemetry CDC Lakehouse: project overview

A personal project that builds, deploys and validates an end-to-end change data
capture (CDC) pipeline for IoT equipment telemetry on Databricks and AWS.

This page is the single map of the project: what was built, where each piece
lives, how it was validated, and how to operate it. Details are in the linked
reports.

- Repo: https://github.com/kgunta9126/telemetry-cdc
- Last updated: 2026-12-15

## 1. What it does

1. Device master data and sensor readings land as JSON in a Unity Catalog volume.
2. Auto Loader ingests them into **bronze** Delta tables.
3. **Silver** keeps device history as SCD Type 2 (`dim_device`), deduplicates
   readings, and quarantines bad records.
4. **Gold** computes device health (OK / AT_RISK / NO_SIGNAL).
5. Unhealthy devices become incidents in an **outbox** table, which are sent to
   **ServiceNow** (outbox pattern; re-runs after a successful send create no
   duplicates; see Known gaps for the crash case).
6. The same silver and gold logic also runs in **dbt Core**, and both versions
   produce identical results.
7. Data lives as external Delta tables on my own **S3** bucket and can be queried
   from **Amazon Athena**.
8. An **MCP server** gives AI agents read-only tools to check and diagnose the
   pipeline.

### Data flow

```mermaid
flowchart LR
  subgraph RAW["Landing volume (raw)"]
    J1[devices JSON]
    J2[readings JSON]
  end
  subgraph BRONZE["Bronze (02 Auto Loader)"]
    B1[devices_raw]
    B2[readings_raw]
  end
  subgraph SILVER["Silver"]
    S1["dim_device<br/>(03 SCD Type 2)"]
    S2["readings<br/>(04 dedupe)"]
    S3[readings_quarantine]
  end
  subgraph GOLD["Gold (05)"]
    G1[device_features]
    G2["device_health<br/>OK / AT_RISK / NO_SIGNAL"]
    G3["incident_outbox<br/>(06)"]
  end
  SN["ServiceNow<br/>(07 send)"]

  J1 --> B1 --> S1
  J2 --> B2 --> S2
  B2 -- bad records --> S3
  S2 --> G1
  S1 -- current rows --> G1
  G1 --> G2
  S2 -- errors last hour --> G2
  G2 -- unhealthy devices --> G3
  G3 --> SN
```

### dbt flow

The dbt project reads the same bronze tables and writes only to its own
schemas, so it never touches the notebook silver and gold tables. Bronze
ingestion and the ServiceNow send stay outside dbt.

```mermaid
flowchart LR
  subgraph BRONZE["Bronze sources (telemetry_ext.bronze)"]
    B1[devices_raw]
    B2[readings_raw]
  end
  subgraph STG["dbt_staging"]
    ST1["stg_devices<br/>(view: latest per device, drop deletes)"]
  end
  subgraph SILVER["dbt_silver"]
    S1["snap_dim_device<br/>(snapshot, check strategy, SCD2)"]
    S2["readings<br/>(incremental MERGE on device_id + event_ts)"]
    S3["readings_quarantine<br/>(rebuilt each run)"]
  end
  subgraph GOLD["dbt_gold"]
    G1[device_features]
    G2["device_health<br/>OK / AT_RISK / NO_SIGNAL"]
    G3["incident_outbox<br/>(incremental MERGE on incident_key)"]
  end

  B1 --> ST1 --> S1
  B2 -- valid temp_c --> S2
  B2 -- missing or out-of-range temp_c --> S3
  S2 --> G1
  S1 -->|"current rows: dbt_valid_to is null"| G1
  G1 --> G2
  S2 -- errors last hour --> G2
  G2 -- health_status not OK --> G3
```

## 2. Technology used

| Area | Tools |
|---|---|
| Lakehouse | Databricks, Unity Catalog, Delta Lake, Auto Loader, PySpark, SQL |
| CDC variants | notebooks with MERGE + SCD2; Lakeflow Spark Declarative Pipeline with AUTO CDC |
| Transformations | dbt Core with dbt-databricks (snapshots, incremental models, tests) |
| Orchestration | Lakeflow Jobs |
| Deployment | Declarative Automation Bundles, GitHub Actions CI/CD, service principal |
| Integration | ServiceNow Table API |
| AWS | S3, IAM, Glue crawlers and Data Catalog, Athena, Lambda, SNS, EventBridge Scheduler |
| AI agents | MCP server (FastMCP) on Databricks Apps |

## 3. Where everything lives

### Repo layout

| Path | Contents |
|---|---|
| `databricks.yml` | bundle config (dev and prod targets) |
| `resources/job.yml` | job `telemetry-cdc-prod` on the `telemetry` catalog |
| `resources/job_s3.yml` | job `telemetry-cdc-s3-prod` on the `telemetry_ext` catalog (own S3), including the `dbt_build` task |
| `src/00_setup` to `src/08_validate` | pipeline notebooks: setup, test data, bronze, silver SCD2, silver readings, gold, outbox, ServiceNow, validation |
| `src/pipeline_auto_cdc` | AUTO CDC pipeline source |
| `src/transforms.py`, `tests/` | shared functions and unit tests |
| `dbt/` | dbt project (models, snapshot, tests, profiles) |
| `aws/athena_validation_lambda.py` | AWS Lambda for the daily Athena check |
| `mcp/` | MCP server app (`app.py`, `app.yaml`, `requirements.txt`) |
| `.github/workflows/deploy.yml` | CI/CD: tests, bundle validate, deploy |
| `reports/` | write-ups and results for each stage (section 4) |
| `terraform/main.tf` | optional UC setup as code (not used; the bundle handles deployment) |

### Databricks resources

| Resource | Name | Notes |
|---|---|---|
| Job | `telemetry-cdc-prod` (741130942371808) | `telemetry` catalog, daily 06:00 UTC |
| Job | `telemetry-cdc-s3-prod` (1002323786838530) | `telemetry_ext` catalog on own S3, 7 tasks incl. `dbt_build`, daily 7:00 AM Central |
| Job | `telemetry-auto-cdc-daily` (291482110574706) | runs the AUTO CDC pipeline, daily 06:00 UTC |
| Pipeline | `telemetry_auto_cdc_pipeline` | AUTO CDC version of the silver layer |
| Catalog | `telemetry_ext` | schemas `raw`, `bronze`, `silver`, `gold`, plus `dbt`, `dbt_staging`, `dbt_silver`, `dbt_gold` |
| Storage | storage credential `telemetry-cdc-s3-credential`, external location `telemetry-cdc-lakehouse` | bucket `s3://telemetry-cdc-lakehouse` (us-west-2) |
| App | `mcp-telemetry-ops` | MCP server; kept **stopped** except for demos |
| SQL warehouse | Serverless Starter Warehouse | used by dbt and the MCP tools; auto-stops after 10 min |
| Service principal | `telemetry-cicd` | CI deploys and job runs (least privilege) |
| Scheduled task | S3 telemetry job health check | Genie Code, daily 7:41 AM Central, emailed |
| Data Quality Monitoring | anomaly detection on `telemetry_ext.bronze`, `silver`, `gold`, `dbt_silver`, `dbt_gold` (16 tables) | freshness and completeness learned per table; health indicators in Catalog Explorer; email on unhealthy table (enabled 2026-12-16). `dbt_staging` is not monitored (only a view, which anomaly detection doesn't support); `dbt` is empty |

### AWS resources (us-west-2)

| Resource | Name |
|---|---|
| S3 bucket | `telemetry-cdc-lakehouse` (bronze/, silver/, gold/ table folders) |
| IAM role for Unity Catalog | `databricks-uc-telemetry-role` |
| Glue databases | `telemetry_bronze`, `telemetry_silver`, `telemetry_gold` |
| Glue crawlers | `telemetry-bronze-crawler`, `telemetry-silver-crawler`, `telemetry-gold-crawler` (role `AWSGlueServiceRole-telemetry`, read-only) |
| Athena | workgroup `primary`, engine v3, managed query results |
| Lambda | `telemetry-validation-report` (role `telemetry-validation-lambda-role`) |
| SNS topic | `telemetry-athena-validation` (email subscription) |
| EventBridge schedule | `telemetry-athena-validation-daily`, 7:50 AM Central |

## 4. Reports (in `reports/`)

| Report | Covers |
|---|---|
| `batch1_results.md`, `batch2_results.md`, `batch3_results.md` | pipeline results across 3 test data batches (inserts, updates, deletes, late and bad data) |
| `auto_cdc_results.md` | AUTO CDC pipeline version |
| `cicd_setup.md` | GitHub Actions + bundle deployment with a service principal |
| `servicenow_integration.md` | ServiceNow incident creation via the outbox |
| `outbox_showcase.ipynb`, `.html`, `outbox_showcase_results.md` | proof that re-runs create no duplicate incidents |
| `aws_s3_external_setup.md` | own S3 storage, external tables, Athena via Glue crawlers, daily Lambda check, gotchas |
| `athena_ddl.sql` | Athena setup notes and the validation query |
| `dbt_integration.md` | dbt project, job task, access control, comparison with the notebooks |
| `mcp_phase1_results.md` | MCP server tools, permissions and live test results |

## 5. How it was validated

| Check | Result |
|---|---|
| Batch tests (3 batches) | expected row counts and SCD2 history after each batch |
| Outbox idempotency | re-running after a successful send creates 0 duplicate incidents |
| dbt vs notebooks | identical silver readings (0 rows differ both ways), 21/21 device states, same health status |
| S3 job | all 7 tasks SUCCESS (run 1493667954476), dbt build 17/17 PASS |
| Athena | all 10 table row counts match Databricks (2026-12-15) |
| Daily Lambda | first email "Athena validation: PASS" with all 10 tables matching |
| MCP server | all 3 tools correct through the live endpoint (2026-12-15) |

Ongoing checks:
- **Databricks health check** (daily, emailed): job and task status, duplicates,
  SCD2 current rows, outbox status, dbt parity, and row/column counts and S3
  paths of the Athena tables.
- **AWS Lambda** (daily, emailed via SNS): runs the count query in Athena and
  reports PASS / CHANGED / NEEDS ATTENTION / FAILED.
- **Data Quality Monitoring** (Databricks anomaly detection on bronze, silver,
  gold, dbt_silver and dbt_gold): learns each table's normal update pattern and row volume, flags
  stale or incomplete tables, and emails when a table becomes unhealthy.

## 6. Operating it

| Task | How |
|---|---|
| Run the S3 pipeline | runs daily at 7:00 AM Central; for an extra run, Jobs, `telemetry-cdc-s3-prod`, **Run now** |
| Deploy code changes | push to `main`; GitHub Actions tests, validates and deploys the bundle |
| Demo the MCP server | `databricks apps start mcp-telemetry-ops`, test, then `databricks apps stop mcp-telemetry-ops` |
| Re-register Athena tables after a schema change | re-run that layer's Glue crawler |
| Pause daily costs | set `pause_status: PAUSED` in `resources/job.yml` and `resources/job_s3.yml` and push (the bundle jobs are UI-locked); pause `telemetry-auto-cdc-daily` |

Cost notes: jobs and the warehouse are serverless and stop when idle. The app
costs about $0.20/hour only while running. The AWS side costs well under a cent
a month.

## 7. Key lessons

- IAM trust policies for Unity Catalog need the account id as external id and a
  self-assume statement.
- Athena DDL can't register Delta tables that use deletion vectors (reader v3);
  Glue crawlers can, and Athena queries read them fine.
- Objects created by one principal can't be replaced by another without MANAGE;
  let the job's service principal own its outputs.
- Databricks Apps accept only OAuth tokens and run as their own service principal.

## 8. Known gaps (to work on later)

| Gap | Risk | Planned fix and test |
|---|---|---|
| **Crash mid-send** | `07_send_servicenow` POSTs the incident, then marks the outbox row SENT. If the job dies in between, the row stays PENDING and the next run creates a **duplicate** ServiceNow incident. `FAILED_*` rows are also never retried. | Before each POST, look up the incident by `correlation_id` (= `incident_key`) and skip the POST if found; retry `FAILED_*` rows. Test: raise an error right after the POST, re-run, count incidents (expect 2 before the fix, 1 after). |
| **Stale data** | The daily Lambda and Databricks health check report PASS/HEALTHY even if the pipeline hasn't run for days (they compare counts, not freshness). | Partly covered: Data Quality Monitoring now checks freshness and completeness on bronze, silver and gold (enabled 2026-12-16), but needs several runs of history before it can judge freshness. Still to do: add a freshness check (newest bronze `_ingest_ts`, time since the last successful run) to the Lambda and health check, and report STALE past a threshold such as 26 hours. |
| **Volume** | All tests used small data (about 740 readings). Runtime and cost at scale are unknown. | Add a scale option to `01_generate_data`, run one large batch (for example 1M readings), and record runtime per task and DBUs. |

## 9. Next steps

- **Phase 2:** an agent with a chat UI that uses the MCP tools and asks for human
  approval before repairing or re-running the S3 job.
- **Phase 3:** approval-gated sending of pending incidents to ServiceNow.
- **Later:** a reusable pack to onboard any new dataset for CDC (ingest,
  validation and promotion to production) with one click.
