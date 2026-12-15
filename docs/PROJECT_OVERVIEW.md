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
   **ServiceNow** exactly once (idempotent outbox pattern).
6. The same silver and gold logic also runs in **dbt Core**, and both versions
   produce identical results.
7. Data lives as external Delta tables on my own **S3** bucket and can be queried
   from **Amazon Athena**.
8. An **MCP server** gives AI agents read-only tools to check and diagnose the
   pipeline.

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
| Job | `telemetry-cdc-s3-prod` (1002323786838530) | `telemetry_ext` catalog on own S3, 7 tasks incl. `dbt_build`, manual trigger |
| Job | `telemetry-auto-cdc-daily` (291482110574706) | runs the AUTO CDC pipeline, daily 06:00 UTC |
| Pipeline | `telemetry_auto_cdc_pipeline` | AUTO CDC version of the silver layer |
| Catalog | `telemetry_ext` | schemas `raw`, `bronze`, `silver`, `gold`, plus `dbt`, `dbt_staging`, `dbt_silver`, `dbt_gold` |
| Storage | storage credential `telemetry-cdc-s3-credential`, external location `telemetry-cdc-lakehouse` | bucket `s3://telemetry-cdc-lakehouse` (us-west-2) |
| App | `mcp-telemetry-ops` | MCP server; kept **stopped** except for demos |
| SQL warehouse | Serverless Starter Warehouse | used by dbt and the MCP tools; auto-stops after 10 min |
| Service principal | `telemetry-cicd` | CI deploys and job runs (least privilege) |
| Scheduled task | S3 telemetry job health check | Genie Code, daily 7:41 AM Central, emailed |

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
| Outbox idempotency | re-running sends 0 duplicate incidents |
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

## 6. Operating it

| Task | How |
|---|---|
| Run the S3 pipeline | Jobs, `telemetry-cdc-s3-prod`, **Run now** |
| Deploy code changes | push to `main`; GitHub Actions tests, validates and deploys the bundle |
| Demo the MCP server | `databricks apps start mcp-telemetry-ops`, test, then `databricks apps stop mcp-telemetry-ops` |
| Re-register Athena tables after a schema change | re-run that layer's Glue crawler |
| Pause daily costs | pause the schedules of `telemetry-cdc-prod` and `telemetry-auto-cdc-daily` |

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

## 8. Next steps

- **Phase 2:** an agent with a chat UI that uses the MCP tools and asks for human
  approval before repairing or re-running the S3 job.
- **Phase 3:** approval-gated sending of pending incidents to ServiceNow.
- **Later:** a reusable pack to onboard any new dataset for CDC (ingest,
  validation and promotion to production) with one click.
