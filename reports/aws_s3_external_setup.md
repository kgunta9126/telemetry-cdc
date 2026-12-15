# External storage on own AWS S3 — full setup notes

This report documents every external component created on the user's own AWS account
and S3 bucket, why it exists, and how the pieces connect. The original `telemetry`
catalog is a Databricks-managed catalog (`MANAGED_CATALOG`) whose data lives in a
Databricks-owned bucket (`dbstorage-prod-jnywd`) — invisible in the user's AWS S3
console. Everything below was created so the same lakehouse also lives in **our own
S3 bucket, with human-readable paths**, while the prod job stays pointed at it.

## 1. AWS side

| Component | Value |
|---|---|
| AWS account | `207534072608` |
| S3 bucket | `s3://telemetry-cdc-lakehouse` (region `us-west-2`, same as the metastore) |
| IAM role | `arn:aws:iam::207534072608:role/databricks-uc-telemetry-role` |

### IAM role configuration (in AWS Console)

**Trust policy** — two statements are REQUIRED; missing the second cost us several
403 retries:

- Statement 1 trusts the Databricks UC master role:
  `arn:aws:iam::414351767826:role/unity-catalog-prod-UCMasterRole-14S5ZJVKOTYTL`
- Statement 2 is a **self-assume-role** statement: the role must trust itself
  (`arn:aws:iam::207534072608:role/databricks-uc-telemetry-role`).
- Both carry `sts:ExternalId` = the **Databricks account id**
  (`4e5ac07e-5a92-4354-ad26-aced9b0220ec`), NOT the metastore id — another
  gotcha: the external id returned by credential creation is the account id.

**Permissions policy** (inline) — S3 read/write/list/delete on the bucket and
everything under it:

```
s3:GetObject, s3:PutObject, s3:DeleteObject, s3:ListBucket, s3:GetBucketLocation
on arn:aws:s3:::telemetry-cdc-lakehouse and arn:aws:s3:::telemetry-cdc-lakehouse/*
```

## 2. Databricks side (Unity Catalog)

Created via the Unity Catalog REST API / SQL:

| Object | Name | Detail |
|---|---|---|
| Storage credential | `telemetry-cdc-s3-credential` | backed by the IAM role above |
| External location | `telemetry-cdc-lakehouse` | `s3://telemetry-cdc-lakehouse` |
| Catalog | `telemetry_ext` | `MANAGED LOCATION 's3://telemetry-cdc-lakehouse/'` |
| Schemas | `bronze`, `silver`, `gold`, `raw` | under `telemetry_ext` |
| External volumes | `telemetry_ext.raw.landing`, `telemetry_ext.raw.checkpoints` | at `raw/landing`, `raw/checkpoints` |

Credential validation (`validate-storage-credentials`) passes all 8 checks:
READ, WRITE, LIST, DELETE, PATH_EXISTS, ASSUME_ROLE, SELF_ASSUME_ROLE,
EXTERNAL_ID_CONDITION.

## 3. Bucket layout (human-readable paths)

```
s3://telemetry-cdc-lakehouse/
├── bronze/
│   ├── devices_raw/            31 rows
│   └── readings_raw/           739 rows
├── silver/
│   ├── dim_device/             28 rows (SCD2, identity keys 1-28)
│   ├── dim_device_auto/        30 rows (AUTO CDC snapshot copy)
│   ├── readings/               732 rows
│   ├── readings_clean/         737 rows
│   └── readings_quarantine/    4 rows (2 copied + 2 re-quarantined by first S3 job run)
├── gold/
│   ├── device_features/       720 rows
│   ├── device_health/         21 rows
│   └── incident_outbox/        3 rows (all SENT)
├── raw/
│   ├── landing/                new JSON files land here (devices/, readings/)
│   │   └── archive/            historical source JSON (outside Auto Loader paths)
│   └── checkpoints/           streaming checkpoints
└── __unitystorage/            leftover managed-storage root — safe to ignore
```

All 10 tables are **EXTERNAL Delta tables** — a `DESCRIBE DETAIL` on each confirms
the readable `location`, and row counts were verified equal to the `telemetry`
catalog after the copy.

Key differences from the first (managed) copy attempt, which used UUID folders
under `__unitystorage/catalogs/<uuid>/tables/<uuid>/`: external tables with an
explicit `LOCATION` give readable paths at the cost of self-managed storage paths.

## 4. How the data was copied

- Plain Delta tables: `CREATE TABLE ... USING DELTA LOCATION '<path>' AS SELECT`
  (CTAS from the source catalog).
- `dim_device` has `device_sk BIGINT GENERATED ALWAYS AS IDENTITY`. Explicit
  inserts into identity columns are blocked on serverless, so the table was
  created with the identity column and re-inserted **ordered by the original
  `device_sk`**, letting identity regenerate identical keys 1-28 (verified with a
  join on device_id + effective_ts: 0 mismatches on 28 rows).
- Streaming tables (`bronze.*`, `dim_device_auto`, `readings_clean`) cannot be
  `DEEP CLONE`d — CTAS snapshots them instead.
- Historical landing JSON was archived to `raw/landing/archive/` (Auto Loader only
  reads `landing/devices` and `landing/readings`, so the archive is never
  re-ingested and bronze stays free of duplicates).

## 5. How the jobs are organized

- Notebooks 02-07 take a `catalog` widget (default `telemetry`), so interactive
  runs are unchanged.
- **`telemetry-cdc-prod`** (`resources/job.yml`): the original scheduled job,
  restored to the `telemetry` catalog (Databricks-managed storage). Runs daily
  at 6 AM UTC.
- **`telemetry-cdc-s3-prod`** (`resources/job_s3.yml`): a SEPARATE job for the
  own-S3 pipeline — same 6 tasks, but every task passes
  `catalog: telemetry_ext`, so it reads/writes `s3://telemetry-cdc-lakehouse`.
  **Manual trigger only, no schedule.** Run it on demand from the Jobs UI
  ("Run now") or `databricks bundle run telemetry_cdc_s3_job -t prod`.
- The two jobs share the `telemetry_ext` tables and streaming checkpoints, so
  whichever runs continues the streams correctly.
- Fresh checkpoints in `raw/checkpoints` mean the first S3-job run reprocesses
  silver idempotently (MERGE / SCD2 logic deduplicates); the only expected side
  effect is `readings_quarantine` gaining duplicate quarantine rows (append-only
  table).
- The AUTO CDC pipeline still targets the `telemetry` catalog; `dim_device_auto`
  and `readings_clean` in `telemetry_ext` are static copies.

## 6. Verifying from the AWS console

1. S3 console -> bucket `telemetry-cdc-lakehouse` -> folders `bronze/`, `silver/`,
   `gold/`, `raw/` are visible directly at the root.
2. Each table folder contains `_delta_log/` (Delta transaction log) and
   `part-*.parquet` data files. Do not edit these directly — always go through
   the Unity Catalog table names.
3. To add new data: upload JSON to `/Volumes/telemetry_ext/raw/landing/devices/`
   or `.../readings/`, or drop files into the same S3 prefixes.

## 7. Querying from Amazon Athena

Because the tables are external Delta tables in our own bucket, Athena can read
them directly (native Delta Lake support, no copy or export). Setup notes and the
validation query are in [athena_ddl.sql](athena_ddl.sql).

**Status: validated 2026-12-15.** All 10 Athena row counts match Databricks.

**Approach chosen:** native Delta reads registered in the AWS Glue Data Catalog.
The alternative, Glue catalog federation to Unity Catalog, would keep UC
governance but requires UniForm (Iceberg metadata), which typically means
disabling deletion vectors, so it was not used.

**Compatibility:** all 10 tables are Delta reader v3 / writer v7 with
`deletionVectors` enabled (`dim_device` also has `identityColumns`). Athena
queries read Delta up to reader v3, including deletion vectors, but Athena
**DDL** (`CREATE EXTERNAL TABLE ... 'table_type'='DELTA'`) only registers tables
with reader version 1 or lower. So the tables are registered with **AWS Glue
crawlers** instead of DDL, and the Databricks tables stay unchanged.

| Item | Value |
|---|---|
| Athena workgroup | `primary`, engine version 3, Athena managed query results (kept 24 h) |
| Region | `us-west-2` (same as the bucket) |
| Glue databases | `telemetry_bronze`, `telemetry_silver`, `telemetry_gold` |
| Glue IAM role | `AWSGlueServiceRole-telemetry`: managed `AWSGlueServiceRole` + read-only inline policy `telemetry-bronze-s3-access` (`s3:GetObject` on `bronze/*`, `silver/*`, `gold/*`; `s3:ListBucket` limited to those prefixes) |
| Crawlers | `telemetry-bronze-crawler`, `telemetry-silver-crawler`, `telemetry-gold-crawler`: Delta Lake source, Create Native tables on, write manifest off, on demand |

**Steps:**

1. In Athena (region `us-west-2`, workgroup `primary`), run the 3
   `CREATE DATABASE` statements in `athena_ddl.sql`.
2. Create the IAM role above. `s3:PutObject` is not needed, because it is only
   used when write manifest is enabled.
3. Create the three crawlers, one per layer, each pointing at that layer's table
   folders and targeting that layer's Glue database. Run each once: 2 bronze,
   5 silver and 3 gold tables. Column counts matched Databricks for all 10.
4. Run the validation query at the end of `athena_ddl.sql`. Result on
   2026-12-15: devices_raw 31, readings_raw 739, dim_device 28,
   dim_device_auto 30, readings 732, readings_clean 737, readings_quarantine 4,
   device_features 720, device_health 21, incident_outbox 3, all equal to
   Databricks.

**Limitations and behavior:**

- Read-only from Athena: no `INSERT` / `UPDATE` / `DELETE`, no time travel.
  All writes stay in Databricks (the `telemetry-cdc-s3-prod` job).
- Athena reads the latest Delta log, so each job run is visible immediately with
  no refresh and no re-crawl. If a table's schema changes in Databricks or a new
  table is added, re-run that layer's crawler.
- Unity Catalog permissions do not apply in Athena; access is controlled by IAM
  on the bucket.

### Daily Athena check (emailed)

An AWS Lambda re-runs the validation query in Athena every day and emails the
result, which proves on an ongoing basis that Athena itself (not just Databricks)
still reads the tables. Code: [aws/athena_validation_lambda.py](../aws/athena_validation_lambda.py).

| Piece | Value |
|---|---|
| SNS topic | `telemetry-athena-validation`, email subscription (confirmed) |
| Lambda | `telemetry-validation-report`, Python 3.12, timeout 180 s, env `SNS_TOPIC_ARN` = the topic ARN (not the subscription ARN) |
| IAM role | `telemetry-validation-lambda-role`: `AWSLambdaBasicExecutionRole` + inline `telemetry-validation-lambda-policy` (Athena query on workgroup `primary`; Glue read on `telemetry_*`; S3 `GetObject` and prefix-limited `ListBucket` on bronze/silver/gold; `sns:Publish` on the topic only) |
| Schedule | EventBridge Scheduler `telemetry-athena-validation-daily`, cron `50 7 * * ? *`, America/Chicago, target the Lambda |

The Lambda compares each count with the 2026-12-15 baseline and sets the email
subject:

| Subject | Meaning |
|---|---|
| PASS | all 10 counts equal the baseline |
| CHANGED | counts grew after new data, or a recomputed gold table shrank (expected) |
| NEEDS ATTENTION | a table is missing or empty, or an append-only table (`devices_raw`, `readings_raw`, `readings`) shrank |
| FAILED | the Athena query failed; the email includes the error |

Verified 2026-12-15: a manual test invocation emailed **Athena validation: PASS**
with all 10 tables matching. The logic was also unit-tested with stubbed Athena
and SNS clients for all four outcomes. Cost is well under a cent a month.

This complements the Databricks-side daily health check (a scheduled Genie Code
task), which checks the job runs, data integrity, dbt parity and the same 10
tables' row/column counts and S3 locations from Databricks.

## 8. Gotchas learned (in retry order)

1. IAM role needs a **permissions policy** on the bucket (first 403) — trust
   alone is not enough.
2. The trust policy external id is the **account id**, not the metastore id
   (second 403 — ASSUME_ROLE check failed).
3. The trust policy needs a **self-assume-role statement** in addition to the
   UC master role principal (third 403).
4. Managed tables live under UUID paths (`__unitystorage/...`) — readable paths
   require external tables with explicit `LOCATION`.
5. `DEEP CLONE` is not supported on streaming tables.
6. `DROP TABLE` on an external table leaves the files; clear the directory before
   recreating with a schema (schema-mismatch error otherwise).
7. Explicit identity-column inserts are blocked on serverless; ordered
   re-insertion regenerates identical keys.
8. Athena `CREATE EXTERNAL TABLE ... TBLPROPERTIES ('table_type'='DELTA')` fails
   for these tables: Athena DDL only accepts Delta reader version 1 or lower, and
   deletion vectors make them reader v3. Register them with Glue crawlers
   (Delta Lake source, Create Native tables) instead. Athena queries still read
   reader v3.
9. The Lambda's 3-second default timeout is too short for an Athena query; set
   it to 2-3 minutes. Publish to the SNS **topic** ARN: the ARN ending in
   `:<uuid>` is the subscription, and publishing to it fails.
