# dbt Integration — side-by-side dbt Core trial

Date: 2026-12-14

A [dbt Core](https://docs.getdbt.com/) implementation of the silver + gold
transforms now runs alongside the notebook pipeline, both locally (manual)
and as a task in the `telemetry-cdc-s3` job. It is fully isolated: it reads
`telemetry_ext.bronze` and writes only to `telemetry_ext.dbt_silver`,
`dbt_gold`, and `dbt_staging` — the existing `silver` / `gold` tables are
never touched.

## 1. Project layout (`dbt/`)

| dbt object | Replaces | Materialization |
|---|---|---|
| `models/staging/stg_devices.sql` | part of 03_silver_scd2 | view: latest record per device, `op <> 'D'` |
| `snapshots/snap_dim_device.sql` | 03_silver_scd2 | dbt snapshot: check strategy on `store_id, equipment_type, firmware, status`, hard deletes invalidated |
| `models/silver/readings.sql` | 04_silver_readings | incremental MERGE on `(device_id, event_ts)` — dedup comes free |
| `models/silver/readings_quarantine.sql` | 04 (quarantine branch) | table, recomputed (not append-only) |
| `models/gold/device_features.sql` | 05_gold_health | table: rolling 5-event window features |
| `models/gold/device_health.sql` | 05_gold_health | table: OK / AT_RISK / NO_SIGNAL |
| `models/gold/incident_outbox.sql` | 06_outbox | incremental MERGE on `incident_key` — idempotent, PENDING rows only |
| `schema.yml` tests | 08_validate | 10 dbt tests: not_null, unique device_id, unique incident_key |

Bronze ingestion (02_bronze_autoloader, streaming Auto Loader) and
ServiceNow posting (07) stay outside dbt — dbt is batch-only.

## 2. Job integration

`resources/job_s3.yml` adds a seventh task to `telemetry-cdc-s3-prod`
(job id 1002323786838530), after `send_servicenow`:

- `dbt_build` runs `dbt build --profiles-dir .` from the deployed `dbt/`
  folder against the Serverless Starter Warehouse
- `environments: dbt_env` installs `dbt-databricks` (first run of the
  environment takes ~2 min; the dbt build itself ~13 s)
- No credentials in the job: Databricks injects `DBT_ACCESS_TOKEN` for
  the run-as principal (telemetry-cicd service principal), which
  `profiles.yml` reads via `env_var`
- `databricks.yml` excludes `dbt/target` and `dbt/logs` from bundle sync

## 3. Access control

- Schemas `telemetry_ext.{dbt, dbt_silver, dbt_gold, dbt_staging}` are
  pre-created (the SP has no CREATE SCHEMA on the catalog)
- telemetry-cicd SP: USE SCHEMA, SELECT, MODIFY, CREATE TABLE on all four
  schemas (CREATE VIEW is not a valid schema privilege on this metastore
  privilege version 1.0)
- The dbt objects created by the job are owned by the SP;
  `kiranmai.gunta@gmail.com` has USE SCHEMA + SELECT for browsing
- Local manual runs use a personal access token in `DBT_ACCESS_TOKEN`
  (dev target) or OAuth M2M with `DATABRICKS_CLIENT_ID` /
  `DATABRICKS_CLIENT_SECRET` (sp target)

## 4. Verification — dbt vs notebook pipeline

Run 1493667954476 (all 7 tasks SUCCESS, dbt 17/17 PASS):

| Table | dbt rows | Notebook rows | Match |
|---|---|---|---|
| readings | 732 | 732 | identical (EXCEPT diff 0 both ways) |
| dim_device current | 21 | 21 | 21/21 identical state columns |
| readings_quarantine | 2 | 2 distinct (4 incl. re-run dupes) | same rows |
| device_features | 720 | 720 | same |
| device_health | 21 | 21 | 21/21 same health_status |
| incident_outbox | 2 PENDING | 3 SENT | see below |

Outbox difference is expected: only D010 (AT_RISK) and D011 (NO_SIGNAL)
are non-OK in current health in both pipelines; D005's NO_SIGNAL row is
a historical incident (created 2026-12-13, SENT, retained by the
notebook's insert-only merge). A second job run inserted 0 new rows —
the dbt pipeline is idempotent.

Snapshot history columns differ from the notebook SCD2 by design:
`dbt_valid_from` / `dbt_valid_to` instead of `effective_ts` / `end_ts` /
`is_current`; current rows are `dbt_valid_to IS NULL`.

## 5. Gotchas hit (and fixed)

1. **Env var required but not provided: 'DBT_ACCESS_TOKEN'** — dbt fails
   at parse time if the token env var is unset. Export the token in the
   same shell before `dbt build`. An empty value fails later with
   `auth_type must be one of oauth, env-oidc, file-oidc`.
2. **Token format** — a workspace personal access token starts with
   `dapi...`. Bare 32/64-char hex strings are OAuth secrets or unrelated
   keys and are rejected (401 as PAT, `invalid_client` as SP secret).
3. **UNRESOLVED_COLUMN `_ingest_ts`** — the readings model used the
   column in the dedup QUALIFY without selecting it in the src CTE
   (fixed in commit history).
4. **PERMISSION_DENIED MANAGE on stg_devices** — objects created by a
   manual user-run are owned by that user; the job's SP cannot
   `create or replace view` them. Fix: drop the manually created dbt
   objects and let the job's SP own everything.
5. **sync exclude** — `dbt/target` and `dbt/logs` must be excluded from
   bundle sync, otherwise local dbt build junk deploys with the bundle.

## 6. Running it

In the job (manual trigger, no schedule): Jobs > telemetry-cdc-s3-prod >
Run now. dbt output lands in the `dbt_*` schemas.

Locally:

```bash
pip install dbt-databricks
export DBT_ACCESS_TOKEN=dapi...   # or use the sp target with client credentials
cd dbt && dbt build --profiles-dir .
```

Comparison queries are in `dbt/README.md`.
