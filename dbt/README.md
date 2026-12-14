# dbt trial - telemetry transformations in dbt Core

A side-by-side dbt Core implementation of the notebook pipeline
(silver + gold only). It writes ONLY to its own schemas -
`telemetry_ext.dbt_silver` and `telemetry_ext.dbt_gold` - and never touches
the existing `silver` / `gold` tables, so the running jobs are unaffected.

## Layout

| dbt object | Replaces notebook | Notes |
|---|---|---|
| `snapshots/snap_dim_device.sql` | 03_silver_scd2 | dbt snapshot SCD2 (check strategy on the tracked columns) |
| `models/silver/readings.sql` | 04_silver_readings | incremental MERGE, unique key (device_id, event_ts) - dedup for free |
| `models/silver/readings_quarantine.sql` | 04 (quarantine branch) | recomputed table (the notebook version is append-only) |
| `models/gold/device_features.sql` | 05_gold_health | rolling window features |
| `models/gold/device_health.sql` | 05_gold_health | OK / AT_RISK / NO_SIGNAL |
| `models/gold/incident_outbox.sql` | 06_outbox | incremental MERGE on incident_key, so SENT rows survive re-runs |

Bronze ingestion (02_bronze_autoloader) and ServiceNow posting (07) stay
outside dbt - dbt is batch-only.

## Running (manual - nothing is scheduled)

```bash
pip install dbt-databricks
export DBT_ACCESS_TOKEN=<your Databricks access token>
dbt build --profiles-dir .
```

`dbt build` = snapshots + models + tests in dependency order. Compare the
dbt output against the notebook pipeline:

```sql
-- row-for-row diff, should return 0 rows
SELECT * FROM telemetry_ext.dbt_silver.readings
EXCEPT SELECT * FROM telemetry_ext.silver.readings;
```

Note the snapshot's history columns (`dbt_valid_from` / `dbt_valid_to`)
differ from the notebook SCD2 columns (`effective_ts` / `end_ts` /
`is_current`); compare current rows with `dbt_valid_to IS NULL`.

## Semantic differences vs the notebook pipeline (intentional)

- `dim_device` late-record protection is handled by the staging view
  keeping the latest record per device; the snapshot tracks changes via
  `store_id, equipment_type, firmware, status`.
- Quarantine is a recomputed snapshot, not append-only audit.

## Troubleshooting first runs

| Error | Cause | Fix |
|---|---|---|
| `Env var required but not provided: 'DBT_ACCESS_TOKEN'` | token not set in this shell | `export DBT_ACCESS_TOKEN=dapi...` in the SAME terminal before `dbt build` (env vars do not persist across terminals) |
| `The config auth_type must be one of oauth, env-oidc, or file-oidc when not using an access token` | token set to an empty string | set the real token, or unset the variable entirely |

Verified with dbt 1.12.7 / dbt-databricks 1.13.1: the project parses cleanly
(6 models, 1 snapshot, 10 data tests, 2 sources). Only auth blocks the build.
