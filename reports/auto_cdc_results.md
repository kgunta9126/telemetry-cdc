# AUTO CDC Pipeline Results

Run date: 2026-12-13. Pipeline "Telemetry CDC AUTO CDC" (id ff8865ba-4f99-4b86-b0c5-ec9b0b4d94b5), source `src/pipeline_auto_cdc.py`, publishing to catalog `telemetry`, schema `silver`. This is the final step of the README walkthrough: the same SCD2 device dimension built with AUTO CDC (Lakeflow Spark Declarative Pipeline) instead of manual Delta MERGE, so the two implementations can be compared.

## Run summary

- Dry run (validation): COMPLETED.
- Pipeline update: COMPLETED (update id 0c679d39-0248-42e9-9a0c-c4415ad052ea).
- Datasets created: `telemetry.silver.dim_device_auto` (streaming table, SCD2 via AUTO CDC) and `telemetry.silver.readings_clean` (streaming table with the `valid_temp` expectation).

## Pipeline run DAG

`telemetry_auto_cdc_pipeline` (id `ff8865ba-4f99-4b86-b0c5-ec9b0b4d94b5`), run via `telemetry-auto-cdc-daily` job (id `291482110574706`), last run SUCCESS 43s:

```mermaid
flowchart LR
    subgraph Source["Bronze (source)"]
        DR[bronze.devices_raw]
        RR[bronze.readings_raw]
    end

    subgraph Pipeline["AUTO CDC Pipeline (serverless, Photon)"]
        AC[APPLY CHANGES\ndim_device_auto\nSCD2 type 2\nkeyed on device_id\nsequenced by updated_ts]
        RC[readings_clean\nstreaming table\nexpectation: valid_temp]
    end

    subgraph Silver["Silver (output)"]
        DA[dim_device_auto\n30 rows / 21 current]
        CL[readings_clean\n737 rows]
        DR2[dropped rows\n2 bad-temp rows]
    end

    DR --> AC --> DA
    RR --> RC
    RC -->|pass| CL
    RC -.->|fail valid_temp| DR2
```

![telemetry_auto_cdc_pipeline DAG](../docs/images/auto_cdc_dag.png)

## Validation results (vs README expected)

| Check | Result | Expected | Status |
| --- | --- | --- | --- |
| 08_validate cell 4: current `dim_device` EXCEPT `dim_device_auto` | 0 rows | 0 rows (both implementations agree on current state) | PASS |
| `dim_device_auto` current devices | 21 (all `__END_AT IS NULL`) | 21 | PASS |
| `dim_device_auto` total history rows | 30 | see note below | PASS (with semantics difference) |
| `readings_clean` rows | 737 (739 ingested minus 2 dropped by `valid_temp`) | bad temp rows dropped | PASS |
| `readings_clean` distinct devices | 22 | all devices in bronze readings | PASS |

## History semantics difference (expected, not a bug)

`dim_device_auto` holds 30 history rows vs `dim_device`'s 28. The two extra versions:

- **D001 firmware 0.9** (2026-12-01 08:30): the late update that the MERGE implementation rejected (older than the then-current version). AUTO CDC sequences every event by `updated_ts`, so it applies the late record as a real historical version, later closed by the 1.1 update.
- **D003 firmware 1.1** (2026-12-02 08:00-08:05): the in-batch intermediate change that MERGE collapsed via latest-per-key dedupe. AUTO CDC applies both events in sequence, keeping the 5-minute 1.1 version.

The current-state comparison (cell 4) is the README's pass criterion and returns 0 rows: both implementations end with the same 21 devices on the same firmware and status. The MERGE path adds stricter handling (late-record protection, in-batch dedupe) that AUTO CDC does not attempt by design.

## AUTO CDC configuration used

- Keys: `device_id`; sequenced by `updated_ts`.
- `apply_as_deletes`: `op = 'D'` (D020's delete correctly closed its history).
- `except_column_list`: `op`, `_ingest_ts`, `_source_file`, `_rescued_data`.
- `stored_as_scd_type=2` — validity columns `__START_AT` / `__END_AT`.

## Validation script

Run this in a SQL cell or `src/08_validate.sql` after any pipeline update to confirm the two implementations agree on current state and check row counts:

```sql
-- Cell 4: current-state equivalence check (should return 0 rows)
-- Any row here means AUTO CDC and MERGE disagree on a device's current state.
SELECT device_id, device_type, store_id, firmware_version, status, updated_ts
FROM telemetry.silver.dim_device
WHERE is_current = TRUE
EXCEPT
SELECT device_id, device_type, store_id, firmware_version, status, updated_ts
FROM telemetry.silver.dim_device_auto
WHERE __END_AT IS NULL;

-- Row counts: auto CDC has 2 more history rows than MERGE (expected -- see semantics note above)
SELECT
  'dim_device (MERGE)'   AS impl,
  COUNT(*)               AS total_rows,
  SUM(CASE WHEN is_current     THEN 1 ELSE 0 END) AS current_rows
FROM telemetry.silver.dim_device
UNION ALL
SELECT
  'dim_device_auto (AUTO CDC)',
  COUNT(*),
  SUM(CASE WHEN __END_AT IS NULL THEN 1 ELSE 0 END)
FROM telemetry.silver.dim_device_auto;

-- readings_clean: should be 737 rows (739 ingested minus 2 bad-temp rows dropped by expectation)
SELECT COUNT(*) AS readings_clean_rows FROM telemetry.silver.readings_clean;
```

Expected output after all 3 batches:

| Query | Expected |
|---|---|
| EXCEPT (cell 4) | 0 rows |
| dim_device total / current | 28 / 21 |
| dim_device_auto total / current | 30 / 21 |
| readings_clean | 737 rows |

## Notes

- The pipeline library references the notebook `src/pipeline_auto_cdc` (in the Git folder, the repo's `.py` source is stored as a notebook without the extension; a file-library path with `.py` fails with LIBRARY_FILE_NOT_FOUND).
- The pipeline object is at `/telemetry-cdc/Telemetry CDC AUTO CDC` in the workspace.
- The pipeline is scheduled via the [telemetry-auto-cdc-daily](#job-291482110574706) job (daily at 6 AM UTC, incremental updates only — `full_refresh: false`).
