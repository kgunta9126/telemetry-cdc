# Telemetry CDC First Run: Batch 1 Validation Results

The first batch loaded cleanly through the bronze-to-silver stages. The device dimension holds 20 current devices, the readings table holds 240 rows, and none were quarantined. The AUTO CDC comparison has not been run yet, so that check is still open.

Source: `src/08_validate.sql`, run 2026-12-13.

## Results of the first run

| Check | Result | Status |
| --- | --- | --- |
| Device dimension rows (total / current) | 20 / 20 | Loaded as expected for a first batch |
| Readings loaded | 240 | Loaded |
| Readings quarantined | 0 | No rejects |
| Change feed on device dimension | 20 inserts, 0 updates or deletes | Consistent with a first batch |
| AUTO CDC vs MERGE comparison | Not yet run | Open |

## Device dimension (SCD2)

`telemetry.silver.dim_device` has 20 rows, and all 20 are flagged as current. No device has more than one version yet, which is what a first batch should produce.

Spot check of D001, D002, D003 and D020: each has a single open-ended version with firmware 1.0, status active, effective from 2026-12-01 08:00 UTC and no end timestamp. The check also listed D021, but no D021 row exists, which fits a 20-device dimension.

## Readings and quarantine

All 240 readings reached `telemetry.silver.readings`, and `telemetry.silver.readings_quarantine` is empty. No records were rejected by the quality rules in this batch.

## Change Data Feed

The change feed on `dim_device` lists 20 rows (D001 to D020), all inserts with firmware 1.0 and status active, in one commit (version 2). There are no updates or deletes, so no device has changed firmware or status yet.

## Open items

* The AUTO CDC vs MERGE comparison, which should return 0 rows once the pipeline has run, has not been executed.
* These results were not compared against the expected values in README.md. Compare them before signing off batch 1.
* Batches 2 and 3 have not been loaded, so history tracking (multiple versions per device) is untested.
