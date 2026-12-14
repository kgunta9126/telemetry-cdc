# Idempotent Incident Outbox — results

Results from `reports/outbox_showcase.ipynb` (executed 2026-12-13), also available
as the rendered page `reports/outbox_showcase.html`.

Incidents in `gold.incident_outbox` are keyed on device + health status + incident
day, so re-runs never create duplicate ServiceNow tickets.

## Incident outbox

| device_id | store_id | health_status | incident_key | send_status | created_at |
|---|---|---|---|---|---|
| D005 | S01 | NO_SIGNAL | 294edd6fd42d... | SENT | 2026-12-13 08:50 |
| D010 | S01 | AT_RISK | 109cc9c17f5d... | SENT | 2026-12-13 09:18 |
| D011 | S02 | NO_SIGNAL | 081b29552a74... | SENT | 2026-12-13 09:18 |

## Idempotency check — what a re-run would insert

| outbox_rows | distinct_incident_keys | sent_to_servicenow | new_rows_on_rerun |
|---|---|---|---|
| 3 | 3 | 3 | **0** |

A pipeline re-run recomputes the same `incident_key` hashes, the outbox MERGE
matches them all, and **0 new rows** are inserted — no duplicate ServiceNow
incidents are ever created.
