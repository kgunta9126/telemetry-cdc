{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='incident_key'
) }}

-- Idempotent outbox like notebook 06: the MERGE on incident_key never
-- duplicates rows, and existing rows (e.g. SENT) are left untouched.
select
    sha2(concat_ws('|', device_id, health_status,
                   cast(to_date(last_seen) as string)), 256) as incident_key,
    device_id,
    store_id,
    health_status,
    format_string('%s %s at store %s: %s',
                  equipment_type, device_id, store_id, health_status) as short_description,
    'PENDING' as send_status,
    current_timestamp() as created_ts
from {{ ref('device_health') }}
where health_status <> 'OK'
