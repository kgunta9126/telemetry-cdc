-- Current state per device: latest record wins, deletes (op = 'D') drop the device.
-- The snapshot then tracks SCD2 changes on the TRACK columns.
with ranked as (
    select
        device_id,
        store_id,
        equipment_type,
        firmware,
        status,
        op,
        cast(updated_ts as timestamp) as updated_ts,
        row_number() over (
            partition by device_id
            order by cast(updated_ts as timestamp) desc, _ingest_ts desc
        ) as rn
    from {{ source('bronze', 'devices_raw') }}
)
select device_id, store_id, equipment_type, firmware, status, updated_ts
from ranked
where rn = 1 and op <> 'D'
