-- Recomputed quarantine snapshot (the notebook version is append-only audit).
with src as (
    select
        device_id,
        cast(event_ts as timestamp) as event_ts,
        cast(temp_c as double) as temp_c,
        compressor_on,
        door_open,
        error_code,
        _source_file
    from {{ source('bronze', 'readings_raw') }}
    where temp_c is null or cast(temp_c as double) not between -40 and 120
)
select
    device_id, event_ts, temp_c, compressor_on, door_open, error_code,
    _source_file,
    'temp_c missing or out of range' as reason,
    current_timestamp() as quarantined_ts
from src
qualify row_number() over (partition by device_id, event_ts order by event_ts) = 1
