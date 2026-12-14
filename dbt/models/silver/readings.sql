{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['device_id', 'event_ts']
) }}

-- Dedup on (device_id, event_ts) + quarantine filter, like notebook 04.
-- The merge unique key gives insert-only MERGE semantics for free.
with src as (
    select
        device_id,
        cast(event_ts as timestamp) as event_ts,
        cast(temp_c as double) as temp_c,
        compressor_on,
        door_open,
        error_code,
        _ingest_ts
    from {{ source('bronze', 'readings_raw') }}
    {% if is_incremental() %}
    -- only rows newer than what silver already has
    where cast(event_ts as timestamp) > (
        select coalesce(max(event_ts), timestamp '1900-01-01') from {{ this }}
    )
    {% endif %}
),

deduped as (
    select *
    from src
    qualify row_number() over (
        partition by device_id, event_ts
        order by _ingest_ts desc
    ) = 1
)

select device_id, event_ts, temp_c, compressor_on, door_open, error_code
from deduped
where temp_c is not null and temp_c between -40 and 120
