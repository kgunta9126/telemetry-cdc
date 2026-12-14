-- Rolling 30-minute features (5-event window), like notebook 05.
select
    r.device_id,
    d.store_id,
    d.equipment_type,
    r.event_ts,
    r.temp_c,
    avg(r.temp_c) over w_latest5 as temp_avg_30m,
    r.temp_c - lag(r.temp_c) over w_ordered as temp_delta,
    avg(cast(r.door_open as int)) over w_latest5 as door_open_ratio_30m
from {{ ref('readings') }} r
join {{ ref('snap_dim_device') }} d
    on r.device_id = d.device_id and d.dbt_valid_to is null
window
    w_ordered as (partition by r.device_id order by r.event_ts),
    w_latest5 as (partition by r.device_id order by r.event_ts rows between 5 preceding and current row)
