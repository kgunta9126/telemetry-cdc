-- Device health: OK / AT_RISK / NO_SIGNAL, like notebook 05.
-- "Now" = latest event time in the data (simulated data).
with data_now as (
    select max(event_ts) as data_now from {{ ref('readings') }}
),

latest as (
    select *
    from {{ ref('device_features') }}
    qualify row_number() over (partition by device_id order by event_ts desc) = 1
),

thresholds (equipment_type, max_temp) as (
    values ('cooler', 5.0), ('freezer', -12.0), ('coffee', 96.0),
           ('fountain', 5.0), ('hvac', 27.0)
),

errors as (
    select r.device_id, count(*) as errors_last_hour
    from {{ ref('readings') }} r
    cross join data_now n
    where r.error_code is not null
      and r.event_ts >= n.data_now - interval 1 hour
    group by r.device_id
)

select
    l.device_id,
    l.store_id,
    l.equipment_type,
    l.event_ts as last_seen,
    l.temp_avg_30m,
    t.max_temp,
    coalesce(e.errors_last_hour, 0) as errors_last_hour,
    l.temp_avg_30m > t.max_temp as anomaly,
    l.event_ts < n.data_now - interval 30 minutes as silent,
    case
        when l.event_ts < n.data_now - interval 30 minutes then 'NO_SIGNAL'
        when l.temp_avg_30m > t.max_temp or coalesce(e.errors_last_hour, 0) > 0 then 'AT_RISK'
        else 'OK'
    end as health_status
from latest l
join thresholds t on l.equipment_type = t.equipment_type
left join errors e on l.device_id = e.device_id
cross join data_now n
