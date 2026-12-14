{% snapshot snap_dim_device %}

{{
  config(
    target_schema='dbt_silver',
    unique_key='device_id',
    strategy='check',
    check_cols=['store_id', 'equipment_type', 'firmware', 'status'],
    updated_at='updated_ts',
    invalidate_hard_deletes=True
  )
}}

select device_id, store_id, equipment_type, firmware, status, updated_ts
from {{ ref('stg_devices') }}

{% endsnapshot %}
