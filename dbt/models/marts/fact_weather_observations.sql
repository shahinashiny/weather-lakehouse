{{
  config(
    materialized='incremental',
    table_type='iceberg',
    format='parquet',
    incremental_strategy='merge',
    unique_key=['station_id', 'observation_date', 'element'],
    partitioned_by=['year', 'month']
  )
}}

select
    station_id,
    observation_date,
    element,
    value,
    value_unit,
    country_code,
    source_year,
    year,
    month,
    ingested_at
from {{ ref('stg_weather_observations') }}
{% if is_incremental() %}
where ingested_at >= coalesce((select max(ingested_at) from {{ this }}), timestamp '1900-01-01 00:00:00')
{% endif %}
