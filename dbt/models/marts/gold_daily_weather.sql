{{
  config(
    materialized='incremental',
    table_type='iceberg',
    format='parquet',
    incremental_strategy='merge',
    unique_key=['station_id', 'observation_date'],
    partitioned_by=['year', 'month']
  )
}}

select
    station_id,
    observation_date,
    max(case when element = 'TMAX' then value end) as max_temp_c,
    max(case when element = 'TMIN' then value end) as min_temp_c,
    max(case when element = 'PRCP' then value end) as rainfall_mm,
    max(case when element = 'SNOW' then value end) as snowfall_mm,
    max(case when element = 'SNWD' then value end) as snow_depth_mm,
    max(country_code) as country_code,
    year(observation_date) as year,
    month(observation_date) as month,
    max(ingested_at) as ingested_at
from {{ ref('fact_weather_observations') }}
{% if is_incremental() %}
where ingested_at >= coalesce((select max(ingested_at) from {{ this }}), timestamp '1900-01-01 00:00:00')
{% endif %}
group by station_id, observation_date
