{{
  config(
    materialized='incremental',
    table_type='iceberg',
    format='parquet',
    incremental_strategy='merge',
    unique_key=['station_id', 'year', 'month'],
    partitioned_by=['year']
  )
}}

-- Recompute complete station/month groups when any daily row in that group
-- changes. Filtering the aggregation to only newly ingested daily rows would
-- overwrite a monthly total with a partial-month result after a backfill.
with changed_months as (
    select distinct station_id, year, month
    from {{ ref('gold_daily_weather') }}
    {% if is_incremental() %}
    where ingested_at >= coalesce(
        (select max(ingested_at) from {{ this }}),
        timestamp '1900-01-01 00:00:00'
    )
    {% endif %}
),
daily_scope as (
    select d.*
    from {{ ref('gold_daily_weather') }} d
    inner join changed_months c
        on d.station_id = c.station_id
        and d.year = c.year
        and d.month = c.month
)
select
    d.station_id,
    max(d.country_code) as country_code,
    d.year,
    d.month,
    avg(d.max_temp_c) as avg_daily_max_temp_c,
    avg(d.min_temp_c) as avg_daily_min_temp_c,
    sum(d.rainfall_mm) as total_rainfall_mm,
    sum(d.snowfall_mm) as total_snowfall_mm,
    count_if(d.max_temp_c is not null or d.min_temp_c is not null) as temperature_observation_days,
    count(*) as days_with_any_record,
    max(d.ingested_at) as ingested_at
from daily_scope d
group by d.station_id, d.year, d.month
