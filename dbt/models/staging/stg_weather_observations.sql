{{ config(materialized='view') }}

select
    station_id,
    cast(observation_date as date) as observation_date,
    element,
    cast(value as double) as value,
    value_unit,
    cast(data_value_int as integer) as data_value_int,
    m_flag,
    q_flag,
    s_flag,
    obs_time,
    country_code,
    cast(source_year as integer) as source_year,
    cast(year as integer) as year,
    cast(month as integer) as month,
    ingested_at
from {{ source('silver', 'silver_weather_observations') }}
where element in ('TMAX', 'TMIN', 'PRCP', 'SNOW', 'SNWD')
