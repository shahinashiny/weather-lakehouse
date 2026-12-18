{{ config(materialized='table', table_type='iceberg', format='parquet') }}

select
    s.station_id,
    s.country_code,
    c.country_name,
    s.station_name,
    s.latitude,
    s.longitude,
    s.elevation_m,
    s.state_code,
    s.gsn_flag,
    s.hcn_crn_flag,
    s.wmo_id
from {{ source('silver', 'silver_weather_stations') }} s
left join {{ source('silver', 'silver_countries') }} c
    on s.country_code = c.country_code
