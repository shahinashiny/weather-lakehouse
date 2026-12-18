{{ config(materialized='table', table_type='iceberg', format='parquet') }}

select distinct
    observation_date as date_key,
    year(observation_date) as year,
    quarter(observation_date) as quarter,
    month(observation_date) as month,
    date_format(observation_date, '%M') as month_name,
    day_of_month(observation_date) as day_of_month,
    day_of_week(observation_date) as day_of_week
from {{ ref('stg_weather_observations') }}
where observation_date is not null
