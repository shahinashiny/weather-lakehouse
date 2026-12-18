{{ config(materialized='table', table_type='iceberg', format='parquet') }}

select
    country_code,
    country_name
from {{ source('silver', 'silver_countries') }}
