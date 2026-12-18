{{ config(materialized='table', table_type='iceberg', format='parquet') }}

select 'TMAX' as element, 'Maximum temperature' as element_name, 'C' as unit
union all select 'TMIN', 'Minimum temperature', '°C'
union all select 'PRCP', 'Precipitation', 'mm'
union all select 'SNOW', 'Snowfall', 'mm'
union all select 'SNWD', 'Snow depth', 'mm'
