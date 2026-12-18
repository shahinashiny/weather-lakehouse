{{ config(materialized='table', table_type='iceberg', format='parquet') }}

select
    run_id,
    cast(run_date as date) as run_date,
    status,
    observation_files_count,
    rows_after_deduplication,
    accepted_rows,
    quarantined_rows,
    quarantine_rate,
    created_at
from {{ source('silver', 'pipeline_runs') }}
