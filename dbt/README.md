# dbt Gold models

The dbt project uses the dbt-maintained `dbt-athena` adapter to materialize Iceberg tables through Athena engine v3 and Glue Catalog. The adapter runs in an isolated `/opt/dbt-venv` virtual environment in the local Airflow image to avoid mixing dbt dependencies with Airflow dependencies.

The dbt DAG copies `profiles.yml.example` to the ignored local `profiles.yml` on first run. For a manual run, copy it yourself, set `WEATHER_LAKE_BUCKET`, `ATHENA_S3_STAGING_DIR`, `AWS_REGION`, `ATHENA_WORKGROUP`, and `DBT_SCHEMA`, then run `dbt debug` and `dbt build --profiles-dir .`.

Incremental models use Iceberg `merge` strategy and stable business keys. The source Silver tables must already exist in Glue Catalog before dbt runs.


The monthly mart identifies station/month groups touched by recent daily changes, then recomputes each affected group from all daily rows in that month. This avoids replacing a complete monthly total with a partial result after a historical backfill. Singular SQL tests enforce the fact and daily table grains.
