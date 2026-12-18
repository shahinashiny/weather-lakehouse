"""DAG 3: Build Gold Iceberg marts with dbt-athena and execute dbt tests."""
from __future__ import annotations

import pendulum
from airflow.operators.bash import BashOperator
from alerting import publish_airflow_failure

from airflow import DAG

PROJECT_DIR = "/opt/airflow/project/dbt"

with DAG(
    dag_id="noaa_ghcn_gold_dbt",
    description="Build and test dbt Gold dimensional models on Athena/Iceberg",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-engineering", "retries": 1, "on_failure_callback": publish_airflow_failure},
    tags=["noaa", "dbt", "athena", "gold"],
) as dag:
    dbt_build = BashOperator(
        task_id="dbt_build_and_test",
        bash_command=(
            "set -euo pipefail; "
            f"cd {PROJECT_DIR}; "
            "if [ ! -f profiles.yml ]; then cp profiles.yml.example profiles.yml; fi; "
            "source /opt/dbt-venv/bin/activate; "
            "dbt deps --profiles-dir .; "
            "dbt build --profiles-dir . --target dev"
        ),
        env={"DBT_PROFILES_DIR": PROJECT_DIR},
        append_env=True,
    )
