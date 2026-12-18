"""DAG 2: Submit PySpark transformations to AWS Glue, then trigger dbt."""
from __future__ import annotations

import os

import pendulum
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from alerting import publish_airflow_failure

from airflow import DAG

REGION = os.environ.get("AWS_REGION", "us-east-1")
GLUE_JOB_NAME = os.environ.get("GLUE_JOB_NAME", "weather-lakehouse-transform-dev")
LAKE_BUCKET = os.environ.get("WEATHER_LAKE_BUCKET", "")
GLUE_DATABASE = os.environ.get("GLUE_DATABASE", "weather_lakehouse")

with DAG(
    dag_id="noaa_ghcn_transform",
    description="Transform Raw NOAA objects into validated Iceberg Silver tables",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-engineering", "retries": 1, "on_failure_callback": publish_airflow_failure},
    tags=["noaa", "pyspark", "iceberg", "glue"],
) as dag:
    transform = GlueJobOperator(
        task_id="transform_raw_to_silver",
        job_name=GLUE_JOB_NAME,
        aws_conn_id="aws_default",
        region_name=REGION,
        wait_for_completion=True,
        deferrable=False,
        script_args={
            "--RUN_MANIFEST_S3_URI": "{{ dag_run.conf['manifest_s3_uri'] }}",
            "--TARGET_BUCKET": LAKE_BUCKET,
            "--GLUE_DATABASE": GLUE_DATABASE,
            "--WAREHOUSE_PREFIX": "warehouse/",
        },
    )

    trigger_dbt = TriggerDagRunOperator(
        task_id="trigger_gold_dbt_dag",
        trigger_dag_id="noaa_ghcn_gold_dbt",
        conf={"source_run_id": "{{ dag_run.conf.get('source_run_id', dag_run.run_id) }}"},
        wait_for_completion=False,
    )

    transform >> trigger_dbt
