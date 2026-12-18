"""DAG 1: Fetch changed NOAA source objects and create a run manifest."""
from __future__ import annotations

import pendulum
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from alerting import publish_airflow_failure

from airflow import DAG
from ingestion.run_ingestion import airflow_ingestion_callable

with DAG(
    dag_id="noaa_ghcn_ingest",
    description="Checksum-aware ingestion of yearly NOAA GHCN-D data into S3 Raw",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    schedule="0 5 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-engineering", "retries": 2, "on_failure_callback": publish_airflow_failure},
    tags=["noaa", "ingestion", "s3"],
) as dag:
    ingest = PythonOperator(
        task_id="ingest_noaa_files",
        python_callable=airflow_ingestion_callable,
    )

    trigger_transform = TriggerDagRunOperator(
        task_id="trigger_transform_dag",
        trigger_dag_id="noaa_ghcn_transform",
        conf={"manifest_s3_uri": "{{ ti.xcom_pull(task_ids='ingest_noaa_files') }}"},
        wait_for_completion=False,
    )

    ingest >> trigger_transform
