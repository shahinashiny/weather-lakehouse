"""Lightweight Airflow task-failure notification via the project's SNS topic."""
from __future__ import annotations

import logging
import os


def publish_airflow_failure(context: dict) -> None:
    topic_arn = os.environ.get("OPERATIONS_SNS_TOPIC_ARN", "").strip()
    if not topic_arn:
        logging.warning("OPERATIONS_SNS_TOPIC_ARN is not set; skipping SNS failure notification.")
        return

    try:
        import boto3

        ti = context.get("task_instance")
        dag_id = getattr(ti, "dag_id", "unknown_dag")
        task_id = getattr(ti, "task_id", "unknown_task")
        run_id = getattr(ti, "run_id", "unknown_run")
        log_url = getattr(ti, "log_url", "")
        exception = context.get("exception")
        message = (
            f"Airflow task failed.\nDAG: {dag_id}\nTask: {task_id}\nRun: {run_id}\n"
            f"Exception: {exception}\nLogs: {log_url}"
        )
        boto3.client("sns", region_name=os.environ.get("AWS_REGION", "us-east-1")).publish(
            TopicArn=topic_arn,
            Subject=f"Weather Lakehouse Airflow failure: {dag_id}.{task_id}"[:100],
            Message=message[:250000],
        )
    except Exception:  # Notification failure must not hide the original task failure.
        logging.exception("Unable to publish Airflow task failure notification.")
