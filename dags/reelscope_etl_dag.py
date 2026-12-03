"""Airflow orchestration for ReelScope Bronze -> Silver -> Gold ETL."""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator


def _validate_pipeline_environment() -> int:
    """Validate extraction secrets and return the configured Databricks job ID."""
    missing = []
    for name in ("AZURE_STORAGE_CONNECTION_STRING", "TMDB_API_KEY"):
        if not os.environ.get(name, "").strip():
            missing.append(name)

    # The extractor accepts either legacy OMDB_API_KEY or the current,
    # comma-separated OMDB_API_KEYS setting.
    if not (
        os.environ.get("OMDB_API_KEY", "").strip()
        or os.environ.get("OMDB_API_KEYS", "").strip()
    ):
        missing.append("OMDB_API_KEY or OMDB_API_KEYS")

    if missing:
        raise ValueError(
            "Missing required extraction environment variable(s): "
            + ", ".join(missing)
        )

    raw_job_id = os.environ.get("DATABRICKS_GOLD_JOB_ID", "").strip()
    if not raw_job_id:
        raise ValueError("DATABRICKS_GOLD_JOB_ID is required to run the Gold CDC job")
    try:
        job_id = int(raw_job_id)
    except ValueError as exc:
        raise ValueError(
            f"DATABRICKS_GOLD_JOB_ID must be numeric; received {raw_job_id!r}"
        ) from exc
    if job_id <= 0:
        raise ValueError("DATABRICKS_GOLD_JOB_ID must be a positive integer")
    return job_id


def _job_id_for_operator() -> int:
    """Resolve the job ID at parse time without making missing config break DAG parsing.

    The preflight task reports a clear error and blocks downstream tasks when
    this placeholder is used because the environment value is absent or invalid.
    """
    raw_job_id = os.environ.get("DATABRICKS_GOLD_JOB_ID", "").strip()
    try:
        return int(raw_job_id) if raw_job_id else 0
    except ValueError:
        return 0


default_args = {
    "owner": "youssef",
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
    "execution_timeout": timedelta(hours=1),
    "depends_on_past": False,
}


with DAG(
    dag_id="reelscope_end_to_end_etl",
    description=(
        "End-to-end ReelScope ETL pipeline: Extract (TMDb, OMDb, BOM) -> "
        "Docker Spark Silver -> Databricks Gold CDC"
    ),
    default_args=default_args,
    start_date=datetime(2026, 12, 1, 8, 0),
    schedule="0 8 */3 * *",
    catchup=False,
    max_active_runs=1,
    tags=["reelscope", "etl"],
) as dag:
    preflight = PythonOperator(
        task_id="preflight_extract",
        python_callable=_validate_pipeline_environment,
    )

    extract_env = {"PYTHONPATH": "/opt/airflow"}
    extract_tmdb = BashOperator(
        task_id="extract_tmdb",
        bash_command="python /opt/airflow/src/extract/tmdb_extractor.py --run-date {{ ds }}",
        cwd="/opt/airflow",
        env=extract_env,
        append_env=True,
        execution_timeout=timedelta(hours=2),
    )
    extract_omdb = BashOperator(
        task_id="extract_omdb",
        bash_command="python /opt/airflow/src/extract/omdb_extractor.py --run-date {{ ds }}",
        cwd="/opt/airflow",
        env=extract_env,
        append_env=True,
        execution_timeout=timedelta(hours=2),
    )
    extract_bom = BashOperator(
        task_id="extract_bom",
        bash_command="python /opt/airflow/src/extract/bom_extractor.py --run-date {{ ds }}",
        cwd="/opt/airflow",
        env=extract_env,
        append_env=True,
        execution_timeout=timedelta(hours=5),
    )

    transform_silver = BashOperator(
        task_id="transform_silver",
        bash_command=(
            "docker exec "
            "-e PYTHONPATH=/opt/spark/work-dir "
            "-e SPARK_MASTER_URL=spark://spark-master:7077 "
            "reelscope-spark-master "
            "/opt/spark/bin/spark-submit "
            "--master spark://spark-master:7077 "
            "/opt/spark/work-dir/src/transform/clean_and_transform.py"
        ),
        cwd="/opt/airflow",
    )

    load_to_gold = DatabricksRunNowOperator(
        task_id="load_to_gold",
        databricks_conn_id="databricks_default",
        job_id=_job_id_for_operator(),
        wait_for_termination=True,
        polling_period_seconds=20,
    )

    preflight >> extract_tmdb >> extract_omdb >> extract_bom >> transform_silver >> load_to_gold
