"""Airflow orchestration for local Silver -> SQL Server Gold ETL."""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator


def _validate_pipeline_environment() -> None:
    """Validate source credentials and SQL Server settings before extraction."""
    missing = []
    for name in ("TMDB_API_KEY",):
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
            "Missing required pipeline environment variable(s): "
            + ", ".join(missing)
        )

    # Import at task runtime, not DAG parse time; this checks pyodbc and driver
    # availability without opening a database connection.
    from src.load.load_to_sqlserver import _connection_settings

    _connection_settings()


def _verify_sqlserver_gold() -> dict[str, int]:
    """Run post-load audit and foreign-key integrity checks in SQL Server."""
    from src.load.load_to_sqlserver import verify_gold_warehouse

    return verify_gold_warehouse()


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
        "local Spark Silver Parquet -> SQL Server Gold -> data-quality/audit checks"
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

    load_sqlserver = BashOperator(
        task_id="load_sqlserver_gold",
        bash_command="python /opt/airflow/src/load/load_to_sqlserver.py",
        cwd="/opt/airflow",
        env=extract_env,
        append_env=True,
        execution_timeout=timedelta(hours=2),
    )

    data_quality_audit = PythonOperator(
        task_id="data_quality_audit",
        python_callable=_verify_sqlserver_gold,
        execution_timeout=timedelta(minutes=30),
    )

    (
        preflight
        >> extract_tmdb
        >> extract_omdb
        >> extract_bom
        >> transform_silver
        >> load_sqlserver
        >> data_quality_audit
    )
