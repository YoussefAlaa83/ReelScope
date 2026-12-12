from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator


def _validate_pipeline_environment() -> None:
    """Validate source credentials and SQL Server connectivity before extraction."""
    missing = []

    if not os.environ.get("TMDB_API_KEY", "").strip():
        missing.append("TMDB_API_KEY")

    # The extractor accepts either legacy OMDB_API_KEY or OMDB_API_KEYS.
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

    # Import at task runtime to validate the same SQL configuration used by
    # the Gold loader, without starting or modifying any database objects.
    from src.load.load_to_sqlserver import (
        _connection_settings,
        _connection_string,
        _redact_connection_error,
    )
    import pyodbc

    settings = _connection_settings()
    connection_string = _connection_string(*settings)

    connection = None
    cursor = None

    try:
        connection = pyodbc.connect(connection_string, timeout=5)
        cursor = connection.cursor()
        cursor.execute("SELECT 1")

        result = cursor.fetchone()
        if result is None or result[0] != 1:
            raise RuntimeError(
                "SQL Server preflight SELECT 1 returned an unexpected result"
            )

    except Exception as exc:
        raise RuntimeError(
            "SQL Server connectivity preflight failed: "
            + _redact_connection_error(exc)
        ) from None

    finally:
        if cursor is not None:
            cursor.close()

        if connection is not None:
            connection.close()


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

# Use the DAG's logical date, formatted as YYYY-MM-DD.
RUN_DATE_TEMPLATE = "{{ ds }}"


with DAG(
    dag_id="reelscope_end_to_end_etl",
    description=(
        "End-to-end ReelScope ETL pipeline: Extract (TMDb, OMDb, BOM) -> "
        "local Spark Silver Parquet -> SQL Server Gold -> data-quality/audit checks"
    ),
    default_args=default_args,
    start_date=datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc),
    schedule=timedelta(days=3),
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
        bash_command=(
            "python /opt/airflow/src/extract/tmdb_extractor.py "
            f"--run-date {RUN_DATE_TEMPLATE}"
        ),
        cwd="/opt/airflow",
        env=extract_env,
        append_env=True,
        execution_timeout=timedelta(hours=2),
    )

    extract_omdb = BashOperator(
        task_id="extract_omdb",
        bash_command=(
            "python /opt/airflow/src/extract/omdb_extractor.py "
            f"--run-date {RUN_DATE_TEMPLATE}"
        ),
        cwd="/opt/airflow",
        env=extract_env,
        append_env=True,
        execution_timeout=timedelta(hours=2),
    )

    extract_bom = BashOperator(
        task_id="extract_bom",
        bash_command=(
            "python /opt/airflow/src/extract/bom_extractor.py "
            f"--run-date {RUN_DATE_TEMPLATE}"
        ),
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
            "--deploy-mode client "
            "--driver-memory 2g "
            "--executor-memory 1g "
            "/opt/spark/work-dir/src/transform/clean_and_transform.py "
            f"--run-date {RUN_DATE_TEMPLATE}"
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
