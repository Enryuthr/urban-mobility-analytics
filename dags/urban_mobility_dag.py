"""
Production-oriented Airflow DAG for the Urban Mobility Analytics pipeline.

Pipeline contract:
1. Ingest monthly NYC TLC raw parquet data into the Bronze Delta layer.
2. Clean and validate Bronze data into the Silver Delta layer.
3. Load Silver data into PostgreSQL staging tables.
4. Build and test dbt warehouse models.
"""

from __future__ import annotations

import os
import shlex
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG  # type: ignore
from airflow.operators.bash import BashOperator  # type: ignore
from airflow.operators.empty import EmptyOperator  # type: ignore
from airflow.utils.task_group import TaskGroup  # type: ignore


def _project_root() -> Path:
    """Resolve the project root without requiring an Airflow metadata DB lookup at parse time."""
    configured_root = os.getenv("URBAN_MOBILITY_PROJECT_ROOT")
    if configured_root:
        return Path(configured_root).expanduser().resolve()

    return Path(__file__).resolve().parents[1]


PROJECT_ROOT = _project_root()
PYTHON_BIN = os.getenv("URBAN_MOBILITY_PYTHON_BIN", sys.executable)
DBT_BIN = os.getenv("URBAN_MOBILITY_DBT_BIN", "dbt")
DBT_DIR = PROJECT_ROOT / "dbt_nyc_taxi"
RAW_DATA_DIR = PROJECT_ROOT / "data" / "raw"

YEAR = "{{ dag_run.conf['year'] if dag_run and dag_run.conf and 'year' in dag_run.conf else data_interval_start.strftime('%Y') }}"
MONTH = "{{ '%02d' % (dag_run.conf['month'] | int) if dag_run and dag_run.conf and 'month' in dag_run.conf else data_interval_start.strftime('%m') }}"


def _quote_path(path: Path | str) -> str:
    return shlex.quote(str(path))


def python_task(script_path: Path) -> str:
    """Build a repeatable monthly script command for BashOperator."""
    return (
        "set -euo pipefail\n"
        f"{shlex.quote(PYTHON_BIN)} {_quote_path(script_path)} "
        f"--year {YEAR} --month {MONTH}"
    )


def dbt_command(command: str) -> str:
    """Build a dbt command that runs from the dbt project directory."""
    return (
        "set -euo pipefail\n"
        f"cd {_quote_path(DBT_DIR)}\n"
        f"{shlex.quote(DBT_BIN)} {command}"
    )


default_args = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "execution_timeout": timedelta(hours=2),
    "email": [os.getenv("AIRFLOW_ALERT_EMAIL", "admin@example.com")],
    "email_on_failure": bool(os.getenv("AIRFLOW_ALERT_EMAIL")),
    "email_on_retry": False,
}


with DAG(
    dag_id="urban_mobility_pipeline",
    default_args=default_args,
    description="Monthly NYC taxi lakehouse pipeline: raw parquet to Delta, PostgreSQL, and dbt marts.",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["urban_mobility", "nyc_taxi", "delta", "postgres", "dbt"],
    doc_md=__doc__,
) as dag:
    start = EmptyOperator(task_id="start")

    validate_runtime = BashOperator(
        task_id="validate_runtime",
        bash_command=(
            "set -euo pipefail\n"
            f"test -d {_quote_path(PROJECT_ROOT)}\n"
            f"test -d {_quote_path(DBT_DIR)}\n"
            f"test -f {RAW_DATA_DIR}/yellow_tripdata_{YEAR}-{MONTH}.parquet\n"
            f"{shlex.quote(PYTHON_BIN)} --version\n"
            f"{shlex.quote(DBT_BIN)} --version"
        ),
    )

    with TaskGroup(group_id="lakehouse_etl") as lakehouse_etl:
        ingest_raw_to_bronze = BashOperator(
            task_id="ingest_raw_to_bronze",
            bash_command=python_task(PROJECT_ROOT / "scripts" / "bronze" / "ingest_to_bronze.py"),
        )

        transform_bronze_to_silver = BashOperator(
            task_id="transform_bronze_to_silver",
            bash_command=python_task(PROJECT_ROOT / "scripts" / "silver" / "transform_to_silver.py"),
        )

        load_silver_to_postgres = BashOperator(
            task_id="load_silver_to_postgres",
            bash_command=python_task(PROJECT_ROOT / "scripts" / "warehouse" / "load_to_postgres.py"),
        )

        ingest_raw_to_bronze >> transform_bronze_to_silver >> load_silver_to_postgres

    with TaskGroup(group_id="warehouse_transformations") as warehouse_transformations:
        dbt_debug = BashOperator(
            task_id="dbt_debug",
            bash_command=dbt_command("debug"),
        )

        dbt_seed = BashOperator(
            task_id="dbt_seed",
            bash_command=dbt_command("seed"),
        )

        dbt_run = BashOperator(
            task_id="dbt_run",
            bash_command=dbt_command("run"),
        )

        dbt_test = BashOperator(
            task_id="dbt_test",
            bash_command=dbt_command("test"),
        )

        dbt_debug >> dbt_seed >> dbt_run >> dbt_test

    end = EmptyOperator(task_id="end")

    start >> validate_runtime >> lakehouse_etl >> warehouse_transformations >> end
