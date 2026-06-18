"""
Manual orchestrator for the urban mobility analytics data pipeline.

Use this for local development, testing, and manual monthly backfills.

Example:
    python run_pipeline.py --year 2024 --month 1
"""

import argparse
import logging
import os
import subprocess
import sys
from pathlib import Path

from dotenv import load_dotenv


logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] %(levelname)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parent
DBT_DIR = PROJECT_ROOT / "dbt_nyc_taxi"
LOCAL_DBT_BIN = PROJECT_ROOT / ".venv" / "Scripts" / "dbt.exe"
DBT_BIN = str(LOCAL_DBT_BIN) if LOCAL_DBT_BIN.exists() else "dbt"
REQUIRED_ENV_VARS = [
    "POSTGRES_HOST",
    "POSTGRES_PORT",
    "POSTGRES_USER",
    "POSTGRES_PASSWORD",
    "POSTGRES_DB",
]

load_dotenv(PROJECT_ROOT / ".env")


def validate_environment() -> None:
    """Fail early when required database settings are missing."""
    missing_vars = [name for name in REQUIRED_ENV_VARS if not os.getenv(name)]
    if missing_vars:
        missing = ", ".join(missing_vars)
        raise RuntimeError(f"Missing required environment variables: {missing}")


def run_command(command: list[str], cwd: Path | None = None) -> None:
    """Run a command as a subprocess and raise on failure."""
    logger.info("Running command: %s in %s", " ".join(command), cwd or PROJECT_ROOT)
    try:
        subprocess.run(command, check=True, cwd=cwd)
    except subprocess.CalledProcessError as exc:
        logger.error("Command failed with exit code %s", exc.returncode)
        raise
    except FileNotFoundError:
        logger.error("Command not found: %s", command[0])
        raise


def run_data_pipeline(year: int, month: int) -> None:
    """Run the full pipeline: Bronze -> Silver -> PostgreSQL -> dbt."""
    logger.info("--- Starting data pipeline for %s-%02d ---", year, month)
    validate_environment()

    tasks = [
        (
            "TASK 1: Ingesting raw data to Bronze",
            [
                sys.executable,
                str(PROJECT_ROOT / "scripts" / "bronze" / "ingest_to_bronze.py"),
                "--year",
                str(year),
                "--month",
                str(month),
            ],
            PROJECT_ROOT,
        ),
        (
            "TASK 2: Transforming Bronze data to Silver",
            [
                sys.executable,
                str(PROJECT_ROOT / "scripts" / "silver" / "transform_to_silver.py"),
                "--year",
                str(year),
                "--month",
                str(month),
            ],
            PROJECT_ROOT,
        ),
        (
            "TASK 3: Loading Silver data into PostgreSQL staging",
            [
                sys.executable,
                str(PROJECT_ROOT / "scripts" / "warehouse" / "load_to_postgres.py"),
                "--year",
                str(year),
                "--month",
                str(month),
            ],
            PROJECT_ROOT,
        ),
        ("TASK 4: Loading dbt seed reference data", [DBT_BIN, "seed"], DBT_DIR),
        ("TASK 5: Running dbt transformations", [DBT_BIN, "run"], DBT_DIR),
        ("TASK 6: Running dbt tests", [DBT_BIN, "test"], DBT_DIR),
    ]

    try:
        for message, command, cwd in tasks:
            logger.info(message)
            run_command(command, cwd=cwd)
    except Exception as exc:
        logger.error("Pipeline failed: %s", exc, exc_info=True)
        sys.exit(1)

    logger.info("--- Pipeline completed successfully for %s-%02d ---", year, month)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Run the Urban Mobility ETL pipeline for a specific month.",
    )
    parser.add_argument("--year", type=int, required=True, help="Data year, for example 2024.")
    parser.add_argument("--month", type=int, required=True, help="Data month, from 1 to 12.")
    args = parser.parse_args()

    run_data_pipeline(args.year, args.month)
