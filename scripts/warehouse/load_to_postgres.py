"""
Loads Silver Delta data into PostgreSQL using monthly partition replacement.

The landing table is overwritten for each run, then the matching year/month is
deleted from the final staging table before inserting the fresh batch.
"""
import logging
import argparse
import sys
import os
from pathlib import Path
from dotenv import load_dotenv
import psycopg2
from pyspark.sql.functions import col, lit, month as spark_month, year as spark_year

# Add project root to sys.path so we can import the shared module
PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from scripts.utils.spark_session import create_jdbc_spark_session, get_project_root

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] %(levelname)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

SILVER_PATH = get_project_root() / "data" / "silver" / "yellow_tripdata"

# Load credentials from .env
load_dotenv(get_project_root() / ".env")

DB_USER = os.getenv("POSTGRES_USER")
DB_PASS = os.getenv("POSTGRES_PASSWORD")
DB_HOST = os.getenv("POSTGRES_HOST")
DB_PORT = os.getenv("POSTGRES_PORT")
DB_NAME = os.getenv("POSTGRES_DB")

JDBC_URL = f"jdbc:postgresql://{DB_HOST}:{DB_PORT}/{DB_NAME}"
FINAL_STAGING_TABLE = "staging.stg_yellow_tripdata"
TEMP_LANDING_TABLE = "staging.stg_yellow_tripdata_landing_batch"
EXPECTED_COLUMNS = [
    "vendorid",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "pulocationid",
    "dolocationid",
    "ratecodeid",
    "store_and_fwd_flag",
    "payment_type",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "airport_fee",
    "ingested_at",
    "year",
    "month",
    "silver_processed_at",
]


def execute_postgres_sql(sql: str) -> None:
    """Execute warehouse DDL/DML with psycopg2 instead of Spark JDBC read hacks."""
    with psycopg2.connect(
        host=DB_HOST,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASS,
    ) as conn:
        with conn.cursor() as cursor:
            cursor.execute(sql)


def load_to_postgres(year: int, month: int) -> None:
    """Load a specific month's Silver data into PostgreSQL."""
    logger.info("[1/4] Initializing Spark with JDBC driver...")
    spark = create_jdbc_spark_session(app_name="NYC_TLC_Silver_to_Postgres")

    logger.info("[2/4] Reading clean data from Silver layer...")
    df_silver = (
        spark.read.format("delta")
        .load(str(SILVER_PATH))
    )
    df_silver = df_silver.toDF(*[column.lower() for column in df_silver.columns])

    if {"year", "month"}.issubset(df_silver.columns):
        df_silver = df_silver.where((col("year") == year) & (col("month") == month))
    else:
        df_silver = df_silver.where(
            (spark_year(col("tpep_pickup_datetime")) == year)
            & (spark_month(col("tpep_pickup_datetime")) == month)
        )
        df_silver = df_silver.withColumn("year", lit(year)).withColumn("month", lit(month))

    missing_columns = sorted(set(EXPECTED_COLUMNS) - set(df_silver.columns))
    if missing_columns:
        raise ValueError(f"Silver data is missing required columns: {missing_columns}")

    df_silver = df_silver.select(*EXPECTED_COLUMNS)
    total_rows = df_silver.count()

    logger.info(f"Rows to transfer: {total_rows:,}")

    logger.info("[3/4] Writing to temporary PostgreSQL landing table...")

    db_properties = {
        "user": DB_USER,
        "password": DB_PASS,
        "driver": "org.postgresql.Driver",
        "batchsize": "100000",
        "rewriteBatchedInserts": "true",
    }

    try:
        # Step 1: Overwrite a temporary landing table. This is a clean slate for each run.
        df_silver.repartition(4).write.jdbc(
            url=JDBC_URL,
            table=TEMP_LANDING_TABLE,
            mode="overwrite",
            properties=db_properties,
        )
        logger.info(f"Wrote {total_rows:,} rows to temporary table {TEMP_LANDING_TABLE}")

        create_target_sql = f"""
        CREATE SCHEMA IF NOT EXISTS staging;

        CREATE TABLE IF NOT EXISTS {FINAL_STAGING_TABLE}
        (LIKE {TEMP_LANDING_TABLE} INCLUDING ALL);
        """
        execute_postgres_sql(create_target_sql)

        columns = ", ".join(EXPECTED_COLUMNS)
        replace_month_sql = f"""
        DELETE FROM {FINAL_STAGING_TABLE}
        WHERE year = {year} AND month = {month};

        INSERT INTO {FINAL_STAGING_TABLE} ({columns})
        SELECT {columns}
        FROM {TEMP_LANDING_TABLE};
        """

        execute_postgres_sql(replace_month_sql)
        logger.info(
            "Replaced %s-%02d in %s from %s.",
            year,
            month,
            FINAL_STAGING_TABLE,
            TEMP_LANDING_TABLE,
        )

        logger.info("[4/4] SUCCESS: Silver data loaded into PostgreSQL warehouse.")

    except Exception as e:
        logger.error(f"Failed to write to PostgreSQL: {e}")
        raise

    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--year", type=int, required=True)
    parser.add_argument("--month", type=int, required=True)
    args = parser.parse_args()

    load_to_postgres(year=args.year, month=args.month)
