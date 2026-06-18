"""
Silver layer transformation: reads a partition from the Bronze Delta table,
applies data quality checks and cleaning, and writes to the Silver Delta table.
"""
import logging
import argparse
import shutil
import sys
from pathlib import Path

from pyspark.errors import AnalysisException
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp

# Add project root to sys.path so we can import the shared module
PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from scripts.utils.spark_session import create_delta_spark_session, get_project_root

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] %(levelname)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

BRONZE_PATH = get_project_root() / "data" / "bronze" / "yellow_tripdata"
SILVER_PATH = get_project_root() / "data" / "silver" / "yellow_tripdata"
QUARANTINE_PATH = get_project_root() / "data" / "quarantine" / "yellow_tripdata"


def transform_to_silver(spark: SparkSession, year: int, month: int) -> None:
    """
    Reads a partition from the Bronze table, applies cleaning and transformation rules,
    and writes the result to the Silver Delta table idempotently.
    """
    logger.info(f"[1/5] Reading data for {year}-{month:02d} from Bronze layer...")
    try:
        df_bronze = spark.read.format("delta").load(str(BRONZE_PATH))
        df_partition = df_bronze.where(f"year = {year} AND month = {month}")

        if df_partition.rdd.isEmpty():
            logger.warning(f"No data found for {year}-{month:02d} in Bronze layer. Skipping.")
            return

    except Exception as e:
        logger.error(f"Failed to read from Bronze Delta table at {BRONZE_PATH}. Error: {e}")
        raise

    logger.info("[2/5] Applying data quality checks and quarantining invalid data...")

    # Rule: Identify rows that fail business rules (anomalies)
    invalid_data_condition = (
        (col("passenger_count") <= 0) |
        (col("trip_distance") <= 0) |
        (col("fare_amount") < 0) |
        (col("total_amount") < 0)
    )

    df_quarantine = df_partition.filter(invalid_data_condition)
    df_clean = df_partition.filter(~invalid_data_condition)

    quarantine_count = df_quarantine.count()
    if quarantine_count > 0:
        logger.warning(f"Quarantining {quarantine_count:,} rows with invalid data.")
        QUARANTINE_PATH.parent.mkdir(parents=True, exist_ok=True)
        df_quarantine.withColumn("quarantined_at", current_timestamp()).write \
            .format("delta") \
            .mode("append") \
            .partitionBy("year", "month") \
            .save(str(QUARANTINE_PATH))

    logger.info("[3/5] Applying final transformations...")
    # Add Silver layer processing timestamp
    df_silver = df_clean.withColumn("silver_processed_at", current_timestamp())

    logger.info("[4/5] Writing cleaned data to Silver layer...")
    SILVER_PATH.parent.mkdir(parents=True, exist_ok=True)

    # Write to Silver, overwriting the specific partition. This makes the step idempotent.
    try:
        (df_silver.write
            .format("delta") \
            .mode("overwrite") \
            .partitionBy("year", "month") \
            .option("replaceWhere", f"year = {year} AND month = {month}") \
            .save(str(SILVER_PATH)))
    except AnalysisException as exc:
        logger.warning("Silver table layout is incompatible; rebuilding derived table. Error: %s", exc)
        if SILVER_PATH.exists():
            shutil.rmtree(SILVER_PATH)
        (df_silver.write
            .format("delta") \
            .mode("overwrite") \
            .partitionBy("year", "month") \
            .option("overwriteSchema", "true") \
            .save(str(SILVER_PATH)))

    logger.info(f"[5/5] SUCCESS: Transformed data for {year}-{month:02d} written to Silver layer.")
    logger.info(f"Location: {SILVER_PATH}")


def main():
    parser = argparse.ArgumentParser(description="Transform NYC Taxi data from Bronze to Silver layer.")
    parser.add_argument("--year", type=int, required=True, help="The year of the data to process.")
    parser.add_argument("--month", type=int, required=True, help="The month of the data to process.")
    args = parser.parse_args()

    spark = None
    try:
        spark = create_delta_spark_session(app_name="NYC_TLC_Bronze_to_Silver")
        transform_to_silver(spark, args.year, args.month)
    finally:
        if spark:
            spark.stop()

if __name__ == "__main__":
    main()
