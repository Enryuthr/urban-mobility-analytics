"""
Bronze layer ingestion: reads raw Parquet data, adds ingestion metadata,
and writes to Delta Lake (partitioned by year/month).
"""
import logging
import argparse
import sys
from pathlib import Path

from pyspark.errors import AnalysisException
from pyspark.sql.functions import current_timestamp, month as spark_month, year as spark_year

# Add project root to sys.path so we can import the shared module
PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from scripts.utils.spark_session import create_delta_spark_session, get_project_root
from scripts.utils.delta_layout import rebuild_if_partition_layout_differs

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] %(levelname)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

BRONZE_PATH = get_project_root() / "data" / "bronze" / "yellow_tripdata"


def ingest_to_bronze(year: int, month: int) -> None:
    """Ingest a specific month's raw data into the Bronze Delta table."""
    raw_filename = f"yellow_tripdata_{year}-{month:02d}.parquet"
    raw_path = get_project_root() / "data" / "raw" / raw_filename

    spark = None
    try:
        logger.info("[1/3] Initializing Spark & Delta Lake...")
        spark = create_delta_spark_session(app_name="NYC_TLC_Raw_to_Bronze")

        BRONZE_PATH.parent.mkdir(parents=True, exist_ok=True)

        logger.info(f"[2/3] Reading raw data from: {raw_path}")
        df_raw = spark.read.parquet(str(raw_path))

        logger.info("[3/3] Adding ingestion metadata & writing to Bronze layer...")
        rebuild_if_partition_layout_differs(BRONZE_PATH, ["year", "month"], "Bronze", logger)
        df_bronze = (
            df_raw
            .withColumn("ingested_at", current_timestamp())
            .withColumn("year", spark_year("tpep_pickup_datetime"))
            .withColumn("month", spark_month("tpep_pickup_datetime"))
        )

        try:
            (
                df_bronze.write
                .format("delta")
                .mode("overwrite")
                .partitionBy("year", "month")
                .option("replaceWhere", f"year = {year} AND month = {month}")
                .save(str(BRONZE_PATH))
            )
        except AnalysisException as exc:
            logger.warning("Bronze table layout is incompatible; rebuilding derived table. Error: %s", exc)
            rebuild_if_partition_layout_differs(BRONZE_PATH, ["year", "month"], "Bronze", logger)
            (
                df_bronze.write
                .format("delta")
                .mode("overwrite")
                .partitionBy("year", "month")
                .option("overwriteSchema", "true")
                .save(str(BRONZE_PATH))
            )

        logger.info(f"SUCCESS: Data for {year}-{month:02d} written to Bronze layer.")
        logger.info(f"Location: {BRONZE_PATH}")
    finally:
        if spark:
            spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--year", type=int, required=True)
    parser.add_argument("--month", type=int, required=True)
    args = parser.parse_args()

    ingest_to_bronze(year=args.year, month=args.month)
