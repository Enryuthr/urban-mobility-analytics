"""
Shared Spark Session builder for the NYC TLC data pipeline.
Centralizes configuration so all scripts use the same settings.
"""
import os
import sys
from pathlib import Path
from pyspark.sql import SparkSession


def get_project_root() -> Path:
    """Return the project root directory (3 levels up from this file)."""
    return Path(__file__).resolve().parent.parent.parent


def get_hadoop_home() -> Path:
    return get_project_root() / "hadoop"


def setup_environment() -> None:
    """Inject environment variables needed for PySpark + Hadoop on Windows."""
    hadoop_home = get_hadoop_home()
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    os.environ.setdefault("HADOOP_HOME", str(hadoop_home))
    hadoop_bin = str(hadoop_home / "bin")
    if hadoop_bin not in os.environ["PATH"].split(os.pathsep):
        os.environ["PATH"] = f"{hadoop_bin}{os.pathsep}{os.environ['PATH']}"


def get_spark_memory() -> str:
    """Return spark driver memory from env var, defaulting to 4g."""
    return os.environ.get("SPARK_DRIVER_MEMORY", "4g")


def create_delta_spark_session(
    app_name: str = "NYC_TLC_Pipeline",
    extra_config: dict | None = None,
) -> SparkSession:
    """
    Create a Spark session configured for Delta Lake.

    Parameters
    ----------
    app_name : str
        Application name for the Spark session.
    extra_config : dict or None
        Additional Spark config key/value pairs to apply.

    Returns
    -------
    SparkSession
    """
    setup_environment()

    memory = get_spark_memory()
    builder = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", memory)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0")  # Explicitly add Delta package
    )

    if extra_config:
        for key, value in extra_config.items():
            builder = builder.config(key, value)

    try:
        # The builder is now fully configured for Delta Lake manually
        spark = builder.getOrCreate()
    except Exception as exc:
        print(f"[FATAL] Failed to create Spark session: {exc}")
        print(
            "HINT: Ensure you have internet access for Maven package downloads "
            "and that JAVA_HOME points to a valid JDK."
        )
        sys.exit(1)

    return spark


def create_jdbc_spark_session(
    app_name: str = "NYC_TLC_JDBC",
    extra_config: dict | None = None,
) -> SparkSession:
    """
    Create a Spark session with Delta Lake AND PostgreSQL JDBC driver.

    Parameters
    ----------
    app_name : str
        Application name for the Spark session.
    extra_config : dict or None
        Additional Spark config key/value pairs to apply.

    Returns
    -------
    SparkSession
    """
    setup_environment()

    memory = get_spark_memory()
    builder = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", memory)
        .config(
            "spark.jars.packages",
            "io.delta:delta-spark_2.12:3.2.0,org.postgresql:postgresql:42.7.3",
        )
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )

    if extra_config:
        for key, value in extra_config.items():
            builder = builder.config(key, value)

    try:
        spark = builder.getOrCreate()
    except Exception as exc:
        print(f"[FATAL] Failed to create Spark session: {exc}")
        print(
            "HINT: Ensure you have internet access for Maven package downloads "
            "and that JAVA_HOME points to a valid JDK."
        )
        sys.exit(1)

    return spark
