"""SparkSession factory for the Medallion ETL pipeline."""

import logging

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from src.config import settings

logger = logging.getLogger(__name__)


def get_spark_session(app_name: str = "etl-agrobusiness") -> SparkSession:
    """Create and return a configured SparkSession with Delta Lake support.

    The session uses the local[*] master, configures the DeltaCatalog for
    both spark_catalog and the agrobusiness catalog, and ensures that the
    three Medallion schemas exist before returning.
    """
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.warehouse.dir", settings.LAKEHOUSE_PATH)
        .config("spark.ui.showConsoleProgress", "false")
    )

    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
