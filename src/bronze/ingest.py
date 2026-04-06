"""Bronze layer: raw CSV ingestion into the Delta Lake landing table."""

import logging
import time
from datetime import datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import lit, to_timestamp
from pyspark.sql.types import TimestampType

from src.constants import BronzeColumns

logger = logging.getLogger(__name__)


def read_csv(spark: SparkSession, path: str) -> DataFrame:
    """Read the source CSV file from the landing zone.

    Args:
        spark: Active SparkSession.
        path: Absolute path to the CSV file.

    Returns:
        Raw DataFrame with all original columns as strings.

    Raises:
        ValueError: If the CSV contains 0 data rows.
    """
    df = spark.read.option("header", "true").option("inferSchema", "false").csv(path)
    row_count = df.count()
    if row_count == 0:
        logger.error("Bronze aborted: source file yielded 0 data rows — path=%s", path)
        raise ValueError(f"Source CSV yielded 0 data rows: {path}")
    logger.info("Bronze | read_csv | path=%s | rows=%d", path, row_count)
    return df


def add_ingestion_date(df: DataFrame, run_time: datetime) -> DataFrame:
    """Add a consistent ingestion timestamp column to all rows.

    Args:
        df: Raw Bronze DataFrame.
        run_time: Pipeline run start time applied uniformly to every row.

    Returns:
        DataFrame with the additional ingestion_date column.
    """
    ts_str = run_time.strftime("%Y-%m-%d %H:%M:%S")
    return df.withColumn(
        BronzeColumns.INGESTION_DATE,
        to_timestamp(lit(ts_str), "yyyy-MM-dd HH:mm:ss"),
    )


def write_bronze(spark: SparkSession, df: DataFrame, table: str) -> None:
    """Write the Bronze DataFrame to a Delta table using full overwrite.

    Args:
        spark: Active SparkSession (used for post-write count verification).
        df: DataFrame to persist (includes ingestion_date column).
        table: Delta table path or catalog-qualified name.
    """
    start = time.monotonic()
    input_count = df.count()
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .option("delta.columnMapping.mode", "name")
        .option("delta.minReaderVersion", "2")
        .option("delta.minWriterVersion", "5")
        .save(table)
    )
    output_count = spark.read.format("delta").load(table).count()
    elapsed = time.monotonic() - start
    logger.info(
        "Bronze | write_bronze | table=%s | input_rows=%d | output_rows=%d | elapsed=%.2fs",
        table,
        input_count,
        output_count,
        elapsed,
    )
