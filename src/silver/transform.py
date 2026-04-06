"""Silver layer: cleansing and conformation of Bronze data."""

import logging
import time
from functools import reduce

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col
from pyspark.sql.types import DoubleType

from src.constants import (
    MANDATORY_NUMERIC_COLUMNS,
    NUMERIC_COLUMNS,
    SILVER_COLUMN_MAP,
    SilverColumns,
)

logger = logging.getLogger(__name__)


def validate_schema(df: DataFrame) -> None:
    """Validate that all expected Bronze columns are present.

    Args:
        df: Bronze DataFrame to validate.

    Raises:
        ValueError: If any mandatory Bronze column is missing.
    """
    expected = set(SILVER_COLUMN_MAP.keys())
    actual = set(df.columns)
    missing = expected - actual
    if missing:
        raise ValueError(f"Bronze schema missing mandatory columns: {sorted(missing)}")
    unexpected = actual - expected
    for column in unexpected:
        logger.warning("Unexpected Bronze column (passed through as-is): %s", column)


def rename_columns(df: DataFrame) -> DataFrame:
    """Rename all Bronze columns to their Silver snake_case equivalents.

    Args:
        df: Bronze DataFrame with original column names.

    Returns:
        DataFrame with all columns renamed per SILVER_COLUMN_MAP.
    """
    new_names = [SILVER_COLUMN_MAP.get(c, c) for c in df.columns]
    return df.toDF(*new_names)


def cast_types(df: DataFrame) -> DataFrame:
    """Cast numeric Silver columns to DoubleType and drop invalid records.

    Mandatory numeric columns (farm_area_acres, fertilizer_used_tons,
    pesticide_used_kg) that fail casting result in a null after cast;
    those rows are dropped. Optional numeric columns (yield_tons,
    water_usage_cubic_meters) retain nulls.

    Args:
        df: Silver DataFrame after column renaming.

    Returns:
        DataFrame with all numeric columns cast to Double and invalid
        mandatory-numeric rows removed.
    """
    for column in NUMERIC_COLUMNS:
        df = df.withColumn(column, col(column).cast(DoubleType()))

    mandatory_null_condition = reduce(
        lambda a, b: a | b,
        [col(c).isNull() for c in MANDATORY_NUMERIC_COLUMNS],
    )
    invalid_count = df.filter(mandatory_null_condition).count()
    if invalid_count > 0:
        logger.warning(
            "Silver | cast_types | excluding %d records with non-castable mandatory numeric values",
            invalid_count,
        )
    return df.filter(~mandatory_null_condition)


def deduplicate(df: DataFrame) -> DataFrame:
    """Remove duplicate records keyed on farm_id.

    Args:
        df: Silver DataFrame after type casting.

    Returns:
        DataFrame with one row per unique farm_id (first occurrence retained).

    Raises:
        ValueError: If any null farm_id values are detected.
    """
    null_count = df.filter(col(SilverColumns.FARM_ID).isNull()).count()
    if null_count > 0:
        raise ValueError(
            f"Silver aborted: {null_count} records have null farm_id — cannot deduplicate safely"
        )
    return df.dropDuplicates([SilverColumns.FARM_ID])


def write_silver(spark: SparkSession, df: DataFrame, table: str) -> None:
    """Write the Silver DataFrame to a Delta table using full overwrite.

    Args:
        spark: Active SparkSession (used for post-write count verification).
        df: Cleansed and typed Silver DataFrame.
        table: Delta table path or catalog-qualified name.
    """
    start = time.monotonic()
    input_count = df.count()
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(table)
    )
    output_count = spark.read.format("delta").load(table).count()
    elapsed = time.monotonic() - start
    logger.info(
        "Silver | write_silver | table=%s | input_rows=%d | output_rows=%d | elapsed=%.2fs",
        table,
        input_count,
        output_count,
        elapsed,
    )
