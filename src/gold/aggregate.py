"""Gold layer: business aggregation tables derived from Silver."""

import logging
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import avg, col, round as spark_round, sum as spark_sum

from src.constants import GoldColumns, SilverColumns

logger = logging.getLogger(__name__)


def avg_yield_by_crop(df: DataFrame) -> DataFrame:
    """Compute average crop yield grouped by crop type.

    Null crop_type and null yield_tons values are excluded before aggregation.

    Args:
        df: Silver DataFrame.

    Returns:
        DataFrame with columns [crop_type, avg_yield_tons] ordered by
        avg_yield_tons descending.
    """
    excluded = df.filter(
        col(SilverColumns.CROP_TYPE).isNull() | col(SilverColumns.YIELD_TONS).isNull()
    ).count()
    if excluded > 0:
        logger.warning(
            "Gold | avg_yield_by_crop | excluding %d records with null crop_type or yield_tons",
            excluded,
        )
    return (
        df.filter(
            col(SilverColumns.CROP_TYPE).isNotNull()
            & col(SilverColumns.YIELD_TONS).isNotNull()
        )
        .groupBy(SilverColumns.CROP_TYPE)
        .agg(spark_round(avg(SilverColumns.YIELD_TONS), 2).alias(GoldColumns.AVG_YIELD_TONS))
        .withColumnRenamed(SilverColumns.CROP_TYPE, GoldColumns.CROP_TYPE)
        .orderBy(col(GoldColumns.AVG_YIELD_TONS).desc())
    )


def total_water_by_irrigation_season(df: DataFrame) -> DataFrame:
    """Compute total water usage grouped by irrigation type and season.

    Null irrigation_type, null season, or null water_usage_cubic_meters
    values are excluded before aggregation.

    Args:
        df: Silver DataFrame.

    Returns:
        DataFrame with columns [irrigation_type, season, total_water_cubic_meters]
        ordered by irrigation_type, season.
    """
    excluded = df.filter(
        col(SilverColumns.IRRIGATION_TYPE).isNull()
        | col(SilverColumns.SEASON).isNull()
        | col(SilverColumns.WATER_USAGE_CUBIC_METERS).isNull()
    ).count()
    if excluded > 0:
        logger.warning(
            "Gold | total_water_by_irrigation_season | excluding %d records with null key or water value",
            excluded,
        )
    return (
        df.filter(
            col(SilverColumns.IRRIGATION_TYPE).isNotNull()
            & col(SilverColumns.SEASON).isNotNull()
            & col(SilverColumns.WATER_USAGE_CUBIC_METERS).isNotNull()
        )
        .groupBy(SilverColumns.IRRIGATION_TYPE, SilverColumns.SEASON)
        .agg(
            spark_sum(SilverColumns.WATER_USAGE_CUBIC_METERS).alias(
                GoldColumns.TOTAL_WATER_CUBIC_METERS
            )
        )
        .withColumnRenamed(SilverColumns.IRRIGATION_TYPE, GoldColumns.IRRIGATION_TYPE)
        .withColumnRenamed(SilverColumns.SEASON, GoldColumns.SEASON)
        .orderBy(GoldColumns.IRRIGATION_TYPE, GoldColumns.SEASON)
    )


def write_gold_avg(spark: SparkSession, df: DataFrame, table: str) -> None:
    """Write the avg_yield_by_crop_type Gold table using full overwrite.

    Args:
        spark: Active SparkSession (used for post-write count verification).
        df: Aggregated DataFrame from avg_yield_by_crop().
        table: Delta table path or catalog-qualified name.
    """
    _write_gold(spark, df, table, "write_gold_avg")


def write_gold_water(spark: SparkSession, df: DataFrame, table: str) -> None:
    """Write the total_water_by_irrigation_season Gold table using full overwrite.

    Args:
        spark: Active SparkSession (used for post-write count verification).
        df: Aggregated DataFrame from total_water_by_irrigation_season().
        table: Delta table path or catalog-qualified name.
    """
    _write_gold(spark, df, table, "write_gold_water")


def _write_gold(spark: SparkSession, df: DataFrame, table: str, label: str) -> None:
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
        "Gold | %s | table=%s | input_rows=%d | output_rows=%d | elapsed=%.2fs",
        label,
        table,
        input_count,
        output_count,
        elapsed,
    )
