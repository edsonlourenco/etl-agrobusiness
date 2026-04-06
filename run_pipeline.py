"""Entry point for the Farm Medallion ETL pipeline.

Orchestrates Bronze → Silver → Gold in sequence. Any stage failure halts
subsequent stages. All configuration is read from environment variables via
src/config/settings.py.
"""

import logging
import os
import sys
import time
from datetime import datetime, timezone

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-5s  %(name)s | %(message)s",
    stream=sys.stdout,
)

logger = logging.getLogger("pipeline")

from src.bronze.ingest import add_ingestion_date, read_csv, write_bronze
from src.config import settings
from src.config.spark import get_spark_session
from src.gold.aggregate import (
    avg_yield_by_crop,
    total_water_by_irrigation_season,
    write_gold_avg,
    write_gold_water,
)
from src.silver.transform import cast_types, deduplicate, rename_columns, validate_schema, write_silver


def main() -> None:
    run_time = datetime.now(timezone.utc)
    logger.info("Pipeline starting | run_time=%s", run_time.isoformat())

    source_path = os.path.join(settings.LANDING_ZONE_PATH, settings.SOURCE_FILENAME)

    spark = get_spark_session()

    # ── Bronze ──────────────────────────────────────────────────────────────
    _stage_start = time.monotonic()
    logger.info("Stage: Bronze | reading from %s", source_path)
    raw_df = read_csv(spark, source_path)
    bronze_df = add_ingestion_date(raw_df, run_time)
    write_bronze(spark, bronze_df, settings.BRONZE_TABLE)
    logger.info("Stage: Bronze | completed in %.2fs", time.monotonic() - _stage_start)

    # ── Silver ──────────────────────────────────────────────────────────────
    _stage_start = time.monotonic()
    logger.info("Stage: Silver | reading from %s", settings.BRONZE_TABLE)
    bronze_read = spark.read.format("delta").load(settings.BRONZE_TABLE)
    validate_schema(bronze_read)
    silver_df = deduplicate(cast_types(rename_columns(bronze_read)))
    write_silver(spark, silver_df, settings.SILVER_TABLE)
    logger.info("Stage: Silver | completed in %.2fs", time.monotonic() - _stage_start)

    # ── Gold: Average Yield by Crop Type ────────────────────────────────────
    _stage_start = time.monotonic()
    logger.info("Stage: Gold (avg yield) | reading from %s", settings.SILVER_TABLE)
    silver_read = spark.read.format("delta").load(settings.SILVER_TABLE)
    avg_df = avg_yield_by_crop(silver_read)
    write_gold_avg(spark, avg_df, settings.GOLD_AVG_TABLE)
    logger.info("Stage: Gold (avg yield) | completed in %.2fs", time.monotonic() - _stage_start)

    # ── Gold: Total Water by Irrigation & Season ────────────────────────────
    _stage_start = time.monotonic()
    logger.info("Stage: Gold (total water) | reading from %s", settings.SILVER_TABLE)
    silver_read2 = spark.read.format("delta").load(settings.SILVER_TABLE)
    water_df = total_water_by_irrigation_season(silver_read2)
    write_gold_water(spark, water_df, settings.GOLD_WATER_TABLE)
    logger.info("Stage: Gold (total water) | completed in %.2fs", time.monotonic() - _stage_start)

    logger.info("Pipeline completed successfully.")


if __name__ == "__main__":
    main()
