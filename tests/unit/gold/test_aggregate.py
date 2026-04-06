"""Unit tests for src/gold/aggregate.py (Gold Aggregations — US3)."""

import pytest
from datetime import datetime, timezone
from pyspark.sql.functions import col, lit, when
from pyspark.sql.types import DoubleType, StringType

from src.bronze.ingest import add_ingestion_date, read_csv
from src.constants import GoldColumns, SilverColumns
from src.gold.aggregate import (
    avg_yield_by_crop,
    total_water_by_irrigation_season,
    write_gold_avg,
    write_gold_water,
)
from src.silver.transform import cast_types, rename_columns

_RUN_TIME = datetime(2026, 4, 6, 12, 0, 0, tzinfo=timezone.utc)

# 6 rows: 2 crop types (Cotton/Wheat), 3 irrigation types, 2 seasons
# Cotton avg yield = (10+20+15)/3 = 15.0
# Wheat  avg yield = (30+40+25)/3 = 31.67
# 6 unique (irrigation_type, season) pairs
_BASE_ROWS = [
    "F001,Cotton,329.4,Sprinkler,8.14,2.21,10.0,Loamy,Kharif,76648.2",
    "F002,Cotton,200.0,Drip,5.00,1.50,20.0,Sandy,Kharif,50000.0",
    "F003,Wheat,100.0,Sprinkler,3.00,1.00,30.0,Clay,Rabi,30000.0",
    "F004,Wheat,150.0,Manual,6.00,2.00,40.0,Peaty,Rabi,80000.0",
    "F005,Cotton,180.0,Drip,4.00,1.20,15.0,Loamy,Rabi,40000.0",
    "F006,Wheat,120.0,Manual,3.50,1.10,25.0,Sandy,Kharif,35000.0",
]

_EXPECTED_PAIR_COUNT = 6


def _silver_df(spark, write_bronze_csv, rows=None):
    """Helper: write CSV rows → Bronze → Silver DataFrame (all types correct)."""
    csv_path = write_bronze_csv(rows or _BASE_ROWS)
    raw = read_csv(spark, csv_path)
    bronze = add_ingestion_date(raw, _RUN_TIME)
    return cast_types(rename_columns(bronze))


class TestAvgYieldByCrop:
    def test_output_has_correct_column_names(self, spark, write_bronze_csv):
        df = _silver_df(spark, write_bronze_csv)
        result = avg_yield_by_crop(df)
        assert set(result.columns) == {GoldColumns.CROP_TYPE, GoldColumns.AVG_YIELD_TONS}

    def test_one_row_per_crop_type(self, spark, write_bronze_csv):
        df = _silver_df(spark, write_bronze_csv)
        result = avg_yield_by_crop(df)
        assert result.count() == 2  # Cotton, Wheat

    def test_correct_average_values(self, spark, write_bronze_csv):
        df = _silver_df(spark, write_bronze_csv)
        result = avg_yield_by_crop(df)
        rows = {r[GoldColumns.CROP_TYPE]: r[GoldColumns.AVG_YIELD_TONS] for r in result.collect()}
        assert rows["Cotton"] == pytest.approx(15.0, abs=0.01)
        assert rows["Wheat"] == pytest.approx(31.67, abs=0.01)

    def test_excludes_null_crop_type(self, spark, write_bronze_csv):
        df = _silver_df(spark, write_bronze_csv)
        # Add a row with null crop_type via JVM-level column manipulation (no cloudpickle)
        null_row = df.filter(col(SilverColumns.FARM_ID) == "F001").withColumn(
            SilverColumns.CROP_TYPE, lit(None).cast(StringType())
        )
        df_with_null = df.union(null_row)
        result = avg_yield_by_crop(df_with_null)
        crop_types = [r[GoldColumns.CROP_TYPE] for r in result.collect()]
        assert None not in crop_types
        assert result.count() == 2

    def test_excludes_null_yield_from_average(self, spark, write_bronze_csv):
        df = _silver_df(spark, write_bronze_csv)
        # Make F001's yield_tons null — Cotton average should remain (20+15)/2 = 17.5... wait:
        # Original Cotton: F001=10, F002=20, F005=15 → avg=15.0
        # After nulling F001 yield: only F002=20, F005=15 → avg=17.5
        df_null_yield = df.withColumn(
            SilverColumns.YIELD_TONS,
            when(col(SilverColumns.FARM_ID) == "F001", lit(None).cast(DoubleType())).otherwise(
                col(SilverColumns.YIELD_TONS)
            ),
        )
        result = avg_yield_by_crop(df_null_yield)
        rows = {r[GoldColumns.CROP_TYPE]: r[GoldColumns.AVG_YIELD_TONS] for r in result.collect()}
        # F001 Cotton yield excluded → (20+15)/2 = 17.5
        assert rows["Cotton"] == pytest.approx(17.5, abs=0.01)


class TestTotalWaterByIrrigationSeason:
    def test_output_has_correct_column_names(self, spark, write_bronze_csv):
        df = _silver_df(spark, write_bronze_csv)
        result = total_water_by_irrigation_season(df)
        expected_cols = {GoldColumns.IRRIGATION_TYPE, GoldColumns.SEASON, GoldColumns.TOTAL_WATER_CUBIC_METERS}
        assert set(result.columns) == expected_cols

    def test_correct_number_of_grouping_pairs(self, spark, write_bronze_csv):
        df = _silver_df(spark, write_bronze_csv)
        result = total_water_by_irrigation_season(df)
        assert result.count() == _EXPECTED_PAIR_COUNT

    def test_correct_sum_for_group(self, spark, write_bronze_csv):
        df = _silver_df(spark, write_bronze_csv)
        result = total_water_by_irrigation_season(df)
        rows = {
            (r[GoldColumns.IRRIGATION_TYPE], r[GoldColumns.SEASON]): r[GoldColumns.TOTAL_WATER_CUBIC_METERS]
            for r in result.collect()
        }
        # Sprinkler/Kharif: F001 only = 76648.2
        assert rows[("Sprinkler", "Kharif")] == pytest.approx(76648.2, abs=0.01)
        # Manual/Rabi: F004 only = 80000.0
        assert rows[("Manual", "Rabi")] == pytest.approx(80000.0, abs=0.01)

    def test_excludes_null_irrigation_type(self, spark, write_bronze_csv):
        df = _silver_df(spark, write_bronze_csv)
        null_row = df.filter(col(SilverColumns.FARM_ID) == "F001").withColumn(
            SilverColumns.IRRIGATION_TYPE, lit(None).cast(StringType())
        )
        df_with_null = df.union(null_row)
        result = total_water_by_irrigation_season(df_with_null)
        irr_types = [r[GoldColumns.IRRIGATION_TYPE] for r in result.collect()]
        assert None not in irr_types

    def test_excludes_null_season(self, spark, write_bronze_csv):
        df = _silver_df(spark, write_bronze_csv)
        null_row = df.filter(col(SilverColumns.FARM_ID) == "F001").withColumn(
            SilverColumns.SEASON, lit(None).cast(StringType())
        )
        df_with_null = df.union(null_row)
        result = total_water_by_irrigation_season(df_with_null)
        seasons = [r[GoldColumns.SEASON] for r in result.collect()]
        assert None not in seasons

    def test_excludes_null_water_usage_from_sum(self, spark, write_bronze_csv):
        df = _silver_df(spark, write_bronze_csv)
        # Null F001 water_usage — Sprinkler/Kharif should show 0 (F001 excluded, no other row)
        df_null_water = df.withColumn(
            SilverColumns.WATER_USAGE_CUBIC_METERS,
            when(col(SilverColumns.FARM_ID) == "F001", lit(None).cast(DoubleType())).otherwise(
                col(SilverColumns.WATER_USAGE_CUBIC_METERS)
            ),
        )
        result = total_water_by_irrigation_season(df_null_water)
        rows = {
            (r[GoldColumns.IRRIGATION_TYPE], r[GoldColumns.SEASON]): r[GoldColumns.TOTAL_WATER_CUBIC_METERS]
            for r in result.collect()
        }
        # F001 null water excluded + F003 is Sprinkler/Rabi, not Kharif
        # Sprinkler/Kharif: only F001 (now null) → group may disappear or sum=0 depending on filter
        # total_water_by_irrigation_season filters null water_usage, so Sprinkler/Kharif disappears
        assert ("Sprinkler", "Kharif") not in rows


class TestWriteGold:
    def test_write_gold_avg_idempotency(self, spark, write_bronze_csv, tmp_path):
        df = _silver_df(spark, write_bronze_csv)
        result = avg_yield_by_crop(df)
        table_path = str(tmp_path / "gold_avg")
        write_gold_avg(spark, result, table_path)
        write_gold_avg(spark, result, table_path)
        final = spark.read.format("delta").load(table_path)
        assert final.count() == 2

    def test_write_gold_water_idempotency(self, spark, write_bronze_csv, tmp_path):
        df = _silver_df(spark, write_bronze_csv)
        result = total_water_by_irrigation_season(df)
        table_path = str(tmp_path / "gold_water")
        write_gold_water(spark, result, table_path)
        write_gold_water(spark, result, table_path)
        final = spark.read.format("delta").load(table_path)
        assert final.count() == _EXPECTED_PAIR_COUNT
