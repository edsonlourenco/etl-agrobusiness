"""Integration tests for the full Medallion ETL pipeline (US4)."""

from datetime import datetime, timezone
from pathlib import Path

import pytest

from src.bronze.ingest import add_ingestion_date, read_csv, write_bronze
from src.gold.aggregate import (
    avg_yield_by_crop,
    total_water_by_irrigation_season,
    write_gold_avg,
    write_gold_water,
)
from src.silver.transform import cast_types, deduplicate, rename_columns, validate_schema, write_silver

_CSV_CONTENT = (
    "Farm_ID,Crop_Type,Farm_Area(acres),Irrigation_Type,Fertilizer_Used(tons),"
    "Pesticide_Used(kg),Yield(tons),Soil_Type,Season,Water_Usage(cubic meters)\n"
    "F001,Cotton,329.4,Sprinkler,8.14,2.21,14.44,Loamy,Kharif,76648.2\n"
    "F002,Carrot,18.67,Manual,4.77,4.36,42.91,Peaty,Kharif,68725.54\n"
    "F003,Wheat,200.0,Drip,5.00,1.50,20.00,Sandy,Rabi,50000.0\n"
    "F004,Rice,150.0,Sprinkler,6.00,2.00,18.00,Clay,Kharif,80000.0\n"
    "F005,Maize,100.0,Manual,3.00,1.00,12.00,Loamy,Zaid,30000.0\n"
    "F006,Cotton,180.0,Drip,4.00,1.20,15.00,Loamy,Rabi,40000.0\n"
    "F007,Wheat,120.0,Manual,3.50,1.10,25.00,Sandy,Kharif,35000.0\n"
    "F008,Rice,130.0,Drip,4.50,1.80,16.00,Clay,Rabi,45000.0\n"
    "F009,Maize,90.0,Sprinkler,2.50,0.80,11.00,Sandy,Kharif,28000.0\n"
    "F010,Carrot,25.0,Manual,5.50,4.00,45.00,Peaty,Rabi,70000.0\n"
)

# 10 unique farm_ids → Silver = 10 rows
# crop_types: Cotton, Carrot, Wheat, Rice, Maize → 5 rows in Gold-avg
# (irrigation_type, season) pairs:
#   Sprinkler/Kharif: F001, F004, F009
#   Manual/Kharif: F002, F007
#   Drip/Rabi: F003, F006, F008
#   Manual/Zaid: F005
#   Manual/Rabi: F010
# → 5 unique pairs in Gold-water
_EXPECTED_SILVER_COUNT = 10
_EXPECTED_GOLD_AVG_COUNT = 5    # 5 distinct crop types
_EXPECTED_GOLD_WATER_COUNT = 5  # 5 distinct (irrigation, season) pairs


def _run_pipeline(spark, csv_path: str, tmp_path: Path) -> dict[str, str]:
    """Run the full pipeline and return a dict of {layer: table_path}."""
    run_time = datetime(2026, 4, 6, 12, 0, 0, tzinfo=timezone.utc)

    bronze_path = str(tmp_path / "bronze")
    silver_path = str(tmp_path / "silver")
    gold_avg_path = str(tmp_path / "gold_avg")
    gold_water_path = str(tmp_path / "gold_water")

    # Bronze
    raw_df = read_csv(spark, csv_path)
    bronze_df = add_ingestion_date(raw_df, run_time)
    write_bronze(spark, bronze_df, bronze_path)

    # Silver
    bronze_read = spark.read.format("delta").load(bronze_path)
    validate_schema(bronze_read)
    silver_df = deduplicate(cast_types(rename_columns(bronze_read)))
    write_silver(spark, silver_df, silver_path)

    # Gold
    silver_read = spark.read.format("delta").load(silver_path)
    avg_df = avg_yield_by_crop(silver_read)
    write_gold_avg(spark, avg_df, gold_avg_path)

    water_df = total_water_by_irrigation_season(silver_read)
    write_gold_water(spark, water_df, gold_water_path)

    return {
        "bronze": bronze_path,
        "silver": silver_path,
        "gold_avg": gold_avg_path,
        "gold_water": gold_water_path,
    }


class TestPipelineCorrectness:
    def test_pipeline_run_produces_correct_counts(self, spark, tmp_path):
        csv_file = tmp_path / "farm.csv"
        csv_file.write_text(_CSV_CONTENT)

        paths = _run_pipeline(spark, str(csv_file), tmp_path / "tables_run1")

        bronze_count = spark.read.format("delta").load(paths["bronze"]).count()
        silver_count = spark.read.format("delta").load(paths["silver"]).count()
        gold_avg_count = spark.read.format("delta").load(paths["gold_avg"]).count()
        gold_water_count = spark.read.format("delta").load(paths["gold_water"]).count()

        assert bronze_count == 10, f"Bronze expected 10, got {bronze_count}"
        assert silver_count == _EXPECTED_SILVER_COUNT, f"Silver expected {_EXPECTED_SILVER_COUNT}, got {silver_count}"
        assert gold_avg_count == _EXPECTED_GOLD_AVG_COUNT, f"Gold avg expected {_EXPECTED_GOLD_AVG_COUNT}, got {gold_avg_count}"
        assert gold_water_count == _EXPECTED_GOLD_WATER_COUNT, f"Gold water expected {_EXPECTED_GOLD_WATER_COUNT}, got {gold_water_count}"

    def test_silver_has_no_duplicate_farm_ids(self, spark, tmp_path):
        csv_file = tmp_path / "farm.csv"
        csv_file.write_text(_CSV_CONTENT)
        paths = _run_pipeline(spark, str(csv_file), tmp_path / "tables_dedup")
        silver_df = spark.read.format("delta").load(paths["silver"])
        total = silver_df.count()
        distinct = silver_df.select("farm_id").distinct().count()
        assert total == distinct, "Silver contains duplicate farm_id values"

    def test_gold_avg_columns_are_correct(self, spark, tmp_path):
        csv_file = tmp_path / "farm.csv"
        csv_file.write_text(_CSV_CONTENT)
        paths = _run_pipeline(spark, str(csv_file), tmp_path / "tables_schema")
        gold_avg = spark.read.format("delta").load(paths["gold_avg"])
        assert set(gold_avg.columns) == {"crop_type", "avg_yield_tons"}


class TestPipelineIdempotency:
    def test_pipeline_is_idempotent(self, spark, tmp_path):
        csv_file = tmp_path / "farm.csv"
        csv_file.write_text(_CSV_CONTENT)

        paths1 = _run_pipeline(spark, str(csv_file), tmp_path / "tables_idem")
        paths2 = _run_pipeline(spark, str(csv_file), tmp_path / "tables_idem")

        for layer, path in paths1.items():
            count1 = spark.read.format("delta").load(path).count()
            count2 = spark.read.format("delta").load(paths2[layer]).count()
            assert count1 == count2, (
                f"Idempotency failed on layer '{layer}': run1={count1}, run2={count2}"
            )
