"""Unit tests for src/bronze/ingest.py (Bronze Raw Ingestion — US1)."""

from datetime import datetime, timezone

import pytest
from pyspark.sql.types import TimestampType

from src.bronze.ingest import add_ingestion_date, read_csv, write_bronze
from src.constants import BronzeColumns

_GOOD_ROWS = [
    "F001,Cotton,329.4,Sprinkler,8.14,2.21,14.44,Loamy,Kharif,76648.2",
    "F002,Carrot,18.67,Manual,4.77,4.36,42.91,Peaty,Kharif,68725.54",
    "F003,Wheat,200.0,Drip,5.00,1.50,20.00,Sandy,Rabi,50000.0",
    "F004,Rice,150.0,Sprinkler,6.00,2.00,18.00,Clay,Kharif,80000.0",
    "F005,Maize,100.0,Manual,3.00,1.00,12.00,Loamy,Zaid,30000.0",
]

_EXPECTED_SOURCE_COLS = {
    "Farm_ID", "Crop_Type", "Farm_Area(acres)", "Irrigation_Type",
    "Fertilizer_Used(tons)", "Pesticide_Used(kg)", "Yield(tons)",
    "Soil_Type", "Season", "Water_Usage(cubic meters)",
}

_RUN_TIME = datetime(2026, 4, 6, 12, 0, 0, tzinfo=timezone.utc)


class TestReadCsv:
    def test_returns_all_source_columns(self, spark, write_bronze_csv):
        csv_path = write_bronze_csv(_GOOD_ROWS)
        df = read_csv(spark, csv_path)
        assert _EXPECTED_SOURCE_COLS == set(df.columns)

    def test_returns_correct_row_count(self, spark, write_bronze_csv):
        csv_path = write_bronze_csv(_GOOD_ROWS[:3])
        df = read_csv(spark, csv_path)
        assert df.count() == 3

    def test_raises_on_empty_csv(self, spark, write_bronze_csv):
        csv_path = write_bronze_csv([])
        with pytest.raises(ValueError, match="0 data rows"):
            read_csv(spark, csv_path)

    def test_raises_on_missing_file(self, spark, tmp_path):
        with pytest.raises(Exception):
            read_csv(spark, str(tmp_path / "nonexistent.csv"))


class TestAddIngestionDate:
    def test_ingestion_date_column_added(self, spark, write_bronze_csv):
        csv_path = write_bronze_csv(_GOOD_ROWS)
        df = read_csv(spark, csv_path)
        result = add_ingestion_date(df, _RUN_TIME)
        assert BronzeColumns.INGESTION_DATE in result.columns

    def test_ingestion_date_is_timestamp_type(self, spark, write_bronze_csv):
        csv_path = write_bronze_csv(_GOOD_ROWS)
        df = read_csv(spark, csv_path)
        result = add_ingestion_date(df, _RUN_TIME)
        date_field = [f for f in result.schema.fields if f.name == BronzeColumns.INGESTION_DATE][0]
        assert isinstance(date_field.dataType, TimestampType)

    def test_ingestion_date_same_for_all_rows(self, spark, write_bronze_csv):
        csv_path = write_bronze_csv(_GOOD_ROWS)
        df = read_csv(spark, csv_path)
        result = add_ingestion_date(df, _RUN_TIME)
        distinct_count = result.select(BronzeColumns.INGESTION_DATE).distinct().count()
        assert distinct_count == 1

    def test_original_columns_preserved(self, spark, write_bronze_csv):
        csv_path = write_bronze_csv(_GOOD_ROWS)
        df = read_csv(spark, csv_path)
        result = add_ingestion_date(df, _RUN_TIME)
        assert _EXPECTED_SOURCE_COLS.issubset(set(result.columns))

    def test_row_count_unchanged(self, spark, write_bronze_csv):
        csv_path = write_bronze_csv(_GOOD_ROWS)
        df = read_csv(spark, csv_path)
        result = add_ingestion_date(df, _RUN_TIME)
        assert result.count() == len(_GOOD_ROWS)


class TestWriteBronze:
    def test_writes_correct_row_count(self, spark, write_bronze_csv, tmp_path):
        csv_path = write_bronze_csv(_GOOD_ROWS)
        df = read_csv(spark, csv_path)
        bronze_df = add_ingestion_date(df, _RUN_TIME)
        table_path = str(tmp_path / "bronze_table")
        write_bronze(spark, bronze_df, table_path)
        result = spark.read.format("delta").load(table_path)
        assert result.count() == len(_GOOD_ROWS)

    def test_overwrite_idempotency(self, spark, write_bronze_csv, tmp_path):
        csv_path = write_bronze_csv(_GOOD_ROWS)
        df = read_csv(spark, csv_path)
        bronze_df = add_ingestion_date(df, _RUN_TIME)
        table_path = str(tmp_path / "bronze_idem_table")
        write_bronze(spark, bronze_df, table_path)
        write_bronze(spark, bronze_df, table_path)
        result = spark.read.format("delta").load(table_path)
        assert result.count() == len(_GOOD_ROWS)
