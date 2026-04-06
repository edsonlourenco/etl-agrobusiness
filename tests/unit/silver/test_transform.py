"""Unit tests for src/silver/transform.py (Silver Cleansing — US2)."""

import pytest
from pyspark.sql.types import DoubleType, StringType

from src.bronze.ingest import add_ingestion_date, read_csv
from src.constants import MANDATORY_NUMERIC_COLUMNS, NUMERIC_COLUMNS, SILVER_COLUMN_MAP, SilverColumns
from src.silver.transform import cast_types, deduplicate, rename_columns, validate_schema, write_silver
from datetime import datetime, timezone

_RUN_TIME = datetime(2026, 4, 6, 12, 0, 0, tzinfo=timezone.utc)

_GOOD_ROWS = [
    "F001,Cotton,329.4,Sprinkler,8.14,2.21,14.44,Loamy,Kharif,76648.2",
    "F002,Carrot,18.67,Manual,4.77,4.36,42.91,Peaty,Kharif,68725.54",
    "F003,Wheat,200.0,Drip,5.00,1.50,20.00,Sandy,Rabi,50000.0",
]

_DUPLICATE_ROWS = _GOOD_ROWS + [
    # Duplicate farm_id F001
    "F001,Cotton,329.4,Sprinkler,8.14,2.21,14.44,Loamy,Kharif,76648.2",
    "F001,Cotton,329.4,Sprinkler,8.14,2.21,14.44,Loamy,Kharif,76648.2",
]

_BAD_CAST_ROWS = _GOOD_ROWS + [
    # farm_area_acres = "NOT_A_NUMBER" — mandatory numeric, dropped in Silver
    "F004,Rice,NOT_A_NUMBER,Sprinkler,6.00,2.00,18.00,Clay,Kharif,80000.0",
]


def _bronze_df(spark, write_bronze_csv, rows):
    """Helper: read rows as a Bronze DataFrame (all strings + ingestion_date)."""
    csv_path = write_bronze_csv(rows)
    raw = read_csv(spark, csv_path)
    return add_ingestion_date(raw, _RUN_TIME)


class TestValidateSchema:
    def test_passes_when_all_columns_present(self, spark, write_bronze_csv):
        df = _bronze_df(spark, write_bronze_csv, _GOOD_ROWS)
        validate_schema(df)  # Should not raise

    def test_raises_when_column_missing(self, spark, tmp_path):
        # CSV missing Farm_ID column
        header = "Crop_Type,Farm_Area(acres),Irrigation_Type,Fertilizer_Used(tons),Pesticide_Used(kg),Yield(tons),Soil_Type,Season,Water_Usage(cubic meters)"
        csv_file = tmp_path / "missing_col.csv"
        csv_file.write_text(header + "\nCotton,329.4,Sprinkler,8.14,2.21,14.44,Loamy,Kharif,76648.2\n")
        df = spark.read.option("header", "true").option("inferSchema", "false").csv(str(csv_file))
        with pytest.raises(ValueError, match="Farm_ID"):
            validate_schema(df)


class TestRenameColumns:
    def test_all_columns_renamed_to_snake_case(self, spark, write_bronze_csv):
        df = _bronze_df(spark, write_bronze_csv, _GOOD_ROWS)
        result = rename_columns(df)
        expected = set(SILVER_COLUMN_MAP.values())
        assert expected == set(result.columns)

    def test_no_original_column_names_remain(self, spark, write_bronze_csv):
        df = _bronze_df(spark, write_bronze_csv, _GOOD_ROWS)
        result = rename_columns(df)
        original_names = set(SILVER_COLUMN_MAP.keys()) - set(SILVER_COLUMN_MAP.values())
        for name in original_names:
            assert name not in result.columns

    def test_row_count_unchanged(self, spark, write_bronze_csv):
        df = _bronze_df(spark, write_bronze_csv, _GOOD_ROWS)
        result = rename_columns(df)
        assert result.count() == len(_GOOD_ROWS)


class TestCastTypes:
    def test_numeric_columns_are_double_type(self, spark, write_bronze_csv):
        df = _bronze_df(spark, write_bronze_csv, _GOOD_ROWS)
        renamed = rename_columns(df)
        result = cast_types(renamed)
        for col_name in NUMERIC_COLUMNS:
            field = [f for f in result.schema.fields if f.name == col_name][0]
            assert isinstance(field.dataType, DoubleType), f"{col_name} should be DoubleType"

    def test_mandatory_cast_failure_drops_row(self, spark, write_bronze_csv):
        df = _bronze_df(spark, write_bronze_csv, _BAD_CAST_ROWS)
        renamed = rename_columns(df)
        result = cast_types(renamed)
        farm_ids = [r[SilverColumns.FARM_ID] for r in result.collect()]
        assert "F004" not in farm_ids

    def test_good_rows_all_retained(self, spark, write_bronze_csv):
        df = _bronze_df(spark, write_bronze_csv, _BAD_CAST_ROWS)
        renamed = rename_columns(df)
        result = cast_types(renamed)
        assert result.count() == len(_GOOD_ROWS)

    def test_string_columns_remain_string(self, spark, write_bronze_csv):
        df = _bronze_df(spark, write_bronze_csv, _GOOD_ROWS)
        renamed = rename_columns(df)
        result = cast_types(renamed)
        string_cols = [SilverColumns.FARM_ID, SilverColumns.CROP_TYPE, SilverColumns.IRRIGATION_TYPE]
        for col_name in string_cols:
            field = [f for f in result.schema.fields if f.name == col_name][0]
            assert isinstance(field.dataType, StringType), f"{col_name} should remain StringType"


class TestDeduplicate:
    def test_removes_duplicate_farm_ids(self, spark, write_bronze_csv):
        df = _bronze_df(spark, write_bronze_csv, _DUPLICATE_ROWS)
        renamed = rename_columns(df)
        typed = cast_types(renamed)
        result = deduplicate(typed)
        farm_ids = [r[SilverColumns.FARM_ID] for r in result.collect()]
        assert len(farm_ids) == len(set(farm_ids))

    def test_retains_correct_unique_count(self, spark, write_bronze_csv):
        df = _bronze_df(spark, write_bronze_csv, _DUPLICATE_ROWS)
        renamed = rename_columns(df)
        typed = cast_types(renamed)
        result = deduplicate(typed)
        assert result.count() == 3  # F001, F002, F003

    def test_raises_on_null_farm_id(self, spark, write_bronze_csv):
        # Null Farm_ID comes from an empty value in CSV
        null_rows = [",Cotton,329.4,Sprinkler,8.14,2.21,14.44,Loamy,Kharif,76648.2"]
        df = _bronze_df(spark, write_bronze_csv, null_rows)
        renamed = rename_columns(df)
        typed = cast_types(renamed)
        with pytest.raises(ValueError, match="null farm_id"):
            deduplicate(typed)


class TestWriteSilver:
    def test_writes_correct_row_count(self, spark, write_bronze_csv, tmp_path):
        df = _bronze_df(spark, write_bronze_csv, _GOOD_ROWS)
        df_silver = deduplicate(cast_types(rename_columns(df)))
        table_path = str(tmp_path / "silver_table")
        write_silver(spark, df_silver, table_path)
        result = spark.read.format("delta").load(table_path)
        assert result.count() == len(_GOOD_ROWS)

    def test_overwrite_idempotency(self, spark, write_bronze_csv, tmp_path):
        df = _bronze_df(spark, write_bronze_csv, _GOOD_ROWS)
        df_silver = deduplicate(cast_types(rename_columns(df)))
        table_path = str(tmp_path / "silver_idem_table")
        write_silver(spark, df_silver, table_path)
        write_silver(spark, df_silver, table_path)
        result = spark.read.format("delta").load(table_path)
        assert result.count() == len(_GOOD_ROWS)

    def test_output_schema_has_double_numeric_columns(self, spark, write_bronze_csv, tmp_path):
        df = _bronze_df(spark, write_bronze_csv, _GOOD_ROWS)
        df_silver = deduplicate(cast_types(rename_columns(df)))
        table_path = str(tmp_path / "silver_schema_check")
        write_silver(spark, df_silver, table_path)
        result = spark.read.format("delta").load(table_path)
        for col_name in NUMERIC_COLUMNS:
            field = [f for f in result.schema.fields if f.name == col_name][0]
            assert isinstance(field.dataType, DoubleType)
