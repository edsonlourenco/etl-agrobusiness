"""Unit tests for src/config/settings.py."""

import importlib
import os


class TestDefaultSettings:
    def test_catalog_name_default(self):
        os.environ.pop("CATALOG_NAME", None)
        import src.config.settings as s
        importlib.reload(s)
        assert s.CATALOG_NAME == "agrobusiness"

    def test_schema_names_defaults(self):
        for var in ("BRONZE_SCHEMA", "SILVER_SCHEMA", "GOLD_SCHEMA"):
            os.environ.pop(var, None)
        import src.config.settings as s
        importlib.reload(s)
        assert s.BRONZE_SCHEMA == "agriculture_bronze"
        assert s.SILVER_SCHEMA == "agriculture_silver"
        assert s.GOLD_SCHEMA == "agriculture_gold"

    def test_table_names_are_qualified(self):
        import src.config.settings as s
        importlib.reload(s)
        assert s.BRONZE_SCHEMA in s.BRONZE_TABLE
        assert s.SILVER_SCHEMA in s.SILVER_TABLE
        assert "avg_yield_by_crop_type" in s.GOLD_AVG_TABLE
        assert "total_water_by_irrigation_season" in s.GOLD_WATER_TABLE
        assert "farm_raw" in s.BRONZE_TABLE
        assert "farm_clean" in s.SILVER_TABLE

    def test_env_override(self):
        os.environ["CATALOG_NAME"] = "test_catalog"
        import src.config.settings as s
        importlib.reload(s)
        assert s.CATALOG_NAME == "test_catalog"
        os.environ.pop("CATALOG_NAME")
        importlib.reload(s)

    def test_source_filename_default(self):
        os.environ.pop("SOURCE_FILENAME", None)
        import src.config.settings as s
        importlib.reload(s)
        assert s.SOURCE_FILENAME == "agriculture_dataset.csv"

    def test_landing_zone_path_contains_datalake(self):
        os.environ.pop("LANDING_ZONE_PATH", None)
        import src.config.settings as s
        importlib.reload(s)
        assert "datalake" in s.LANDING_ZONE_PATH

    def test_lakehouse_path_default(self):
        os.environ.pop("LAKEHOUSE_PATH", None)
        import src.config.settings as s
        importlib.reload(s)
        assert "lakehouse" in s.LAKEHOUSE_PATH
