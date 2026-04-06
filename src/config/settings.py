"""Environment-variable-driven configuration for the ETL pipeline."""

import os
from pathlib import Path

_PROJECT_ROOT = Path(__file__).resolve().parents[2]


def _resolve(env_var: str, default: str) -> str:
    value = os.environ.get(env_var, default)
    return value


LANDING_ZONE_PATH: str = _resolve("LANDING_ZONE_PATH", str(_PROJECT_ROOT / "datalake" / "landing-zone"))
SOURCE_FILENAME: str = _resolve("SOURCE_FILENAME", "agriculture_dataset.csv")
LAKEHOUSE_PATH: str = _resolve("LAKEHOUSE_PATH", str(_PROJECT_ROOT / "lakehouse"))
CATALOG_NAME: str = _resolve("CATALOG_NAME", "agrobusiness")
BRONZE_SCHEMA: str = _resolve("BRONZE_SCHEMA", "agriculture_bronze")
SILVER_SCHEMA: str = _resolve("SILVER_SCHEMA", "agriculture_silver")
GOLD_SCHEMA: str = _resolve("GOLD_SCHEMA", "agriculture_gold")

# Delta table paths inside the lakehouse
BRONZE_TABLE: str = str(Path(LAKEHOUSE_PATH) / CATALOG_NAME / BRONZE_SCHEMA / "farm_raw")
SILVER_TABLE: str = str(Path(LAKEHOUSE_PATH) / CATALOG_NAME / SILVER_SCHEMA / "farm_clean")
GOLD_AVG_TABLE: str = str(Path(LAKEHOUSE_PATH) / CATALOG_NAME / GOLD_SCHEMA / "avg_yield_by_crop_type")
GOLD_WATER_TABLE: str = str(Path(LAKEHOUSE_PATH) / CATALOG_NAME / GOLD_SCHEMA / "total_water_by_irrigation_season")
