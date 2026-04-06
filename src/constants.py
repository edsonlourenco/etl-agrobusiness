"""Column name constants and mapping for the Medallion ETL pipeline."""


class BronzeColumns:
    FARM_ID = "Farm_ID"
    CROP_TYPE = "Crop_Type"
    FARM_AREA = "Farm_Area(acres)"
    IRRIGATION_TYPE = "Irrigation_Type"
    FERTILIZER_USED = "Fertilizer_Used(tons)"
    PESTICIDE_USED = "Pesticide_Used(kg)"
    YIELD = "Yield(tons)"
    SOIL_TYPE = "Soil_Type"
    SEASON = "Season"
    WATER_USAGE = "Water_Usage(cubic meters)"
    INGESTION_DATE = "ingestion_date"


class SilverColumns:
    FARM_ID = "farm_id"
    CROP_TYPE = "crop_type"
    FARM_AREA_ACRES = "farm_area_acres"
    IRRIGATION_TYPE = "irrigation_type"
    FERTILIZER_USED_TONS = "fertilizer_used_tons"
    PESTICIDE_USED_KG = "pesticide_used_kg"
    YIELD_TONS = "yield_tons"
    SOIL_TYPE = "soil_type"
    SEASON = "season"
    WATER_USAGE_CUBIC_METERS = "water_usage_cubic_meters"
    INGESTION_DATE = "ingestion_date"


class GoldColumns:
    CROP_TYPE = "crop_type"
    AVG_YIELD_TONS = "avg_yield_tons"
    IRRIGATION_TYPE = "irrigation_type"
    SEASON = "season"
    TOTAL_WATER_CUBIC_METERS = "total_water_cubic_meters"


SILVER_COLUMN_MAP: dict[str, str] = {
    BronzeColumns.FARM_ID: SilverColumns.FARM_ID,
    BronzeColumns.CROP_TYPE: SilverColumns.CROP_TYPE,
    BronzeColumns.FARM_AREA: SilverColumns.FARM_AREA_ACRES,
    BronzeColumns.IRRIGATION_TYPE: SilverColumns.IRRIGATION_TYPE,
    BronzeColumns.FERTILIZER_USED: SilverColumns.FERTILIZER_USED_TONS,
    BronzeColumns.PESTICIDE_USED: SilverColumns.PESTICIDE_USED_KG,
    BronzeColumns.YIELD: SilverColumns.YIELD_TONS,
    BronzeColumns.SOIL_TYPE: SilverColumns.SOIL_TYPE,
    BronzeColumns.SEASON: SilverColumns.SEASON,
    BronzeColumns.WATER_USAGE: SilverColumns.WATER_USAGE_CUBIC_METERS,
    BronzeColumns.INGESTION_DATE: SilverColumns.INGESTION_DATE,
}

# Columns that must not be null after cast; records with null here are dropped.
MANDATORY_NUMERIC_COLUMNS: list[str] = [
    SilverColumns.FARM_AREA_ACRES,
    SilverColumns.FERTILIZER_USED_TONS,
    SilverColumns.PESTICIDE_USED_KG,
]

# All columns cast to Double in Silver (mandatory + nullable).
NUMERIC_COLUMNS: list[str] = MANDATORY_NUMERIC_COLUMNS + [
    SilverColumns.YIELD_TONS,
    SilverColumns.WATER_USAGE_CUBIC_METERS,
]
