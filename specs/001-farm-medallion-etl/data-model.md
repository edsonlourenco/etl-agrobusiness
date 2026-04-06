# Data Model: Farm Medallion ETL Pipeline

**Branch**: `001-farm-medallion-etl` | **Date**: 2026-04-06

---

## Source: Landing Zone CSV

**File**: `datalake/landing-zone/agriculture_dataset.csv`  
**Format**: CSV with header row  
**Row count**: ~50 records (complete snapshot; changes on each pipeline run)

| Column Name (CSV)         | Data Type (inferred) | Notes                        |
|---------------------------|----------------------|------------------------------|
| Farm_ID                   | String               | Natural identifier (e.g., F001) |
| Crop_Type                 | String               | e.g., Cotton, Carrot          |
| Farm_Area(acres)          | Double               | Decimal area value            |
| Irrigation_Type           | String               | e.g., Sprinkler, Manual       |
| Fertilizer_Used(tons)     | Double               | Decimal quantity              |
| Pesticide_Used(kg)        | Double               | Decimal quantity              |
| Yield(tons)               | Double               | Decimal crop yield            |
| Soil_Type                 | String               | e.g., Loamy, Peaty            |
| Season                    | String               | e.g., Kharif, Rabi, Zaid     |
| Water_Usage(cubic meters) | Double               | Decimal volume                |

---

## Bronze Layer: `agrobusiness.agriculture_bronze`

**Table**: `agrobusiness.agriculture_bronze`  
**Format**: Delta Lake (stored under `lakehouse/agrobusiness/agriculture_bronze/`)  
**Write mode**: Full overwrite on each pipeline run  
**Partitioning**: None (dataset is small; partitioning adds complexity without benefit)

### Schema

| Column Name               | Delta Type  | Nullable | Notes                                     |
|---------------------------|-------------|----------|-------------------------------------------|
| Farm_ID                   | STRING      | YES      | Original column name preserved            |
| Crop_Type                 | STRING      | YES      | Original column name preserved            |
| Farm_Area(acres)          | STRING      | YES      | Read as string; cast deferred to Silver   |
| Irrigation_Type           | STRING      | YES      | Original column name preserved            |
| Fertilizer_Used(tons)     | STRING      | YES      | Read as string; cast deferred to Silver   |
| Pesticide_Used(kg)        | STRING      | YES      | Read as string; cast deferred to Silver   |
| Yield(tons)               | STRING      | YES      | Read as string; cast deferred to Silver   |
| Soil_Type                 | STRING      | YES      | Original column name preserved            |
| Season                    | STRING      | YES      | Original column name preserved            |
| Water_Usage(cubic meters) | STRING      | YES      | Read as string; cast deferred to Silver   |
| ingestion_date            | TIMESTAMP   | NO       | Pipeline run start time; same for all rows in a run |

**Design note**: All columns from CSV are read as STRING at Bronze. This is intentional — Bronze
preserves raw data exactly as received. Type coercion is the responsibility of Silver, ensuring
Bronze always has a complete, faithful copy of the source even if types change in future versions.

### Constraints

- Bronze MUST NOT apply any filter, rename, or aggregation.
- If `Farm_ID` (or any column) is missing from the source CSV header, the pipeline halts at Bronze.
- `ingestion_date` is NOT `NULL`; it is set to `current_timestamp()` at pipeline start.

---

## Silver Layer: `agrobusiness.agriculture_silver`

**Table**: `agrobusiness.agriculture_silver`  
**Format**: Delta Lake (stored under `lakehouse/agrobusiness/agriculture_silver/`)  
**Write mode**: Full overwrite on each pipeline run  
**Partitioning**: None

### Schema

| Column Name              | Delta Type  | Nullable | Business Meaning                           |
|--------------------------|-------------|----------|--------------------------------------------|
| farm_id                  | STRING      | NO       | Unique farm identifier (dedup key)         |
| crop_type                | STRING      | YES      | Type of crop grown                         |
| farm_area_acres          | DOUBLE      | YES      | Farm land area in acres                    |
| irrigation_type          | STRING      | YES      | Irrigation method used                     |
| fertilizer_used_tons     | DOUBLE      | YES      | Fertilizer consumption in tons             |
| pesticide_used_kg        | DOUBLE      | YES      | Pesticide consumption in kilograms         |
| yield_tons               | DOUBLE      | YES      | Crop yield in tons (null allowed; excluded at Gold) |
| soil_type                | STRING      | YES      | Type of soil                               |
| season                   | STRING      | YES      | Growing season (e.g., Kharif, Rabi, Zaid)  |
| water_usage_cubic_meters | DOUBLE      | YES      | Water consumption in cubic meters (null allowed; excluded at Gold) |
| ingestion_date           | TIMESTAMP   | NO       | Carried through from Bronze unchanged      |

### Transformation Rules

1. **Column rename**: All columns renamed per `SILVER_COLUMN_MAP` constant (see `src/constants.py`).
2. **Type cast**: `farm_area_acres`, `fertilizer_used_tons`, `pesticide_used_kg` → `DOUBLE`.
   `yield_tons`, `water_usage_cubic_meters` → `DOUBLE` (nulls retained).
3. **Deduplication**: `dropDuplicates(["farm_id"])` — retains first occurrence per `farm_id`.
4. **Null guard**: any record with a null `farm_id` after rename causes pipeline halt.
5. **Schema validation**: all 11 expected Bronze column names checked before transformation begins.

### Constraints

- `farm_id` is NOT NULL; pipeline halts if null values are found.
- Numeric columns that fail `DOUBLE` cast become null; records with null in the mandatory-cast
  subset (`farm_area_acres`, `fertilizer_used_tons`, `pesticide_used_kg`) are dropped and logged.
- `yield_tons` and `water_usage_cubic_meters` retain null values — they are excluded at aggregation.

---

## Gold Layer: `agrobusiness.agriculture_gold`

**Schema**: `agrobusiness.agriculture_gold`  
**Format**: Delta Lake  
**Write mode**: Full overwrite per table on each pipeline run

### Table 1: `avg_yield_by_crop_type`

**Business question**: Which crop types are most productive on average (measured in yield per ton)?

**Table**: `agrobusiness.agriculture_gold.avg_yield_by_crop_type`

| Column Name    | Delta Type | Nullable | Notes                                       |
|----------------|------------|----------|---------------------------------------------|
| crop_type      | STRING     | NO       | Aggregation key; null values excluded       |
| avg_yield_tons | DOUBLE     | NO       | `avg(yield_tons)` — null yields excluded from avg |

**Derivation**:
```sql
SELECT crop_type, ROUND(AVG(yield_tons), 2) AS avg_yield_tons
FROM agrobusiness.agriculture_silver
WHERE crop_type IS NOT NULL AND yield_tons IS NOT NULL
GROUP BY crop_type
ORDER BY avg_yield_tons DESC
```

---

### Table 2: `total_water_by_irrigation_season`

**Business question**: How much water does each irrigation method consume per growing season?

**Table**: `agrobusiness.agriculture_gold.total_water_by_irrigation_season`

| Column Name              | Delta Type | Nullable | Notes                                            |
|--------------------------|------------|----------|--------------------------------------------------|
| irrigation_type          | STRING     | NO       | Grouping key; null values excluded               |
| season                   | STRING     | NO       | Grouping key; null values excluded               |
| total_water_cubic_meters | DOUBLE     | NO       | `sum(water_usage_cubic_meters)` — nulls excluded |

**Derivation**:
```sql
SELECT irrigation_type, season,
       SUM(water_usage_cubic_meters) AS total_water_cubic_meters
FROM agrobusiness.agriculture_silver
WHERE irrigation_type IS NOT NULL
  AND season IS NOT NULL
  AND water_usage_cubic_meters IS NOT NULL
GROUP BY irrigation_type, season
ORDER BY irrigation_type, season
```

---

## Entity Relationships

```
CSV (Landing Zone)
    │
    │ read (raw, no cast)
    ▼
agriculture_bronze          ← 11 columns (all STRING + TIMESTAMP)
    │
    │ rename + cast + dedup
    ▼
agriculture_silver          ← 11 columns (typed, snake_case)
    │
    ├─────────────────────────────────┐
    │ GROUP BY crop_type              │ GROUP BY irrigation_type, season
    ▼                                 ▼
avg_yield_by_crop_type     total_water_by_irrigation_season
(Gold table 1)             (Gold table 2)
```

---

## State Transitions

| Entity              | Pipeline Start         | After Bronze Run       | After Silver Run       | After Gold Run         |
|---------------------|------------------------|------------------------|------------------------|------------------------|
| `agriculture_bronze`| May not exist / stale  | Overwritten with fresh raw data + ingestion_date | Unchanged | Unchanged |
| `agriculture_silver`| May not exist / stale  | Unchanged              | Overwritten with clean typed data | Unchanged |
| `avg_yield_by_crop_type` | May not exist / stale | Unchanged | Unchanged | Overwritten with aggregated data |
| `total_water_by_irrigation_season` | May not exist / stale | Unchanged | Unchanged | Overwritten with aggregated data |

---

## Constants Module (`src/constants.py`)

```python
# Column name constants — source of truth for all raw CSV column names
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

# Column name constants — Silver snake_case names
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

# Gold output column names
class GoldColumns:
    CROP_TYPE = "crop_type"
    AVG_YIELD_TONS = "avg_yield_tons"
    IRRIGATION_TYPE = "irrigation_type"
    SEASON = "season"
    TOTAL_WATER_CUBIC_METERS = "total_water_cubic_meters"

# Column rename mapping: Bronze → Silver
SILVER_COLUMN_MAP: dict[str, str] = {
    BronzeColumns.FARM_ID:          SilverColumns.FARM_ID,
    BronzeColumns.CROP_TYPE:        SilverColumns.CROP_TYPE,
    BronzeColumns.FARM_AREA:        SilverColumns.FARM_AREA_ACRES,
    BronzeColumns.IRRIGATION_TYPE:  SilverColumns.IRRIGATION_TYPE,
    BronzeColumns.FERTILIZER_USED:  SilverColumns.FERTILIZER_USED_TONS,
    BronzeColumns.PESTICIDE_USED:   SilverColumns.PESTICIDE_USED_KG,
    BronzeColumns.YIELD:            SilverColumns.YIELD_TONS,
    BronzeColumns.SOIL_TYPE:        SilverColumns.SOIL_TYPE,
    BronzeColumns.SEASON:           SilverColumns.SEASON,
    BronzeColumns.WATER_USAGE:      SilverColumns.WATER_USAGE_CUBIC_METERS,
    BronzeColumns.INGESTION_DATE:   SilverColumns.INGESTION_DATE,
}

# Columns that must not be null after cast (pipeline halts if violated)
MANDATORY_NUMERIC_COLUMNS = [
    SilverColumns.FARM_AREA_ACRES,
    SilverColumns.FERTILIZER_USED_TONS,
    SilverColumns.PESTICIDE_USED_KG,
]

# Columns cast to Double in Silver
NUMERIC_COLUMNS = MANDATORY_NUMERIC_COLUMNS + [
    SilverColumns.YIELD_TONS,
    SilverColumns.WATER_USAGE_CUBIC_METERS,
]
```
