# Research: Farm Medallion ETL Pipeline

**Branch**: `001-farm-medallion-etl` | **Date**: 2026-04-06

---

## 1. PySpark + Delta Lake Compatibility

**Decision**: PySpark 3.5.x paired with delta-spark 3.2.x.

**Rationale**: The delta-spark 3.2.x release line targets Spark 3.5.x. Mixing major versions (e.g., Spark 3.5 + delta-spark 2.x) causes `ClassNotFoundException` at runtime for the `DeltaCatalog`. Using these pinned versions ensures the `DeltaSparkSessionExtension` and `DeltaCatalog` classes are available at the correct Spark build. Pinned versions align with the last stable release pair as of April 2026.

**Pinned versions**:
- `pyspark==3.5.3`
- `delta-spark==3.2.1`

**Alternatives considered**:
- Spark 3.4 + delta-spark 2.4: compatible but older; no benefit for this project.
- Spark connecton (remote): not applicable for local single-node development.

---

## 2. Local Delta Metastore & Catalog Configuration

**Decision**: Configure a local Hive-compatible metastore at `{PROJECT_ROOT}/lakehouse/`, use `DeltaCatalog` as the catalog implementation, and name the catalog `agrobusiness`.

**Rationale**: Delta Lake 3.x supports Unity-Catalog-style local catalogs via the `org.apache.spark.sql.delta.catalog.DeltaCatalog`. Pointing `spark.sql.warehouse.dir` to `/lakehouse/` keeps all Delta table files and transaction logs inside the project. The catalog name `agrobusiness` scopes all table references (`agrobusiness.agriculture_bronze`, etc.) consistently across layers.

**SparkSession configuration**:
```python
SparkSession.builder \
    .appName("etl-agrobusiness") \
    .master("local[*]") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.sql.catalog.agrobusiness", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.sql.catalog.agrobusiness.warehouse", str(LAKEHOUSE_DIR)) \
    .config("spark.sql.defaultCatalog", "agrobusiness") \
    .config("spark.sql.warehouse.dir", str(LAKEHOUSE_DIR)) \
    .getOrCreate()
```

**Schemas created at startup**:
```sql
CREATE SCHEMA IF NOT EXISTS agrobusiness.agriculture_bronze;
CREATE SCHEMA IF NOT EXISTS agrobusiness.agriculture_silver;
CREATE SCHEMA IF NOT EXISTS agrobusiness.agriculture_gold;
```

**Alternatives considered**:
- Unity Catalog on Databricks: requires a cloud workspace — out of scope for local dev.
- Separate per-layer Spark sessions: unnecessary and expensive; a single shared session suffices.

---

## 3. Idempotency Strategy — Delta Overwrite

**Decision**: All three layers use `.mode("overwrite")` with `option("overwriteSchema", "true")` when writing Delta tables. No `MERGE INTO` or partition-level overwrite is used in this version.

**Rationale**: The source CSV is a complete point-in-time snapshot (not a streaming append). Each pipeline run represents a full reload of the dataset. Full overwrite is the simplest, most robust strategy for this pattern: it eliminates all prior state and writes the fresh result, making duplicate runs impossible by definition. Silver and Gold are fully derived from upstream layers; overwriting them is safe and correct.

`overwriteSchema=True` is required because Delta preserves schema metadata and would reject a write whose schema changes without explicit permission. Enabling it future-proofs against column additions.

**Alternatives considered**:
- `MERGE INTO` by `farm_id`: more complex, required only for incremental loads. Not warranted here.
- Partition-level overwrite: useful for large partitioned tables with daily increments. Not needed for a 50-row local dataset.

---

## 4. Column Rename Strategy in Silver

**Decision**: Rename columns in PySpark using a static dictionary mapping (`dict[str, str]`) defined in `src/constants.py`. Iterate with `df.withColumnRenamed()` in a loop or use a comprehension over `df.toDF(*[mapping.get(c, c) for c in df.columns])`.

**Rationale**: A declarative mapping in a constants module satisfies Constitution Principle III (no hard-coded column strings outside constants) and is easy to extend or audit. The `toDF()` approach renames all columns in a single operation, which is more efficient than chaining `withColumnRenamed()` calls.

**Exact mapping** (from spec FR-007):
```python
SILVER_COLUMN_MAP: dict[str, str] = {
    "Farm_ID":                   "farm_id",
    "Crop_Type":                 "crop_type",
    "Farm_Area(acres)":          "farm_area_acres",
    "Irrigation_Type":           "irrigation_type",
    "Fertilizer_Used(tons)":     "fertilizer_used_tons",
    "Pesticide_Used(kg)":        "pesticide_used_kg",
    "Yield(tons)":               "yield_tons",
    "Soil_Type":                 "soil_type",
    "Season":                    "season",
    "Water_Usage(cubic meters)": "water_usage_cubic_meters",
    "ingestion_date":            "ingestion_date",
}
```

---

## 5. Schema Validation at Silver Entry

**Decision**: Compare the actual Bronze DataFrame schema (column names only) against the set of expected source column names from `SILVER_COLUMN_MAP`. If any expected column is absent, raise `ValueError` and halt.

**Implementation pattern**:
```python
expected = set(SILVER_COLUMN_MAP.keys())
actual = set(df.columns)
missing = expected - actual
if missing:
    raise ValueError(f"Bronze schema missing mandatory columns: {missing}")
unexpected = actual - expected
for col in unexpected:
    logger.warning("Unexpected Bronze column (ignored): %s", col)
```

**Rationale**: Fail-fast on schema drift catches upstream changes early (Constitution Principle VII). Unexpectedly present columns are warned but do not halt the pipeline — they flow through Silver as-is (and are excluded from column mapping).

---

## 6. Numeric Type Casting with Null Safety

**Decision**: Cast numeric columns using `col(c).cast(DoubleType())`. Use a filter after casting to exclude records where any mandatory numeric column is null after the cast. Log the count of excluded records.

**Implementation pattern**:
```python
NUMERIC_COLUMNS = ["farm_area_acres", "fertilizer_used_tons", "pesticide_used_kg",
                   "yield_tons", "water_usage_cubic_meters"]
for silver_col in NUMERIC_COLUMNS:
    df = df.withColumn(silver_col, col(silver_col).cast(DoubleType()))
invalid_count = df.filter(
    reduce(lambda a, b: a | b, [col(c).isNull() for c in NUMERIC_COLUMNS])
).count()
if invalid_count > 0:
    logger.warning("Excluding %d records with non-castable numeric values", invalid_count)
df = df.dropna(subset=NUMERIC_COLUMNS)
```

Note: `yield_tons` and `water_usage_cubic_meters` nulls are retained in Silver (per spec FR-012) — they are excluded only from Gold aggregations. The `dropna` above should only target columns that genuinely cannot be null (e.g., `farm_area_acres`, `fertilizer_used_tons`, `pesticide_used_kg`). The exact subset is documented in `src/constants.py`.

---

## 7. Testing: pytest + PySpark Local Mode

**Decision**: Use `pytest` with a module-scoped `SparkSession` fixture in `tests/conftest.py`. Tests run against a temporary metastore path (`tmp_path_factory`) to avoid polluting the development `/lakehouse/`.

**SparkSession fixture pattern**:
```python
@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    warehouse = tmp_path_factory.mktemp("warehouse")
    spark = SparkSession.builder \
        .appName("test") \
        .master("local[*]") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.sql.warehouse.dir", str(warehouse)) \
        .getOrCreate()
    yield spark
    spark.stop()
```

**Test fixture data**: 5–10 row synthetic DataFrames created with `spark.createDataFrame(data, schema)`. No dependency on the real CSV.

**Coverage**: `pytest-cov` with `--cov=src --cov-report=term-missing`. Target ≥ 80%.

**Alternatives considered**:
- `chispa` library: nice for column-level DataFrame assertions, but adds a dependency. Plain `df.collect()` comparison is sufficient for this project size.
- Mocking `SparkSession`: anti-pattern for Spark testing — local mode is the correct approach.

---

## 8. Project Entry Point & Configuration

**Decision**: `run_pipeline.py` at the project root reads all configurable values from environment variables (with defaults). A `src/config/settings.py` module centralises the env-var reads using `os.environ.get()`.

**Configurable values**:
| Env Var | Default | Description |
|---|---|---|
| `LANDING_ZONE_PATH` | `datalake/landing-zone` | Directory containing source CSV files |
| `SOURCE_FILENAME` | `agriculture_dataset.csv` | Source CSV filename |
| `LAKEHOUSE_PATH` | `lakehouse` | Delta metastore root directory |
| `CATALOG_NAME` | `agrobusiness` | Spark catalog name |
| `BRONZE_SCHEMA` | `agriculture_bronze` | Bronze schema name |
| `SILVER_SCHEMA` | `agriculture_silver` | Silver schema name |
| `GOLD_SCHEMA` | `agriculture_gold` | Gold schema name |

**Rationale**: Env-var configuration satisfies Constitution Principle IV (no hard-coded paths) and makes the pipeline portable between local dev and CI/CD environments without code changes.

---

## 9. Dependency Management

**Decision**: `pyproject.toml` managed with `uv`. All production and dev dependencies pinned to exact versions.

```toml
[project]
name = "etl-agrobusiness"
version = "0.1.0"
requires-python = ">=3.11"
dependencies = [
    "pyspark==3.5.3",
    "delta-spark==3.2.1",
]

[project.optional-dependencies]
dev = [
    "pytest==8.3.4",
    "pytest-cov==5.0.0",
]
```

**Install command**: `uv sync --extra dev`

---

## Resolved Unknowns Summary

All `NEEDS CLARIFICATION` items from the Technical Context are resolved:

| Unknown | Resolution |
|---|---|
| PySpark version | 3.5.3 |
| Delta Lake version | delta-spark 3.2.1 |
| Catalog configuration | `DeltaCatalog` at `/lakehouse/` |
| Idempotency mechanism | Full table overwrite |
| Column rename approach | Static dict in `constants.py`, `toDF()` rename |
| Schema validation | Set-diff check at Silver entry |
| Numeric casting null safety | Cast then `dropna` on mandatory numeric cols |
| Test framework | pytest + local PySpark + `tmp_path_factory` |
| Configuration management | Env vars via `src/config/settings.py` |
| Dependency management | `uv` + `pyproject.toml` with pinned versions |
