# Quickstart: Farm Medallion ETL Pipeline

**Branch**: `001-farm-medallion-etl` | **Date**: 2026-04-06

---

## Prerequisites

- Python 3.11+
- `uv` package manager installed ([docs.astral.sh/uv](https://docs.astral.sh/uv))
- Java 11 or 17 (required by PySpark); verify with `java -version`
- The source file `agriculture_dataset.csv` present at `datalake/landing-zone/`

---

## 1. Install Dependencies

```bash
uv sync --extra dev
```

This installs:
- `pyspark==3.5.3`
- `delta-spark==3.2.1`
- `pytest==8.3.4`
- `pytest-cov==5.0.0`

---

## 2. Run the Full Pipeline

```bash
python run_pipeline.py
```

The pipeline will:
1. Create `/lakehouse/` if it does not exist.
2. Create catalog `agrobusiness` and schemas `agriculture_bronze`, `agriculture_silver`, `agriculture_gold`.
3. **Bronze**: Read CSV → add `ingestion_date` → overwrite `agrobusiness.agriculture_bronze`.
4. **Silver**: Read Bronze → rename + cast + dedup → overwrite `agrobusiness.agriculture_silver`.
5. **Gold-1**: Read Silver → avg yield by crop type → overwrite `agrobusiness.agriculture_gold.avg_yield_by_crop_type`.
6. **Gold-2**: Read Silver → total water by irrigation+season → overwrite `agrobusiness.agriculture_gold.total_water_by_irrigation_season`.

Expected console output (per stage):
```
INFO  bronze   | start=2026-04-06 10:00:00 | input_rows=50 | output_rows=50 | elapsed=3.2s
INFO  silver   | start=2026-04-06 10:00:03 | input_rows=50 | output_rows=50 | elapsed=1.8s
INFO  gold_avg | start=2026-04-06 10:00:05 | input_rows=50 | output_rows=7  | elapsed=1.1s
INFO  gold_wtr | start=2026-04-06 10:00:06 | input_rows=50 | output_rows=12 | elapsed=1.0s
INFO  Pipeline completed successfully.
```

---

## 3. Configuration (Optional)

All paths and catalog/schema names are configurable via environment variables:

| Env Var | Default | Override Example |
|---|---|---|
| `LANDING_ZONE_PATH` | `datalake/landing-zone` | `export LANDING_ZONE_PATH=/data/farm` |
| `SOURCE_FILENAME` | `agriculture_dataset.csv` | `export SOURCE_FILENAME=farm_2026.csv` |
| `LAKEHOUSE_PATH` | `lakehouse` | `export LAKEHOUSE_PATH=/tmp/lakehouse` |
| `CATALOG_NAME` | `agrobusiness` | `export CATALOG_NAME=agrobusiness` |
| `BRONZE_SCHEMA` | `agriculture_bronze` | — |
| `SILVER_SCHEMA` | `agriculture_silver` | — |
| `GOLD_SCHEMA` | `agriculture_gold` | — |

---

## 4. Run Tests

```bash
# All tests with coverage report
pytest tests/ --cov=src --cov-report=term-missing -v

# Unit tests only (faster, no integration overhead)
pytest tests/unit/ -v

# Integration tests only
pytest tests/integration/ -v
```

Expected output:
```
tests/unit/bronze/test_ingest.py ....              [ 4 passed ]
tests/unit/silver/test_transform.py .......        [ 7 passed ]
tests/unit/gold/test_aggregate.py ....             [ 4 passed ]
tests/integration/test_pipeline.py ..              [ 2 passed ]
---------- coverage: 82% ----------
```

---

## 5. Verify Output Tables (Optional)

Use PySpark shell or a quick script to inspect results:

```python
from src.config.spark import get_spark_session

spark = get_spark_session()

# Bronze
spark.table("agrobusiness.agriculture_bronze").show(5)

# Silver
spark.table("agrobusiness.agriculture_silver").printSchema()
spark.table("agrobusiness.agriculture_silver").count()

# Gold tables
spark.table("agrobusiness.agriculture_gold.avg_yield_by_crop_type").show()
spark.table("agrobusiness.agriculture_gold.total_water_by_irrigation_season").show()
```

---

## 6. Idempotency Verification

Run the pipeline twice consecutively and compare counts:

```bash
python run_pipeline.py
python run_pipeline.py
```

Both runs MUST produce the same record counts. Any discrepancy indicates a bug.

---

## Project Structure Reference

```
etl-agrobusiness/
├── datalake/
│   └── landing-zone/
│       └── agriculture_dataset.csv          ← source data (external, not committed if large)
├── lakehouse/                               ← Delta metastore (auto-created by pipeline)
│   └── agrobusiness/
│       ├── agriculture_bronze/
│       ├── agriculture_silver/
│       └── agriculture_gold/
├── src/
│   ├── config/
│   │   ├── spark.py                         ← get_spark_session()
│   │   └── settings.py                      ← env-var config
│   ├── constants.py                         ← column name constants & SILVER_COLUMN_MAP
│   ├── bronze/
│   │   └── ingest.py
│   ├── silver/
│   │   └── transform.py
│   └── gold/
│       └── aggregate.py
├── tests/
│   ├── conftest.py                          ← shared SparkSession fixture
│   ├── unit/
│   │   ├── bronze/
│   │   │   └── test_ingest.py
│   │   ├── silver/
│   │   │   └── test_transform.py
│   │   └── gold/
│   │       └── test_aggregate.py
│   └── integration/
│       └── test_pipeline.py
├── run_pipeline.py                          ← single entry point
├── pyproject.toml                           ← pinned dependencies
└── specs/
    └── 001-farm-medallion-etl/
        ├── spec.md
        ├── plan.md
        ├── research.md
        ├── data-model.md
        └── quickstart.md                    ← this file
```
