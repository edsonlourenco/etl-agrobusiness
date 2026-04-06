# etl-agrobusiness Development Guidelines

Auto-generated from all feature plans. Last updated: 2026-04-06

## Active Technologies

- Python 3.11+ + `pyspark==3.5.3`, `delta-spark==3.2.1` (001-farm-medallion-etl)

## Project Structure

```text
src/
tests/
```

## Commands

```bash
# Install dependencies (dev includes pytest + pytest-cov)
uv sync --extra dev

# Run full ETL pipeline
python run_pipeline.py

# Run all tests with coverage
pytest tests/ --cov=src --cov-report=term-missing -v

# Run unit tests only
pytest tests/unit/ -v

# Run integration tests only
pytest tests/integration/ -v
```

## Code Style

Python 3.11+: Follow standard conventions

## Recent Changes

- 001-farm-medallion-etl: Added Python 3.11+ + `pyspark==3.5.3`, `delta-spark==3.2.1`

<!-- MANUAL ADDITIONS START -->
<!-- MANUAL ADDITIONS END -->
