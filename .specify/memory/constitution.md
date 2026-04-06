<!--
Sync Impact Report
==================
Version change: NONE (initial) → 1.0.0
Added sections:
  - Core Principles: I through VII (7 principles)
  - Technology Stack
  - Development Workflow & Quality Gates
  - Governance
Modified principles: N/A (first ratification)
Removed sections: N/A
Templates requiring updates:
  - .specify/templates/plan-template.md ✅ aligned (Constitution Check gates are principle-driven)
  - .specify/templates/spec-template.md ✅ aligned (user stories must include idempotency + test scenarios)
  - .specify/templates/tasks-template.md ✅ aligned (tests included per Principle VII)
Deferred TODOs: none
-->

# ETL Agrobusiness Constitution

## Core Principles

### I. Medallion Architecture (NON-NEGOTIABLE)

Every data transformation MUST be structured across exactly three layers:

- **Bronze**: Raw ingestion only. Data is written **as-is** from the source (CSV, API, etc.)
  with a single metadata column added (`ingestion_date` timestamp). No business logic is
  permitted at this layer.
- **Silver**: Cleansed and conformed data. Column names MUST use `snake_case`. Duplicates
  MUST be removed. Data types MUST be explicitly cast (no implicit inference). All null
  handling rules MUST be documented in the feature spec.
- **Gold**: Aggregated, business-ready views. Each Gold table MUST have a corresponding
  description in the feature spec explaining the business question it answers.

No layer may write directly from source to Gold, skipping intermediate layers.

### II. Idempotency (NON-NEGOTIABLE)

Every pipeline stage MUST be safely re-executable without producing duplicate or inconsistent
data. This MUST be achieved via one of the following strategies:

- Delta Lake `MERGE INTO` (upsert) keyed on a deterministic natural key.
- `overwrite` mode scoped to a specific partition (partition-level overwrite).
- Explicit deduplication before write (`dropDuplicates` on a defined key set).

The chosen strategy for each layer MUST be documented in the feature spec. Running the full
pipeline twice on the same input MUST produce the same output as running it once.

### III. Modularity & Clean Code

- Each pipeline layer (Bronze, Silver, Gold) MUST live in its own Python module
  (e.g., `src/bronze/`, `src/silver/`, `src/gold/`).
- Functions MUST do one thing. A function that reads data MUST NOT also transform it.
- No function may exceed 40 lines of meaningful code (excluding docstrings and blank lines).
- All public functions MUST have type hints for parameters and return values.
- Column name constants MUST be defined as Python string constants or an Enum; hard-coded
  column name strings are forbidden outside the constants module.
- Dead code and commented-out blocks are forbidden. Use version control for history.

### IV. Reproducibility

- All dependencies MUST be pinned with exact versions in `requirements.txt` or `pyproject.toml`.
- The Spark session MUST be configured deterministically via a single factory function
  `get_spark_session()` located in `src/config/spark.py`.
- Randomness (e.g., sampling) MUST use an explicit, documented seed.
- Pipeline execution MUST be triggerable via a single entry-point script (e.g., `run_pipeline.py`)
  with no manual pre-steps required beyond environment setup.
- All paths MUST be configurable via environment variables or a config file; no hard-coded
  absolute paths are permitted in source code.

### V. Delta Lake as the One True Storage Format

- All intermediate and final datasets MUST be stored as Delta Lake tables.
- Parquet, CSV, or JSON MUST NOT be used as an output format for any pipeline layer.
- The Delta metastore MUST reside at `/lakehouse/` in the project root.
- The Spark catalog MUST be named `agrobusiness` with schemas
  `agriculture_bronze`, `agriculture_silver`, and `agriculture_gold`.
- External reads (e.g., landing-zone CSV) are the only permitted non-Delta inputs.

### VI. Automated Testing (NON-NEGOTIABLE)

- Unit tests MUST be written for every transformation function before the function is
  considered complete (Red-Green-Refactor cycle applies).
- Integration tests MUST validate the end-to-end pipeline on a small representative sample
  dataset (synthetic or a slice of the real dataset).
- Tests MUST be colocated in a `tests/` directory mirroring `src/` structure:
  `tests/unit/bronze/`, `tests/unit/silver/`, `tests/unit/gold/`, `tests/integration/`.
- Test framework: `pytest` with `pyspark` local mode (`master("local[*]")`).
- A pipeline stage MUST NOT be considered done until its tests pass with zero warnings.
- Minimum coverage target: **80%** of all transformation functions.

### VII. Observability & Fail-Fast

- Every pipeline stage MUST log: start time, source record count, output record count,
  and execution duration.
- Logging MUST use Python's standard `logging` module at `INFO` level for normal operation
  and `ERROR` for failures; `print()` statements are forbidden in source code.
- If a Bronze ingestion yields 0 records, the pipeline MUST raise an exception and halt.
- Schema validation MUST be performed at the Silver layer entry point; unexpected columns
  MUST be logged as warnings and unexpected missing mandatory columns MUST raise an exception.

## Technology Stack

- **Language**: Python 3.11+
- **Processing Engine**: PySpark 3.5+
- **Storage Format**: Delta Lake 3.x (via `delta-spark`)
- **Catalog**: Unity Catalog local metastore at `/lakehouse/`
- **Testing**: pytest + pyspark local mode
- **Dependency Management**: `uv` with pinned `pyproject.toml`
- **Source Data**: CSV files placed in `/datalake/landing-zone/`
- **Target Platform**: Local development / single-node Spark

## Development Workflow & Quality Gates

1. **Spec before code**: A feature spec (`spec.md`) and pipeline design description MUST
   exist and be reviewed before any pipeline module is coded.
2. **Tests before implementation**: Unit tests MUST be written (and confirmed failing) before
   the corresponding transformation function is implemented.
3. **Layer-by-layer validation**: Each Medallion layer MUST be validated independently with
   its own test suite before the next layer is implemented.
4. **No skipping layers**: Pull requests that bypass a Medallion layer or merge untested code
   will be rejected.
5. **Idempotency check**: Before merging any pipeline change, the pipeline MUST be executed
   twice in sequence against the same input; the output record counts MUST match on both runs.
6. **Code review**: Every PR requires at least one review validating constitution compliance
   (checklist available in `.specify/templates/checklist-template.md`).

## Governance

This constitution supersedes all other coding styles, preferences, or practices within this
repository. Any deviation requires a formal amendment:

- **Amendment procedure**: Open a PR that modifies this file, documents the rationale, and
  describes the migration plan for existing code. The PR MUST receive approval before the
  amendment is applied.
- **Versioning policy**: Follow semantic versioning — MAJOR for principle removals or
  incompatible redefinitions; MINOR for new principles or materially expanded guidance;
  PATCH for clarifications and wording fixes.
- **Compliance review**: Every feature implementation MUST reference this constitution in
  its `plan.md` Constitution Check section, verifying all seven principles are addressed.
- **This file is the source of truth**: If plan.md, spec.md, or task descriptions conflict
  with this constitution, this constitution wins.

**Version**: 1.0.0 | **Ratified**: 2026-04-06 | **Last Amended**: 2026-04-06
