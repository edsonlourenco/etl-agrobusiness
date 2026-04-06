---
description: "Task list for Farm Medallion ETL Pipeline"
---

# Tasks: Farm Medallion ETL Pipeline

**Input**: Design documents from `/specs/001-farm-medallion-etl/`
**Prerequisites**: plan.md ✅ | spec.md ✅ | research.md ✅ | data-model.md ✅ | quickstart.md ✅

**Tests**: Included — required by Constitution Principle VI (NON-NEGOTIABLE) and spec FR-020–FR-022.

**Organization**: Tasks are grouped by user story to enable independent implementation and testing of each story.

## Format: `[ID] [P?] [Story] Description`

- **[P]**: Can run in parallel (different files, no blocking dependency on a sibling in-progress task)
- **[Story]**: Which user story this task belongs to ([US1], [US2], [US3], [US4])
- Exact file paths are included in every task description

---

## Phase 1: Setup (Project Initialization)

**Purpose**: Create the project skeleton — directory structure and pinned dependency manifest.
No source logic here; just scaffolding that every subsequent task builds on.

- [x] T001 Create pyproject.toml with pinned dependencies (`pyspark==3.5.3`, `delta-spark==3.2.1`, `pytest==8.3.4`, `pytest-cov==5.0.0`) and `[project]` metadata at project root
- [x] T002 Create `src/__init__.py`, `src/config/__init__.py`, `src/bronze/__init__.py`, `src/silver/__init__.py`, `src/gold/__init__.py`, and `tests/unit/bronze/`, `tests/unit/silver/`, `tests/unit/gold/`, `tests/integration/` directories with empty `__init__.py` files per the plan.md source layout

---

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Core infrastructure that MUST be complete before any user story layer can be implemented.
All layer modules import from `constants.py` and `config/`; all test fixtures depend on the
`SparkSession` fixture in `conftest.py`.

**⚠️ CRITICAL**: No US1/US2/US3/US4 work can begin until this phase is fully complete.

- [x] T003 Implement `src/constants.py` — define `BronzeColumns`, `SilverColumns`, `GoldColumns` classes; define `SILVER_COLUMN_MAP: dict[str, str]`, `NUMERIC_COLUMNS`, and `MANDATORY_NUMERIC_COLUMNS` lists exactly as specified in `data-model.md` Constants Module section
- [x] T004 [P] Implement `src/config/settings.py` — read all configurable values from environment variables with documented defaults: `LANDING_ZONE_PATH`, `SOURCE_FILENAME`, `LAKEHOUSE_PATH`, `CATALOG_NAME`, `BRONZE_SCHEMA`, `SILVER_SCHEMA`, `GOLD_SCHEMA` (see `quickstart.md` Configuration table)
- [x] T005 [P] Implement `src/config/spark.py` — implement `get_spark_session() -> SparkSession` factory that configures `DeltaSparkSessionExtension`, `DeltaCatalog` for `spark_catalog` and `agrobusiness` catalog, sets `spark.sql.warehouse.dir` to `LAKEHOUSE_PATH`, sets `spark.sql.defaultCatalog` to `agrobusiness`, and creates the three schemas (`agriculture_bronze`, `agriculture_silver`, `agriculture_gold`) via `CREATE SCHEMA IF NOT EXISTS`
- [x] T006 Implement `tests/conftest.py` — define a `module`-scoped `spark` pytest fixture using `tmp_path_factory` to create an isolated warehouse directory; configure `DeltaSparkSessionExtension` and `DeltaCatalog`; yield the session and call `spark.stop()` on teardown

**Checkpoint**: Foundation ready — user story implementation can now begin.

---

## Phase 3: User Story 1 — Bronze Raw Ingestion (Priority: P1) 🎯 MVP

**Goal**: Read the source CSV from the landing zone, add `ingestion_date`, and write to the
`agrobusiness.agriculture_bronze` Delta table with full-overwrite idempotency.

**Independent Test**: Run Bronze ingestion against a synthetic 5-row CSV fixture; assert the output
Delta table has 5 rows + `ingestion_date` column; rerun and assert count is still 5.

- [x] T007 [US1] Write `tests/unit/bronze/test_ingest.py` — unit tests (Red phase) for `read_csv()` (asserts all 10 source columns present), `add_ingestion_date()` (asserts `ingestion_date` column added as `TimestampType`, value is consistent across all rows), and `write_bronze()` (asserts overwrite idempotency: two consecutive writes produce the same row count); use `spark` fixture and a 5-row synthetic DataFrame
- [x] T008 [US1] Implement `src/bronze/ingest.py`:
  - `read_csv(spark: SparkSession, path: str) -> DataFrame` — reads CSV with header, validates row count > 0 (raises `ValueError` and logs error if 0 rows), returns raw DataFrame
  - `add_ingestion_date(df: DataFrame, run_time: datetime) -> DataFrame` — adds column `BronzeColumns.INGESTION_DATE` of type `TimestampType` with `lit(run_time)`, same value for all rows
  - `write_bronze(spark: SparkSession, df: DataFrame, table: str) -> None` — writes DataFrame to `table` in Delta format with `.mode("overwrite").option("overwriteSchema", "true")`; logs input row count, output row count, and elapsed seconds

---

## Phase 4: User Story 2 — Silver Cleansing and Conformation (Priority: P2)

**Goal**: Read from Bronze, validate schema, rename all columns to `snake_case`, cast numeric fields
to `Double`, deduplicate on `farm_id`, and write to `agrobusiness.agriculture_silver`.

**Independent Test**: Feed a Bronze fixture with 3 unique rows + 2 duplicate `farm_id` rows + 1 row
with a non-castable numeric string; assert Silver has 3 rows, all column names match `SilverColumns.*`,
all numeric columns are `DoubleType`, and the excluded row count is logged.

- [x] T009 [US2] Write `tests/unit/silver/test_transform.py` — unit tests (Red phase) for:
  - `validate_schema()`: assert raises `ValueError` when a required Bronze column is missing; assert passes silently when all columns present
  - `rename_columns()`: assert all output column names match `SILVER_COLUMN_MAP` values; assert no extra columns remain with original names
  - `cast_types()`: assert all `NUMERIC_COLUMNS` have `DoubleType` after cast; assert records with non-castable values are excluded
  - `deduplicate()`: assert output has no duplicate `farm_id` values; assert only first occurrence is retained
  - `write_silver()`: assert overwrite idempotency (two writes → same row count); assert output schema matches Silver schema from `data-model.md`
- [x] T010 [US2] Implement `src/silver/transform.py`:
  - `validate_schema(df: DataFrame) -> None` — computes set-diff between `SILVER_COLUMN_MAP.keys()` and `df.columns`; raises `ValueError` listing missing columns; logs warning for unexpected extra columns
  - `rename_columns(df: DataFrame) -> DataFrame` — renames all columns using `df.toDF(*[SILVER_COLUMN_MAP.get(c, c) for c in df.columns])`
  - `cast_types(df: DataFrame) -> DataFrame` — casts each column in `NUMERIC_COLUMNS` to `DoubleType()`; logs count of records excluded due to failed cast on `MANDATORY_NUMERIC_COLUMNS`; drops records with null in `MANDATORY_NUMERIC_COLUMNS` only
  - `deduplicate(df: DataFrame) -> DataFrame` — calls `df.dropDuplicates([SilverColumns.FARM_ID])`; raises `ValueError` if any null `farm_id` remains after dedup
  - `write_silver(spark: SparkSession, df: DataFrame, table: str) -> None` — writes with overwrite + `overwriteSchema=true`; logs input/output counts and elapsed seconds

---

## Phase 5: User Story 3 — Gold Business Aggregations (Priority: P3)

**Goal**: Derive two business-ready aggregation tables from Silver:
`avg_yield_by_crop_type` and `total_water_by_irrigation_season`.

**Independent Test**: Feed a Silver fixture with 6 records (2 crop types, 2 irrigation types, 2 seasons);
assert `avg_yield_by_crop_type` has 2 rows with correct rounded averages; assert
`total_water_by_irrigation_season` has 4 rows with correct sums.

- [x] T011 [US3] Write `tests/unit/gold/test_aggregate.py` — unit tests (Red phase) for:
  - `avg_yield_by_crop()`: assert output columns are `[crop_type, avg_yield_tons]`; assert correct average per crop (manually computed); assert null `crop_type` rows are excluded; assert null `yield_tons` values are excluded from average
  - `total_water_by_irrigation_season()`: assert output columns are `[irrigation_type, season, total_water_cubic_meters]`; assert correct sum per group; assert null `irrigation_type` or `season` rows excluded; assert null `water_usage_cubic_meters` excluded from sum
  - `write_gold_avg()` and `write_gold_water()`: assert overwrite idempotency (two writes → same row count each)
- [x] T012 [US3] Implement `src/gold/aggregate.py`:
  - `avg_yield_by_crop(df: DataFrame) -> DataFrame` — filters out null `crop_type` and null `yield_tons`; logs excluded count; groups by `GoldColumns.CROP_TYPE`; computes `round(avg(yield_tons), 2)` aliased as `GoldColumns.AVG_YIELD_TONS`; orders by avg descending
  - `total_water_by_irrigation_season(df: DataFrame) -> DataFrame` — filters out null `irrigation_type`, null `season`, null `water_usage_cubic_meters`; logs excluded count; groups by `(GoldColumns.IRRIGATION_TYPE, GoldColumns.SEASON)`; computes `sum(water_usage_cubic_meters)` aliased as `GoldColumns.TOTAL_WATER_CUBIC_METERS`; orders by irrigation_type, season
  - `write_gold_avg(spark: SparkSession, df: DataFrame, table: str) -> None` — writes with overwrite + `overwriteSchema=true`; logs input/output counts and elapsed seconds
  - `write_gold_water(spark: SparkSession, df: DataFrame, table: str) -> None` — same pattern as `write_gold_avg` for the water table

---

## Phase 6: User Story 4 — End-to-End Pipeline Execution (Priority: P4)

**Goal**: Implement the single entry-point `run_pipeline.py` that orchestrates all three Medallion
layers in sequence with stage-level logging, and validate it with an integration test that covers
both correctness and idempotency.

**Independent Test**: Run the full pipeline twice against a fixture dataset; assert all four Delta
tables exist, contain the expected row counts, and match on both runs.

- [x] T013 [US4] Write `tests/integration/test_pipeline.py` — integration tests using `spark` fixture and a 10-row synthetic CSV fixture written to a temp directory:
  - `test_pipeline_run_produces_correct_counts`: runs full pipeline end-to-end; asserts Bronze row count == 10, Silver row count == unique farm_id count, `avg_yield_by_crop_type` row count == unique crop_type count, `total_water_by_irrigation_season` row count == unique (irrigation_type, season) pair count
  - `test_pipeline_is_idempotent`: runs full pipeline twice; asserts all four table row counts are identical on both runs
- [x] T014 [US4] Implement `run_pipeline.py` — top-level orchestrator:
  - Read config from `src/config/settings.py`
  - Call `get_spark_session()` from `src/config/spark.py`
  - Capture `run_time = datetime.now(timezone.utc)` once for use as `ingestion_date`
  - Execute Bronze: `read_csv` → `add_ingestion_date` → `write_bronze`; halt on any exception
  - Execute Silver: read `agriculture_bronze` table → `validate_schema` → `rename_columns` → `cast_types` → `deduplicate` → `write_silver`; halt on any exception
  - Execute Gold-avg: read `agriculture_silver` table → `avg_yield_by_crop` → `write_gold_avg`
  - Execute Gold-water: read `agriculture_silver` table → `total_water_by_irrigation_season` → `write_gold_water`
  - Log final `"Pipeline completed successfully."` at INFO level

---

## Final Phase: Polish & Cross-Cutting Concerns

**Purpose**: Verify quality gates, idempotency contract, and repository hygiene.

- [x] T015 [P] Run `pytest tests/ --cov=src --cov-report=term-missing -v` and confirm coverage ≥ 80% across all `src/` modules; fix any gaps before closing this task
- [x] T016 [P] Verify end-to-end idempotency on the real dataset: run `python run_pipeline.py` twice consecutively; compare row counts of all four Delta tables across both runs and assert they are equal (per SC-001)
- [x] T017 Create `.gitignore` at project root — exclude `lakehouse/`, `__pycache__/`, `.pytest_cache/`, `*.pyc`, `.coverage`, `htmlcov/`

---

## Dependencies (Story Completion Order)

```
Phase 1 (Setup)
    └─► Phase 2 (Foundational)
            └─► Phase 3 (US1: Bronze)      ← MVP: can be demo'd independently
                    └─► Phase 4 (US2: Silver)
                                └─► Phase 5 (US3: Gold)
                                            └─► Phase 6 (US4: E2E)
                                                        └─► Final Phase (Polish)
```

**Cross-story dependencies**:
- US2 (Silver) MUST read from Bronze Delta table → US1 MUST be complete first
- US3 (Gold) MUST read from Silver Delta table → US2 MUST be complete first
- US4 (E2E) orchestrates all layers → US1 + US2 + US3 MUST be complete first
- Phase 2 (Foundational) blocks ALL user story phases

---

## Parallel Execution Examples

**Within Phase 2** (after T003 completes):
```
T003 → complete
├─ T004 [P]  src/config/settings.py    ─┐
├─ T005 [P]  src/config/spark.py       ─┴─► T006  tests/conftest.py
```

**Within Final Phase** (after T014 completes):
```
T014 → complete
├─ T015 [P]  pytest coverage check
└─ T016 [P]  idempotency verification
    ↓
T017  .gitignore
```

---

## Implementation Strategy

**MVP scope**: Complete Phases 1–3 (T001–T008) to get a working Bronze layer that demonstrates
the landing zone → Delta Lake ingestion path with idempotency. This is independently testable
and delivers immediate value as a standalone data landing mechanism.

**Incremental delivery**:
1. **Sprint 1 (MVP)**: T001 → T008 — working Bronze with passing unit tests
2. **Sprint 2**: T009 → T010 — working Silver with passing unit tests
3. **Sprint 3**: T011 → T012 — working Gold aggregations with passing unit tests
4. **Sprint 4**: T013 → T017 — integration test, orchestrator, polish

**TDD enforcement** (Constitution Principle VI): Within each user story phase, the test task
(T007, T009, T011, T013) MUST be completed and confirmed failing before the corresponding
implementation task (T008, T010, T012, T014) is started. This is the Red-Green-Refactor cycle.

---

## Format Validation

All tasks follow the required checklist format:

| Check | Status |
|---|---|
| Every task starts with `- [ ]` | ✅ |
| Every task has a sequential ID (T001–T017) | ✅ |
| `[P]` marker present only when parallelizable (different files, no blocking dependency) | ✅ |
| `[Story]` label present on all user story phase tasks, absent on Setup/Foundational/Polish | ✅ |
| Every task includes an exact file path | ✅ |
