# Feature Specification: Farm Medallion ETL Pipeline

**Feature Branch**: `001-farm-medallion-etl`  
**Created**: 2026-04-06  
**Status**: Draft  
**Input**: User description: "Construa um pipeline de ETL que processe os dados de uma fazenda a partir de um arquivo CSV localizado em /datalake/landing-zone/. Aplique a Arquitetura Medalhão com as seguintes regras de negócio em PySpark: Camada Bronze: Faça a ingestão raw (bruta) do CSV adicionando apenas uma coluna de metadados com o timestamp de ingestão (ingestion_date). Camada Silver: Limpe os dados da camada Bronze. Renomeie colunas para o padrão snake_case (ex: de 'Farm_Area(acres)' para 'farm_area_acres', 'Yield(tons)' para 'yield_tons', 'Water_Usage(cubic meters)' para 'water_usage_cubic_meters'). Remova registros duplicados e garanta que tipos numéricos sejam convertidos corretamente (Float/Double). Camada Gold: Crie agregações de valor para o negócio. Gere uma tabela com a média de produtividade (yield_tons) por tipo de cultivo (crop_type) e outra tabela com o uso total de água (water_usage_cubic_meters) agrupado por tipo de irrigação (irrigation_type) e estação (season)."

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Bronze Raw Ingestion (Priority: P1)

A data engineer triggers the Bronze ingestion stage. The pipeline reads the raw CSV file from
`/datalake/landing-zone/agriculture_dataset.csv`, adds an `ingestion_date` timestamp column,
and persists all records into the `agrobusiness.agriculture_bronze` Delta table exactly as they
arrived — with no transformation, filtering, or renaming of columns. The pipeline can be
re-triggered on the same source file without creating duplicate records in the target table.

**Why this priority**: Bronze is the foundation of the entire pipeline. No Silver or Gold data
can exist without first landing raw data into Bronze. It is the entry point and the only stage
that reads from external sources.

**Independent Test**: Run the Bronze ingestion against a synthetic 5-row CSV fixture. Verify
that the output Delta table contains exactly 5 rows with all original columns plus `ingestion_date`,
then rerun the ingestion and confirm the table still contains exactly 5 rows (idempotency).

**Idempotency Strategy**: Full table overwrite (`overwrite` mode) on each execution. Because the
source CSV is a complete point-in-time snapshot of farm records, overwriting the Bronze table on
each run produces a consistent, deduplicated state and avoids append-based duplication.

**Acceptance Scenarios**:

1. **Given** a valid CSV file exists at `/datalake/landing-zone/agriculture_dataset.csv`,
   **When** the Bronze ingestion is executed,
   **Then** all rows from the CSV are stored in `agrobusiness.agriculture_bronze` with an
   additional `ingestion_date` column of timestamp type, and no other column is added,
   renamed, or removed.

2. **Given** Bronze has already been populated from a previous run,
   **When** the Bronze ingestion is executed again on the same source file,
   **Then** the record count in `agrobusiness.agriculture_bronze` is identical to the first run
   (no duplicates created).

3. **Given** the CSV file is missing or empty,
   **When** the Bronze ingestion is executed,
   **Then** the pipeline logs an error and halts without writing any data.

---

### User Story 2 - Silver Cleansing and Conformation (Priority: P2)

A data analyst needs a clean, conformed view of farm data to build queries and reports.
The Silver stage reads from `agrobusiness.agriculture_bronze`, renames all columns to `snake_case`,
removes duplicate farm records, casts all numeric fields to their correct types, and writes the
result to `agrobusiness.agriculture_silver`. The analyst can rely on consistent column names,
correct data types, and no duplicate rows.

**Why this priority**: Silver is the analytical foundation — no Gold aggregations are meaningful
without clean, type-correct, deduplicated source data. It gates all downstream business value.

**Independent Test**: Feed a Bronze Delta fixture that contains 3 clean rows + 2 exact duplicates
+ 1 row with a numeric field as a string. Verify that `agriculture_silver` contains exactly 3 rows,
all columns follow `snake_case` naming, and the numeric field is of type `Double`.

**Idempotency Strategy**: Full table overwrite on each execution, reading from the current state
of Bronze. Running Silver twice produces a table with the same rows as a single run.

**Acceptance Scenarios**:

1. **Given** `agriculture_bronze` contains raw records with original column names
   (e.g., `Farm_Area(acres)`, `Yield(tons)`, `Water_Usage(cubic meters)`),
   **When** the Silver transformation is executed,
   **Then** `agriculture_silver` contains columns named `farm_area_acres`, `yield_tons`,
   and `water_usage_cubic_meters` (and all others renamed per the column mapping in FR-005).

2. **Given** `agriculture_bronze` contains duplicate rows (identical `farm_id` and all fields),
   **When** the Silver transformation is executed,
   **Then** `agriculture_silver` contains only one copy of each logically unique farm record.

3. **Given** `agriculture_bronze` contains a numeric field stored as a string,
   **When** the Silver transformation is executed,
   **Then** the field is cast to `Double` in `agriculture_silver`; records that cannot be cast
   are logged as warnings and excluded from the Silver table.

4. **Given** a mandatory column is missing from the Bronze schema,
   **When** the Silver transformation is executed,
   **Then** the pipeline logs an error and halts without writing partial data to Silver.

---

### User Story 3 - Gold Business Aggregations (Priority: P3)

A business analyst needs ready-to-query aggregated tables to answer two key business questions:
(1) which crop types are most productive on average, and (2) how much water is consumed across
different irrigation strategies per growing season. The Gold stage derives these two tables from
Silver and stores them in `agrobusiness.agriculture_gold`.

**Why this priority**: Gold delivers direct business value, but is only feasible after Bronze
and Silver are stable. It is the consumer-facing output of the pipeline.

**Independent Test**: Feed a Silver fixture with 6 records spanning 2 crop types, 2 irrigation
types, and 2 seasons. Verify that `avg_yield_by_crop_type` has 2 rows with correct average
values that match a manually calculated expected result, and `total_water_by_irrigation_season`
has 4 rows (2 irrigation types × 2 seasons) with correct sums.

**Idempotency Strategy**: Full table overwrite on each execution for both Gold tables, derived
from the current Silver state.

**Acceptance Scenarios**:

1. **Given** `agriculture_silver` contains farm records for multiple crop types,
   **When** the Gold transformation is executed,
   **Then** `agrobusiness.agriculture_gold.avg_yield_by_crop_type` contains one row per distinct
   `crop_type` with the correct average `yield_tons` rounded to two decimal places.

2. **Given** `agriculture_silver` contains records for multiple irrigation types and seasons,
   **When** the Gold transformation is executed,
   **Then** `agrobusiness.agriculture_gold.total_water_by_irrigation_season` contains one row
   per distinct `(irrigation_type, season)` combination with the correct total `water_usage_cubic_meters`.

3. **Given** Silver records exist where `yield_tons` or `water_usage_cubic_meters` is null,
   **When** the Gold aggregations are computed,
   **Then** null records are excluded from the aggregation with a warning logged, and the
   non-null records produce the correct aggregate values.

---

### User Story 4 - End-to-End Pipeline Execution (Priority: P4)

A data engineer runs the complete pipeline from a single entry-point command. All three layers
(Bronze → Silver → Gold) execute in sequence, and the engineer can confirm the full run succeeded
by inspecting row counts logged to the console and verifying that all five Delta tables exist
and contain data.

**Why this priority**: Operational simplicity — the pipeline must be runnable as a single
repeatable command with no manual intermediate steps.

**Independent Test**: Run `python run_pipeline.py` twice consecutively against the same source CSV.
After each run, verify the same record counts appear in all five Delta tables and no errors are raised.

**Idempotency Strategy**: Inherited from individual layer strategies; the pipeline entry point
does not add any additional persistence step.

**Acceptance Scenarios**:

1. **Given** the source CSV is present and the environment is configured,
   **When** `python run_pipeline.py` is executed,
   **Then** Bronze, Silver, and both Gold tables are created (or updated) and each stage logs its
   input record count, output record count, and execution duration.

2. **Given** the pipeline was already executed once successfully,
   **When** `python run_pipeline.py` is executed a second time without any source data change,
   **Then** all table record counts match the first run and no error is raised.

---

### Edge Cases

- What happens when the CSV file is present but completely empty (only a header row)?
  → Pipeline MUST detect 0 data rows after reading, log an error, and halt without writing to Bronze.
- What happens when a numeric field contains non-numeric string values in the source CSV?
  → Silver MUST attempt a cast; records that fail the cast are excluded and logged as warnings.
- What happens when a `crop_type` or `irrigation_type` value is null in Silver?
  → Gold aggregations MUST exclude null-keyed records and log a warning with the count of excluded rows.
- What happens when the same CSV is placed twice with identical row content?
  → Both Bronze and downstream layers produce the same final state as a single run (idempotency holds).
- What happens if the `/lakehouse/` directory does not exist?
  → The pipeline MUST create it on startup if absent, or raise a clear error if the path is not writable.


## Requirements *(mandatory)*

### Functional Requirements

**Bronze Layer**

- **FR-001**: The pipeline MUST read `agriculture_dataset.csv` from `/datalake/landing-zone/`
  as the sole external data source for this feature.
- **FR-002**: Bronze ingestion MUST preserve all original columns from the CSV with their
  original names and values — no renaming, filtering, or casting at this layer.
- **FR-003**: Bronze ingestion MUST add exactly one metadata column, `ingestion_date`, of type
  timestamp, capturing the moment the pipeline run started (consistent across all rows in a run).
- **FR-004**: Bronze ingestion MUST write to `agrobusiness.agriculture_bronze` using full table
  overwrite to guarantee idempotency.
- **FR-005**: If the source CSV yields 0 data rows after reading, Bronze MUST log an error
  and halt the pipeline immediately.

**Silver Layer**

- **FR-006**: Silver MUST read exclusively from `agrobusiness.agriculture_bronze` — never
  directly from the landing zone CSV.
- **FR-007**: Silver MUST rename all columns according to this mapping:

  | Source Column (Bronze)       | Target Column (Silver)           | Type   |
  |------------------------------|----------------------------------|--------|
  | Farm_ID                      | farm_id                          | String |
  | Crop_Type                    | crop_type                        | String |
  | Farm_Area(acres)             | farm_area_acres                  | Double |
  | Irrigation_Type              | irrigation_type                  | String |
  | Fertilizer_Used(tons)        | fertilizer_used_tons             | Double |
  | Pesticide_Used(kg)           | pesticide_used_kg                | Double |
  | Yield(tons)                  | yield_tons                       | Double |
  | Soil_Type                    | soil_type                        | String |
  | Season                       | season                           | String |
  | Water_Usage(cubic meters)    | water_usage_cubic_meters         | Double |
  | ingestion_date               | ingestion_date                   | Timestamp (unchanged) |

- **FR-008**: Silver MUST remove all fully duplicate rows (identical across all fields) using
  `farm_id` as the primary deduplication key. If multiple rows share the same `farm_id`, only
  the first occurrence is retained.
- **FR-009**: All numeric columns listed in FR-007 MUST be explicitly cast to `Double`. Records
  that fail numeric casting MUST be excluded and the count of excluded records MUST be logged.
- **FR-010**: Silver MUST validate at entry that all source columns defined in FR-007 are
  present in the Bronze schema. Missing mandatory columns MUST cause the pipeline to halt with
  an error.
- **FR-011**: Silver MUST write to `agrobusiness.agriculture_silver` using full table overwrite.
- **FR-012**: Null handling in Silver:
  - `farm_id`: a null value MUST cause the pipeline to halt.
  - `yield_tons`, `water_usage_cubic_meters`: null values are retained in Silver (excluded only at Gold).
  - All other fields: nulls are retained as-is.

**Gold Layer**

- **FR-013**: Gold MUST read exclusively from `agrobusiness.agriculture_silver`.
- **FR-014**: Gold MUST produce two distinct tables:
  - `agrobusiness.agriculture_gold.avg_yield_by_crop_type`: one row per `crop_type` containing
    the average of `yield_tons` (null `yield_tons` values excluded from the average calculation).
  - `agrobusiness.agriculture_gold.total_water_by_irrigation_season`: one row per
    `(irrigation_type, season)` combination containing the sum of `water_usage_cubic_meters`
    (null values excluded).
- **FR-015**: Both Gold tables MUST be written using full table overwrite.
- **FR-016**: Records where the aggregation key (`crop_type`, or `irrigation_type`/`season`) is
  null MUST be excluded from the Gold tables and the count of excluded records MUST be logged.

**Pipeline Orchestration**

- **FR-017**: A single entry-point script (`run_pipeline.py`) MUST orchestrate Bronze → Silver → Gold
  in sequence. If any stage fails, subsequent stages MUST NOT execute.
- **FR-018**: Every stage MUST log: layer name, start time, input record count, output record count,
  and elapsed time.
- **FR-019**: All file paths and catalog/schema names MUST be configurable via environment
  variables or a config file. No hard-coded absolute paths are permitted in source code.

**Testing**

- **FR-020**: Unit tests MUST cover every transformation function in Bronze, Silver, and Gold modules.
- **FR-021**: An integration test MUST run the full pipeline end-to-end on a representative fixture
  dataset and assert correct record counts and schema for all output tables.
- **FR-022**: Tests MUST be runnable with `pytest` using a local Spark session; no cluster is required.

### Key Entities

- **Farm Record**: A single farm observation from the source CSV. Identified by `farm_id`.
  Contains crop type, farm area, irrigation method, fertilizer/pesticide usage, crop yield,
  soil type, growing season, and water consumption.
- **Bronze Table** (`agriculture_bronze`): Raw landing table. Mirrors CSV schema plus `ingestion_date`.
  Single source of truth for raw data.
- **Silver Table** (`agriculture_silver`): Cleansed, conformed farm records. `snake_case` columns,
  correct types, no duplicates. Source for all analytical queries and Gold derivations.
- **Gold Table — Average Yield by Crop** (`avg_yield_by_crop_type`): Aggregate view answering
  "which crop types produce the highest average yield (tons)?". Granularity: one row per `crop_type`.
- **Gold Table — Total Water by Irrigation & Season** (`total_water_by_irrigation_season`):
  Aggregate view answering "how much water does each irrigation method consume per season?".
  Granularity: one row per `(irrigation_type, season)` combination.


## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: Running the full pipeline twice consecutively on the same source CSV produces
  identical record counts in all five tables on both runs (idempotency verified).
- **SC-002**: The Silver table contains zero duplicate `farm_id` values after any pipeline run.
- **SC-003**: All numeric columns in the Silver table have no mixed-type values — 100% of
  non-null values are of `Double` type.
- **SC-004**: The `avg_yield_by_crop_type` Gold table contains exactly one row per distinct
  crop type found in Silver (null crop types excluded).
- **SC-005**: The `total_water_by_irrigation_season` Gold table contains exactly one row per
  distinct `(irrigation_type, season)` pair found in Silver (null keys excluded).
- **SC-006**: The complete pipeline (Bronze + Silver + Gold) processes the full
  `agriculture_dataset.csv` and completes without errors.
- **SC-007**: Each pipeline stage logs input count, output count, and duration — observable
  without inspecting source code.
- **SC-008**: All transformation functions have automated test coverage with a minimum of 80%
  of public functions covered.
- **SC-009**: Running `pytest` produces zero failures and zero warnings across all unit and
  integration tests.


## Assumptions

- The source file `agriculture_dataset.csv` is a complete, self-contained snapshot of farm records;
  it is not incrementally appended — a new run always replaces the previous full dataset.
- The `farm_id` column (e.g., `F001`, `F002`) is the natural identifier for a farm record and
  is unique within a single source file; deduplication in Silver is keyed on `farm_id`.
- The pipeline runs in a local single-node environment; no distributed cluster or cloud
  infrastructure is required for this version.
- The `/lakehouse/` directory at the project root is the designated Delta metastore location
  and is writable by the process running the pipeline.
- The catalog name `agrobusiness` and schema names `agriculture_bronze`, `agriculture_silver`,
  and `agriculture_gold` are fixed for this feature; renaming requires a spec amendment.
- All rows in the source CSV share the same schema as the header row observed during spec authoring
  (10 columns: `Farm_ID`, `Crop_Type`, `Farm_Area(acres)`, `Irrigation_Type`,
  `Fertilizer_Used(tons)`, `Pesticide_Used(kg)`, `Yield(tons)`, `Soil_Type`, `Season`,
  `Water_Usage(cubic meters)`). Any schema change in the source invalidates this spec.
- `ingestion_date` captures the pipeline run start time and is the same value for all rows
  ingested in a single execution (not the file modification time).
- Dependencies are managed via `uv` with a `pyproject.toml` at the project root; the
  developer is responsible for running `uv sync` before executing the pipeline.
