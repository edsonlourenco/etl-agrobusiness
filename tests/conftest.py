"""Shared pytest fixtures for the Medallion ETL test suite."""

import pytest
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

# CSV header for the agriculture dataset (Bronze schema)
BRONZE_CSV_HEADER = (
    "Farm_ID,Crop_Type,Farm_Area(acres),Irrigation_Type,"
    "Fertilizer_Used(tons),Pesticide_Used(kg),Yield(tons),"
    "Soil_Type,Season,Water_Usage(cubic meters)"
)


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    """Module-scoped SparkSession with an isolated temporary Delta metastore."""
    warehouse = tmp_path_factory.mktemp("warehouse")
    builder = (
        SparkSession.builder.appName("etl-agrobusiness-test")
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.warehouse.dir", str(warehouse))
        .config("spark.ui.showConsoleProgress", "false")
    )
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="module")
def write_bronze_csv(tmp_path_factory):
    """Return a factory function that writes a Bronze-compatible CSV and returns its path."""
    base_dir = tmp_path_factory.mktemp("csvdata")
    _counter = [0]

    def _write(rows: list[str]) -> str:
        _counter[0] += 1
        csv_path = base_dir / f"fixture_{_counter[0]}.csv"
        content = BRONZE_CSV_HEADER + "\n" + "\n".join(rows)
        csv_path.write_text(content)
        return str(csv_path)

    return _write

