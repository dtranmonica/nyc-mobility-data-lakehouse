import logging
from pathlib import Path
from pyspark.sql import SparkSession

#Configure structured logging
logging.basicConfig(
    level=logging.INFO,
    format= "%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger(__name__)

def create_spark_session(app_name: str = "SchemaInspector") -> SparkSession:
    """Create a local SparkSession optimized for a MacBook environment."""
    return (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.session.timeZone", "America/New_York")
        .getOrCreate()
    )

def inspect_parquet_schemas(spark: SparkSession, files: dict[str, Path]) -> None:
    """Print schema, row count, and sample rows for each Bronze Parquet dataset."""
    for service, file_path in files.items():
        if not file_path.exists():
            logger.warning("File not found for [%s]: %s", service, file_path)
            continue

        logger.info("=== Inspecting [%s]: %s ===", service.upper(), file_path)
        df = spark.read.parquet(str(file_path))

        print(f"\n--- {service.upper()} SCHEMA (rows: {df.count():,}) ---")
        df.printSchema()

        print(f"--- {service.upper()} SAMPLE (3 rows) ---")
        df.show(3, truncate=False)

def main() -> None:
    """Run schema inspection across 2025-01 Bronze TLC trip files."""
    bronze_tlc_dir = Path("data/bronze/tlc")
    target_files = {
        "yellow": bronze_tlc_dir / "yellow/year=2025/yellow_tripdata_2025-01.parquet",
        "green": bronze_tlc_dir / "green/year=2025/green_tripdata_2025-01.parquet",
        "fhvhv": bronze_tlc_dir / "fhvhv/year=2025/fhvhv_tripdata_2025-01.parquet",
    }

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    try:
        inspect_parquet_schemas(spark, target_files)
    finally:
        spark.stop()

if __name__ == "__main__":
    main()