"""Shared local Spark/Iceberg configuration for PayTanja batch applications."""

import os
from pathlib import Path

CATALOG = "paytanja"
NAMESPACES = ("bronze", "silver", "gold")
RUNTIME = "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0"
EXTENSION = "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"


def warehouse_path():
    """Use a stable absolute filesystem path, independent of the job's cwd."""
    path = Path(os.environ.get("PAYTANJA_WAREHOUSE", "~/paytanja_data/warehouse")).expanduser()
    if not path.is_absolute():
        raise ValueError("PAYTANJA_WAREHOUSE must be an absolute local path")
    return path.resolve()


def create_spark(app_name="PayTanja-Iceberg"):
    """Call once per application, before creating any other Spark session."""
    from pyspark.sql import SparkSession

    root = warehouse_path()
    root.mkdir(parents=True, exist_ok=True)
    prefix = f"spark.sql.catalog.{CATALOG}"
    builder = (SparkSession.builder.appName(app_name)
               .master("local[2]")
               .config("spark.ui.enabled", "false")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.extensions", EXTENSION)
               .config(prefix, "org.apache.iceberg.spark.SparkCatalog")
               .config(f"{prefix}.type", "hadoop")
               .config(f"{prefix}.warehouse", root.as_uri()))
    # Preserve any additional connectors supplied by the project activation script.
    if RUNTIME not in os.environ.get("PYSPARK_SUBMIT_ARGS", ""):
        builder = builder.config("spark.jars.packages", RUNTIME)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    if spark.conf.get("spark.sql.extensions", "") != EXTENSION:
        raise RuntimeError("Start a fresh Spark application with Iceberg extensions")
    return spark


def initialize_namespaces(spark):
    for namespace in NAMESPACES:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{namespace}")


def main():
    spark = create_spark()
    try:
        initialize_namespaces(spark)
        print(f"Warehouse: {warehouse_path().as_uri()}")
        spark.sql(f"SHOW NAMESPACES IN {CATALOG}").show(truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
