"""Raw data ingestion job: lands source files into the bronze layer with metadata.

Reads CSV/JSON/Parquet from the raw landing zone in S3, applies source schema,
adds ingestion metadata columns, and writes to the bronze layer as Delta tables.
"""

import argparse
import sys
from datetime import datetime

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from utils.spark_session import get_spark_session
from utils.config_loader import load_config, get_s3_paths
from utils.logging_utils import JobLogger
from utils.s3_utils import S3Client
from schemas.orders import ORDERS_SCHEMA
from schemas.customers import CUSTOMERS_SCHEMA
from schemas.inventory import INVENTORY_SCHEMA

SCHEMA_REGISTRY = {
    "orders": ORDERS_SCHEMA,
    "customers": CUSTOMERS_SCHEMA,
    "inventory": INVENTORY_SCHEMA,
}

SOURCE_FORMAT_MAP = {
    "orders": "json",
    "customers": "csv",
    "inventory": "csv",
}


def add_ingestion_metadata(df: DataFrame, source_table: str) -> DataFrame:
    """Add standard ingestion metadata columns to a DataFrame."""
    return (
        df.withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_source_table", F.lit(source_table))
        .withColumn("_ingestion_date", F.current_date())
    )


def read_source_data(
    spark,
    source_path: str,
    table_name: str,
    file_format: str,
) -> DataFrame:
    """Read source data from S3 with schema enforcement.

    Args:
        spark: SparkSession instance.
        source_path: S3 path to source data.
        table_name: Table name for schema lookup.
        file_format: Source file format (csv, json, parquet).

    Returns:
        DataFrame with enforced schema.
    """
    schema = SCHEMA_REGISTRY.get(table_name)
    if schema is None:
        raise ValueError(f"No schema registered for table: {table_name}")

    reader = spark.read.schema(schema)

    if file_format == "csv":
        df = reader.option("header", "true").option("mode", "PERMISSIVE").csv(source_path)
    elif file_format == "json":
        df = reader.option("mode", "PERMISSIVE").json(source_path)
    elif file_format == "parquet":
        df = reader.parquet(source_path)
    else:
        raise ValueError(f"Unsupported file format: {file_format}")

    return df


def ingest_table(
    spark,
    table_name: str,
    source_path: str,
    bronze_path: str,
    partition_date: str,
    logger: JobLogger,
) -> dict:
    """Ingest a single table from raw to bronze.

    Returns:
        Metrics dictionary with record counts.
    """
    file_format = SOURCE_FORMAT_MAP.get(table_name, "parquet")
    logger.info(f"Reading {table_name} from {source_path} as {file_format}")

    raw_df = read_source_data(spark, source_path, table_name, file_format)
    source_count = raw_df.count()
    logger.info(f"Read {source_count} records from source")

    # Add metadata
    bronze_df = add_ingestion_metadata(raw_df, table_name)

    # Drop exact duplicates within the batch
    bronze_df = bronze_df.dropDuplicates()
    deduped_count = bronze_df.count()

    # Write to bronze as Delta, partitioned by ingestion date
    output_path = f"{bronze_path}/{table_name}"
    (
        bronze_df.write
        .format("delta")
        .mode("append")
        .partitionBy("_ingestion_date")
        .save(output_path)
    )

    metrics = {
        "table": table_name,
        "source_count": source_count,
        "bronze_count": deduped_count,
        "duplicates_removed": source_count - deduped_count,
        "partition_date": partition_date,
        "output_path": output_path,
    }
    logger.log_metrics(metrics)
    return metrics


def main():
    parser = argparse.ArgumentParser(description="Ingest raw data into bronze layer")
    parser.add_argument("--tables", nargs="+", default=["orders", "customers", "inventory"])
    parser.add_argument("--partition-date", default=datetime.utcnow().strftime("%Y-%m-%d"))
    parser.add_argument("--environment", default="dev")
    args = parser.parse_args()

    config = load_config(args.environment)
    s3_paths = get_s3_paths(config)

    spark = get_spark_session(
        app_name="ingest-raw-data",
        environment=args.environment,
    )
    logger = JobLogger("ingest_raw_data", args.environment, run_id=args.partition_date)
    s3_client = S3Client(region=config.get("aws", {}).get("region", "us-east-1"))

    all_metrics = []
    for table in args.tables:
        source_path = f"{s3_paths['raw']}/{table}/dt={args.partition_date}"
        if not s3_client.path_exists(
            config["s3"]["bucket"],
            f"raw/{table}/dt={args.partition_date}",
        ):
            logger.warning(f"No data found for {table} at {source_path}, skipping")
            continue

        metrics = ingest_table(
            spark=spark,
            table_name=table,
            source_path=source_path,
            bronze_path=s3_paths["bronze"],
            partition_date=args.partition_date,
            logger=logger,
        )
        all_metrics.append(metrics)

    logger.info(f"Ingestion complete. Processed {len(all_metrics)} tables.")
    spark.stop()


if __name__ == "__main__":
    main()
