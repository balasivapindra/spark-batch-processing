"""Order transformation pipeline: bronze to silver layer.

Reads bronze order data, applies cleansing, deduplication, type casting,
business enrichment, and writes to silver layer as a Delta table with
merge (upsert) semantics.
"""

import argparse
from datetime import datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

from utils.spark_session import get_spark_session
from utils.config_loader import load_config, get_s3_paths
from utils.logging_utils import JobLogger


def deduplicate_orders(df: DataFrame) -> DataFrame:
    """Keep the latest version of each order based on updated_at."""
    window = Window.partitionBy("order_id").orderBy(F.col("updated_at").desc())
    return (
        df.withColumn("_row_num", F.row_number().over(window))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
    )


def cleanse_orders(df: DataFrame) -> DataFrame:
    """Apply data cleansing rules to order data."""
    return (
        df
        # Cast types from string
        .withColumn("order_date", F.to_timestamp("order_date"))
        .withColumn("total_amount", F.col("total_amount").cast("double"))
        .withColumn("created_at", F.to_timestamp("created_at"))
        .withColumn("updated_at", F.to_timestamp("updated_at"))
        # Normalize status
        .withColumn("status", F.upper(F.trim(F.col("status"))))
        # Default currency
        .withColumn("currency", F.coalesce(F.upper(F.trim(F.col("currency"))), F.lit("USD")))
        # Filter invalid records
        .filter(F.col("order_id").isNotNull())
        .filter(F.col("customer_id").isNotNull())
        .filter(F.col("total_amount") >= 0)
    )


def enrich_orders(df: DataFrame) -> DataFrame:
    """Add derived business columns."""
    return (
        df
        .withColumn("order_year", F.year("order_date"))
        .withColumn("order_month", F.month("order_date"))
        .withColumn(
            "is_international",
            F.when(F.col("shipping_country") != F.lit("US"), True).otherwise(False),
        )
        .withColumn(
            "item_count",
            F.when(F.col("items").isNotNull(), F.size(F.from_json(
                F.col("items"),
                "array<struct<product_id:string,quantity:int,unit_price:double,discount:double>>",
            ))).otherwise(F.lit(0)),
        )
        .withColumn(
            "total_discount",
            F.when(
                F.col("items").isNotNull(),
                F.aggregate(
                    F.from_json(
                        F.col("items"),
                        "array<struct<product_id:string,quantity:int,unit_price:double,discount:double>>",
                    ),
                    F.lit(0.0),
                    lambda acc, item: acc + F.coalesce(item.discount, F.lit(0.0)),
                ),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn("net_amount", F.col("total_amount") - F.coalesce(F.col("total_discount"), F.lit(0.0)))
        .withColumn("_processed_at", F.current_timestamp())
        .withColumn("_version", F.lit(1).cast("long"))
    )


def select_silver_columns(df: DataFrame) -> DataFrame:
    """Select and order columns for the silver orders table."""
    return df.select(
        "order_id",
        "customer_id",
        "order_date",
        "order_year",
        "order_month",
        "status",
        "total_amount",
        "currency",
        "item_count",
        "total_discount",
        "net_amount",
        F.col("shipping_country").alias("shipping_country"),
        F.col("shipping_state").alias("shipping_state"),
        "is_international",
        "created_at",
        "updated_at",
        "_processed_at",
        "_version",
    )


def upsert_to_silver(
    spark: SparkSession,
    updates_df: DataFrame,
    silver_path: str,
) -> dict:
    """Merge updates into the silver orders Delta table.

    Uses Delta Lake MERGE for upsert semantics on order_id.

    Returns:
        Metrics with insert/update counts.
    """
    if DeltaTable.isDeltaTable(spark, silver_path):
        delta_table = DeltaTable.forPath(spark, silver_path)
        merge_result = (
            delta_table.alias("target")
            .merge(
                updates_df.alias("source"),
                "target.order_id = source.order_id",
            )
            .whenMatchedUpdate(
                condition="source.updated_at > target.updated_at",
                set={
                    "customer_id": "source.customer_id",
                    "order_date": "source.order_date",
                    "order_year": "source.order_year",
                    "order_month": "source.order_month",
                    "status": "source.status",
                    "total_amount": "source.total_amount",
                    "currency": "source.currency",
                    "item_count": "source.item_count",
                    "total_discount": "source.total_discount",
                    "net_amount": "source.net_amount",
                    "shipping_country": "source.shipping_country",
                    "shipping_state": "source.shipping_state",
                    "is_international": "source.is_international",
                    "updated_at": "source.updated_at",
                    "_processed_at": "source._processed_at",
                    "_version": "target._version + 1",
                },
            )
            .whenNotMatchedInsertAll()
            .execute()
        )
        # Compact small files
        delta_table.optimize().executeCompaction()
        return {"operation": "merge"}
    else:
        # First write
        (
            updates_df.write
            .format("delta")
            .mode("overwrite")
            .partitionBy("order_year", "order_month")
            .save(silver_path)
        )
        return {"operation": "initial_write"}


def main():
    parser = argparse.ArgumentParser(description="Transform orders: bronze to silver")
    parser.add_argument("--partition-date", default=datetime.utcnow().strftime("%Y-%m-%d"))
    parser.add_argument("--environment", default="dev")
    parser.add_argument("--full-refresh", action="store_true")
    args = parser.parse_args()

    config = load_config(args.environment)
    s3_paths = get_s3_paths(config)

    spark = get_spark_session(
        app_name="transform-orders",
        environment=args.environment,
    )
    logger = JobLogger("transform_orders", args.environment, run_id=args.partition_date)

    # Read bronze orders
    bronze_path = f"{s3_paths['bronze']}/orders"
    if args.full_refresh:
        logger.info("Running full refresh from all bronze partitions")
        bronze_df = spark.read.format("delta").load(bronze_path)
    else:
        logger.info(f"Reading bronze partition for date: {args.partition_date}")
        bronze_df = (
            spark.read.format("delta")
            .load(bronze_path)
            .filter(F.col("_ingestion_date") == args.partition_date)
        )

    source_count = bronze_df.count()
    logger.info(f"Read {source_count} records from bronze")

    # Transform pipeline
    silver_df = (
        bronze_df
        .transform(cleanse_orders)
        .transform(deduplicate_orders)
        .transform(enrich_orders)
        .transform(select_silver_columns)
    )

    silver_count = silver_df.count()

    # Write to silver
    silver_path = f"{s3_paths['silver']}/orders"
    result = upsert_to_silver(spark, silver_df, silver_path)

    logger.log_metrics({
        "source_count": source_count,
        "silver_count": silver_count,
        "filtered_count": source_count - silver_count,
        "operation": result["operation"],
        "partition_date": args.partition_date,
    })

    spark.stop()


if __name__ == "__main__":
    main()
