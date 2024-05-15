"""Inventory snapshot job: captures daily point-in-time inventory state.

Reads raw inventory data from the warehouse management system, applies
cleansing and enrichment, and writes a daily snapshot to the silver layer
with SCD Type 2 tracking for inventory level changes.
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
from schemas.inventory import INVENTORY_SCHEMA


def cleanse_inventory(df: DataFrame) -> DataFrame:
    """Apply cleansing rules and type casting to inventory data."""
    return (
        df
        .withColumn("quantity_on_hand", F.col("quantity_on_hand").cast("int"))
        .withColumn("quantity_reserved", F.col("quantity_reserved").cast("int"))
        .withColumn("quantity_available", F.col("quantity_available").cast("int"))
        .withColumn("reorder_point", F.col("reorder_point").cast("int"))
        .withColumn("reorder_quantity", F.col("reorder_quantity").cast("int"))
        .withColumn("unit_cost", F.col("unit_cost").cast("double"))
        .withColumn("unit_price", F.col("unit_price").cast("double"))
        .withColumn("last_restock_date", F.to_timestamp("last_restock_date"))
        .withColumn("snapshot_timestamp", F.to_timestamp("snapshot_timestamp"))
        .filter(F.col("product_id").isNotNull())
        .filter(F.col("warehouse_id").isNotNull())
        .filter(F.col("quantity_on_hand") >= 0)
    )


def enrich_inventory(df: DataFrame, snapshot_date: str) -> DataFrame:
    """Add derived columns and business logic to inventory data."""
    return (
        df
        .withColumn(
            "inventory_value",
            F.col("quantity_on_hand") * F.col("unit_cost"),
        )
        .withColumn(
            "is_below_reorder_point",
            F.when(
                F.col("reorder_point").isNotNull(),
                F.col("quantity_available") < F.col("reorder_point"),
            ).otherwise(False),
        )
        .withColumn(
            "days_since_restock",
            F.when(
                F.col("last_restock_date").isNotNull(),
                F.datediff(F.lit(snapshot_date), F.col("last_restock_date")),
            ).otherwise(None),
        )
        .withColumn("snapshot_date", F.to_timestamp(F.lit(snapshot_date)))
        .withColumn("_processed_at", F.current_timestamp())
        .withColumn("_version", F.lit(1).cast("long"))
    )


def deduplicate_snapshot(df: DataFrame) -> DataFrame:
    """Keep latest snapshot per product-warehouse combination."""
    window = Window.partitionBy("product_id", "warehouse_id").orderBy(
        F.col("snapshot_timestamp").desc()
    )
    return (
        df.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def compute_inventory_alerts(df: DataFrame) -> DataFrame:
    """Generate inventory alert flags for downstream consumption."""
    return df.withColumn(
        "alert_type",
        F.when(F.col("quantity_available") == 0, "OUT_OF_STOCK")
        .when(F.col("is_below_reorder_point"), "LOW_STOCK")
        .when(F.col("days_since_restock") > 90, "STALE_INVENTORY")
        .otherwise("NORMAL"),
    ).withColumn(
        "requires_action",
        F.col("alert_type").isin(["OUT_OF_STOCK", "LOW_STOCK"]),
    )


def write_snapshot(
    spark: SparkSession,
    snapshot_df: DataFrame,
    silver_path: str,
    snapshot_date: str,
) -> dict:
    """Write daily inventory snapshot to silver layer."""
    output_path = f"{silver_path}/inventory_snapshots"

    selected = snapshot_df.select(
        "product_id", "warehouse_id", "sku", "product_name",
        "category", "subcategory",
        "quantity_on_hand", "quantity_reserved", "quantity_available",
        "reorder_point", "reorder_quantity",
        "unit_cost", "unit_price", "inventory_value",
        "is_below_reorder_point", "days_since_restock",
        "last_restock_date", "snapshot_date",
        "alert_type", "requires_action",
        "_processed_at", "_version",
    )

    if DeltaTable.isDeltaTable(spark, output_path):
        delta_table = DeltaTable.forPath(spark, output_path)
        (
            delta_table.alias("target")
            .merge(
                selected.alias("source"),
                """target.product_id = source.product_id
                   AND target.warehouse_id = source.warehouse_id
                   AND target.snapshot_date = source.snapshot_date""",
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
        return {"operation": "merge"}
    else:
        (
            selected.write
            .format("delta")
            .mode("overwrite")
            .partitionBy("snapshot_date")
            .save(output_path)
        )
        return {"operation": "initial_write"}


def main():
    parser = argparse.ArgumentParser(description="Daily inventory snapshot job")
    parser.add_argument("--snapshot-date", default=datetime.utcnow().strftime("%Y-%m-%d"))
    parser.add_argument("--environment", default="dev")
    args = parser.parse_args()

    config = load_config(args.environment)
    s3_paths = get_s3_paths(config)

    spark = get_spark_session(
        app_name="inventory-snapshot",
        environment=args.environment,
    )
    logger = JobLogger("inventory_snapshot", args.environment, run_id=args.snapshot_date)

    # Read raw inventory data
    raw_path = f"{s3_paths['raw']}/inventory/dt={args.snapshot_date}"
    logger.info(f"Reading inventory snapshot from {raw_path}")

    raw_df = (
        spark.read
        .schema(INVENTORY_SCHEMA)
        .option("header", "true")
        .csv(raw_path)
    )

    source_count = raw_df.count()
    logger.info(f"Read {source_count} raw inventory records")

    # Transform pipeline
    snapshot_df = (
        raw_df
        .transform(cleanse_inventory)
        .transform(lambda df: enrich_inventory(df, args.snapshot_date))
        .transform(deduplicate_snapshot)
        .transform(compute_inventory_alerts)
    )

    result = write_snapshot(spark, snapshot_df, s3_paths["silver"], args.snapshot_date)
    final_count = snapshot_df.count()

    # Alert summary
    alert_summary = (
        snapshot_df.groupBy("alert_type")
        .count()
        .collect()
    )
    alerts = {row["alert_type"]: row["count"] for row in alert_summary}

    logger.log_metrics({
        "snapshot_date": args.snapshot_date,
        "source_count": source_count,
        "output_count": final_count,
        "operation": result["operation"],
        "alert_summary": alerts,
    })

    spark.stop()


if __name__ == "__main__":
    main()
