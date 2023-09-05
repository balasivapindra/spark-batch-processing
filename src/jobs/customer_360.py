"""Customer 360 job: builds a unified customer profile in the gold layer.

Joins silver customers with aggregated order history to produce a
comprehensive customer view with RFM segmentation and lifetime metrics.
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


def compute_order_history(orders_df: DataFrame) -> DataFrame:
    """Aggregate order history per customer."""
    return orders_df.groupBy("customer_id").agg(
        F.count("order_id").alias("lifetime_order_count"),
        F.sum("net_amount").alias("lifetime_order_value"),
        F.avg("net_amount").alias("avg_order_value"),
        F.min("order_date").alias("first_order_date"),
        F.max("order_date").alias("last_order_date"),
        F.sum("item_count").alias("lifetime_items_purchased"),
        F.countDistinct(F.month("order_date")).alias("active_months"),
        F.sum(F.when(F.col("status") == "RETURNED", 1).otherwise(0)).alias("return_count"),
        F.sum(F.when(F.col("status") == "CANCELLED", 1).otherwise(0)).alias("cancel_count"),
        F.collect_set("shipping_country").alias("shipping_countries"),
    )


def compute_rfm_segments(df: DataFrame, reference_date: str) -> DataFrame:
    """Assign RFM (Recency, Frequency, Monetary) segments.

    Scoring:
    - Recency: days since last order (lower = better)
    - Frequency: order count (higher = better)
    - Monetary: lifetime value (higher = better)

    Each dimension scored 1-5, concatenated into a segment label.
    """
    ref_date = F.to_timestamp(F.lit(reference_date))

    df = df.withColumn(
        "days_since_last_order",
        F.datediff(ref_date, F.col("last_order_date")),
    )

    # Score using ntile over the entire population
    window = Window.orderBy(F.col("days_since_last_order").asc())
    df = df.withColumn("recency_score", 6 - F.ntile(5).over(window))

    window = Window.orderBy(F.col("lifetime_order_count").asc())
    df = df.withColumn("frequency_score", F.ntile(5).over(window))

    window = Window.orderBy(F.col("lifetime_order_value").asc())
    df = df.withColumn("monetary_score", F.ntile(5).over(window))

    df = df.withColumn(
        "rfm_score",
        F.col("recency_score") + F.col("frequency_score") + F.col("monetary_score"),
    )

    df = df.withColumn(
        "rfm_segment",
        F.when(F.col("rfm_score") >= 13, "Champions")
        .when(F.col("rfm_score") >= 10, "Loyal")
        .when(F.col("rfm_score") >= 7, "Potential")
        .when(F.col("rfm_score") >= 4, "At Risk")
        .otherwise("Hibernating"),
    )

    return df


def build_customer_360(
    customers_df: DataFrame,
    orders_df: DataFrame,
    reference_date: str,
) -> DataFrame:
    """Build the complete Customer 360 view."""
    order_history = compute_order_history(orders_df)
    order_history_rfm = compute_rfm_segments(order_history, reference_date)

    customer_360 = (
        customers_df.alias("c")
        .join(order_history_rfm.alias("o"), "customer_id", "left")
        .select(
            "c.customer_id",
            "c.email",
            F.concat_ws(" ", "c.first_name", "c.last_name").alias("full_name"),
            "c.phone",
            "c.city",
            "c.state",
            F.coalesce("c.zip_code", F.lit("")).alias("zip_code"),
            "c.country",
            F.to_timestamp("c.registration_date").alias("registration_date"),
            "c.customer_segment",
            F.when(F.lower("c.is_active") == "true", True).otherwise(False).alias("is_active"),
            F.coalesce("o.lifetime_order_count", F.lit(0)).alias("lifetime_order_count"),
            F.coalesce("o.lifetime_order_value", F.lit(0.0)).alias("lifetime_order_value"),
            F.coalesce("o.avg_order_value", F.lit(0.0)).alias("avg_order_value"),
            "o.first_order_date",
            "o.last_order_date",
            F.coalesce("o.days_since_last_order", F.lit(-1)).alias("days_since_last_order"),
            F.coalesce("o.lifetime_items_purchased", F.lit(0)).alias("lifetime_items_purchased"),
            F.coalesce("o.active_months", F.lit(0)).alias("active_months"),
            F.coalesce("o.return_count", F.lit(0)).alias("return_count"),
            F.coalesce("o.cancel_count", F.lit(0)).alias("cancel_count"),
            F.coalesce("o.rfm_segment", F.lit("New")).alias("rfm_segment"),
            F.coalesce("o.rfm_score", F.lit(0)).alias("rfm_score"),
            F.current_timestamp().alias("_processed_at"),
            F.lit(1).cast("long").alias("_version"),
        )
    )

    return customer_360


def main():
    parser = argparse.ArgumentParser(description="Build Customer 360 gold table")
    parser.add_argument(
        "--reference-date",
        default=datetime.utcnow().strftime("%Y-%m-%d"),
        help="Reference date for RFM calculation",
    )
    parser.add_argument("--environment", default="dev")
    args = parser.parse_args()

    config = load_config(args.environment)
    s3_paths = get_s3_paths(config)

    spark = get_spark_session(
        app_name="customer-360",
        environment=args.environment,
    )
    logger = JobLogger("customer_360", args.environment, run_id=args.reference_date)

    # Read silver tables
    customers_df = spark.read.format("delta").load(f"{s3_paths['silver']}/customers")
    orders_df = spark.read.format("delta").load(f"{s3_paths['silver']}/orders")

    logger.info("Building Customer 360 view")
    c360_df = build_customer_360(customers_df, orders_df, args.reference_date)

    # Write to gold with full overwrite (snapshot table)
    gold_path = f"{s3_paths['gold']}/customer_360"
    (
        c360_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(gold_path)
    )

    record_count = c360_df.count()
    segment_counts = (
        c360_df.groupBy("rfm_segment")
        .count()
        .collect()
    )
    segment_dist = {row["rfm_segment"]: row["count"] for row in segment_counts}

    logger.log_metrics({
        "total_customers": record_count,
        "rfm_distribution": segment_dist,
        "reference_date": args.reference_date,
    })

    spark.stop()


if __name__ == "__main__":
    main()
