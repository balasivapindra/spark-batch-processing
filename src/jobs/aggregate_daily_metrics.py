"""Daily metrics aggregation job: silver to gold layer.

Computes daily business KPIs from the silver orders table and writes
aggregated results to the gold layer as a Delta table.
"""

import argparse
from datetime import datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from delta.tables import DeltaTable

from utils.spark_session import get_spark_session
from utils.config_loader import load_config, get_s3_paths
from utils.logging_utils import JobLogger


def compute_daily_order_metrics(df: DataFrame, metric_date: str) -> DataFrame:
    """Compute daily order-level KPIs.

    Metrics include: total orders, revenue, AOV, items sold, cancellation rate,
    breakdown by status, currency, and geography.
    """
    daily_df = df.filter(F.to_date("order_date") == metric_date)

    metrics = daily_df.groupBy(
        F.to_date("order_date").alias("metric_date"),
        "currency",
        "shipping_country",
    ).agg(
        F.count("order_id").alias("total_orders"),
        F.sum("net_amount").alias("total_revenue"),
        F.avg("net_amount").alias("avg_order_value"),
        F.sum("item_count").alias("total_items_sold"),
        F.sum(F.when(F.col("status") == "CANCELLED", 1).otherwise(0)).alias("cancelled_orders"),
        F.sum(F.when(F.col("status") == "RETURNED", 1).otherwise(0)).alias("returned_orders"),
        F.sum(F.when(F.col("status") == "COMPLETED", 1).otherwise(0)).alias("completed_orders"),
        F.sum(F.when(F.col("status") == "PENDING", 1).otherwise(0)).alias("pending_orders"),
        F.sum("total_discount").alias("total_discounts"),
        F.countDistinct("customer_id").alias("unique_customers"),
        F.min("net_amount").alias("min_order_value"),
        F.max("net_amount").alias("max_order_value"),
        F.percentile_approx("net_amount", 0.5).alias("median_order_value"),
    )

    return metrics.withColumn(
        "cancellation_rate",
        F.when(F.col("total_orders") > 0,
               F.col("cancelled_orders") / F.col("total_orders")).otherwise(0.0),
    ).withColumn(
        "return_rate",
        F.when(F.col("total_orders") > 0,
               F.col("returned_orders") / F.col("total_orders")).otherwise(0.0),
    ).withColumn("_computed_at", F.current_timestamp())


def compute_daily_customer_metrics(df: DataFrame, metric_date: str) -> DataFrame:
    """Compute daily customer acquisition and retention metrics."""
    daily_df = df.filter(F.to_date("order_date") == metric_date)

    return daily_df.groupBy(
        F.to_date("order_date").alias("metric_date"),
    ).agg(
        F.countDistinct("customer_id").alias("active_customers"),
        F.count("order_id").alias("total_transactions"),
        F.sum("net_amount").alias("total_spend"),
        F.avg("net_amount").alias("avg_spend_per_transaction"),
    ).withColumn("_computed_at", F.current_timestamp())


def write_metrics(
    spark: SparkSession,
    metrics_df: DataFrame,
    gold_path: str,
    table_name: str,
) -> None:
    """Write metrics to gold layer with upsert on metric_date."""
    output_path = f"{gold_path}/{table_name}"

    if DeltaTable.isDeltaTable(spark, output_path):
        delta_table = DeltaTable.forPath(spark, output_path)
        merge_keys = "target.metric_date = source.metric_date"
        if "currency" in metrics_df.columns:
            merge_keys += " AND target.currency = source.currency"
        if "shipping_country" in metrics_df.columns:
            merge_keys += " AND target.shipping_country = source.shipping_country"

        (
            delta_table.alias("target")
            .merge(metrics_df.alias("source"), merge_keys)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        (
            metrics_df.write
            .format("delta")
            .mode("overwrite")
            .partitionBy("metric_date")
            .save(output_path)
        )


def main():
    parser = argparse.ArgumentParser(description="Compute daily aggregate metrics")
    parser.add_argument("--metric-date", default=datetime.utcnow().strftime("%Y-%m-%d"))
    parser.add_argument("--environment", default="dev")
    args = parser.parse_args()

    config = load_config(args.environment)
    s3_paths = get_s3_paths(config)

    spark = get_spark_session(
        app_name="aggregate-daily-metrics",
        environment=args.environment,
    )
    logger = JobLogger("aggregate_daily_metrics", args.environment, run_id=args.metric_date)

    # Read silver orders
    silver_orders = spark.read.format("delta").load(f"{s3_paths['silver']}/orders")
    logger.info(f"Computing metrics for date: {args.metric_date}")

    # Order metrics
    order_metrics = compute_daily_order_metrics(silver_orders, args.metric_date)
    order_count = order_metrics.count()
    write_metrics(spark, order_metrics, s3_paths["gold"], "daily_order_metrics")
    logger.info(f"Wrote {order_count} order metric rows to gold")

    # Customer metrics
    customer_metrics = compute_daily_customer_metrics(silver_orders, args.metric_date)
    cust_count = customer_metrics.count()
    write_metrics(spark, customer_metrics, s3_paths["gold"], "daily_customer_metrics")
    logger.info(f"Wrote {cust_count} customer metric rows to gold")

    logger.log_metrics({
        "metric_date": args.metric_date,
        "order_metric_rows": order_count,
        "customer_metric_rows": cust_count,
    })

    spark.stop()


if __name__ == "__main__":
    main()
