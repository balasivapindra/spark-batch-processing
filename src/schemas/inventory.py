"""PySpark schema definitions for the inventory domain."""

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
    TimestampType,
    BooleanType,
    LongType,
)

# Raw schema - from warehouse management system
INVENTORY_SCHEMA = StructType([
    StructField("product_id", StringType(), nullable=False),
    StructField("warehouse_id", StringType(), nullable=False),
    StructField("sku", StringType(), nullable=True),
    StructField("product_name", StringType(), nullable=True),
    StructField("category", StringType(), nullable=True),
    StructField("subcategory", StringType(), nullable=True),
    StructField("quantity_on_hand", StringType(), nullable=True),
    StructField("quantity_reserved", StringType(), nullable=True),
    StructField("quantity_available", StringType(), nullable=True),
    StructField("reorder_point", StringType(), nullable=True),
    StructField("reorder_quantity", StringType(), nullable=True),
    StructField("unit_cost", StringType(), nullable=True),
    StructField("unit_price", StringType(), nullable=True),
    StructField("last_restock_date", StringType(), nullable=True),
    StructField("snapshot_timestamp", StringType(), nullable=True),
])

# Silver layer - typed and enriched
INVENTORY_SILVER_SCHEMA = StructType([
    StructField("product_id", StringType(), nullable=False),
    StructField("warehouse_id", StringType(), nullable=False),
    StructField("sku", StringType(), nullable=True),
    StructField("product_name", StringType(), nullable=True),
    StructField("category", StringType(), nullable=True),
    StructField("subcategory", StringType(), nullable=True),
    StructField("quantity_on_hand", IntegerType(), nullable=False),
    StructField("quantity_reserved", IntegerType(), nullable=False),
    StructField("quantity_available", IntegerType(), nullable=False),
    StructField("reorder_point", IntegerType(), nullable=True),
    StructField("reorder_quantity", IntegerType(), nullable=True),
    StructField("unit_cost", DoubleType(), nullable=True),
    StructField("unit_price", DoubleType(), nullable=True),
    StructField("inventory_value", DoubleType(), nullable=True),
    StructField("is_below_reorder_point", BooleanType(), nullable=False),
    StructField("days_since_restock", IntegerType(), nullable=True),
    StructField("last_restock_date", TimestampType(), nullable=True),
    StructField("snapshot_date", TimestampType(), nullable=False),
    StructField("_processed_at", TimestampType(), nullable=False),
    StructField("_version", LongType(), nullable=False),
])
