"""PySpark schema definitions for the orders domain."""

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
    TimestampType,
    ArrayType,
    BooleanType,
    LongType,
)

# Raw ingestion schema - matches upstream source format
ORDERS_SCHEMA = StructType([
    StructField("order_id", StringType(), nullable=False),
    StructField("customer_id", StringType(), nullable=False),
    StructField("order_date", StringType(), nullable=False),
    StructField("status", StringType(), nullable=True),
    StructField("total_amount", StringType(), nullable=True),
    StructField("currency", StringType(), nullable=True),
    StructField("shipping_address_line1", StringType(), nullable=True),
    StructField("shipping_address_line2", StringType(), nullable=True),
    StructField("shipping_city", StringType(), nullable=True),
    StructField("shipping_state", StringType(), nullable=True),
    StructField("shipping_zip", StringType(), nullable=True),
    StructField("shipping_country", StringType(), nullable=True),
    StructField("items", StringType(), nullable=True),  # JSON array as string
    StructField("created_at", StringType(), nullable=True),
    StructField("updated_at", StringType(), nullable=True),
])

# Bronze layer - parsed types, minimal transformation
ORDERS_BRONZE_SCHEMA = StructType([
    StructField("order_id", StringType(), nullable=False),
    StructField("customer_id", StringType(), nullable=False),
    StructField("order_date", TimestampType(), nullable=False),
    StructField("status", StringType(), nullable=True),
    StructField("total_amount", DoubleType(), nullable=True),
    StructField("currency", StringType(), nullable=True),
    StructField("shipping_address", StructType([
        StructField("line1", StringType(), nullable=True),
        StructField("line2", StringType(), nullable=True),
        StructField("city", StringType(), nullable=True),
        StructField("state", StringType(), nullable=True),
        StructField("zip", StringType(), nullable=True),
        StructField("country", StringType(), nullable=True),
    ]), nullable=True),
    StructField("items", ArrayType(StructType([
        StructField("product_id", StringType(), nullable=False),
        StructField("product_name", StringType(), nullable=True),
        StructField("quantity", IntegerType(), nullable=True),
        StructField("unit_price", DoubleType(), nullable=True),
        StructField("discount", DoubleType(), nullable=True),
    ])), nullable=True),
    StructField("created_at", TimestampType(), nullable=True),
    StructField("updated_at", TimestampType(), nullable=True),
    StructField("_ingested_at", TimestampType(), nullable=False),
    StructField("_source_file", StringType(), nullable=False),
])

# Silver layer - business-ready, deduplicated, enriched
ORDERS_SILVER_SCHEMA = StructType([
    StructField("order_id", StringType(), nullable=False),
    StructField("customer_id", StringType(), nullable=False),
    StructField("order_date", TimestampType(), nullable=False),
    StructField("order_year", IntegerType(), nullable=False),
    StructField("order_month", IntegerType(), nullable=False),
    StructField("status", StringType(), nullable=False),
    StructField("total_amount", DoubleType(), nullable=False),
    StructField("currency", StringType(), nullable=False),
    StructField("item_count", IntegerType(), nullable=False),
    StructField("total_discount", DoubleType(), nullable=True),
    StructField("net_amount", DoubleType(), nullable=False),
    StructField("shipping_country", StringType(), nullable=True),
    StructField("shipping_state", StringType(), nullable=True),
    StructField("is_international", BooleanType(), nullable=False),
    StructField("created_at", TimestampType(), nullable=True),
    StructField("updated_at", TimestampType(), nullable=True),
    StructField("_processed_at", TimestampType(), nullable=False),
    StructField("_version", LongType(), nullable=False),
])
