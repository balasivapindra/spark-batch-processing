"""PySpark schema definitions for the customers domain."""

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

# Raw schema - ingested from CRM export
CUSTOMERS_SCHEMA = StructType([
    StructField("customer_id", StringType(), nullable=False),
    StructField("email", StringType(), nullable=True),
    StructField("first_name", StringType(), nullable=True),
    StructField("last_name", StringType(), nullable=True),
    StructField("phone", StringType(), nullable=True),
    StructField("address_line1", StringType(), nullable=True),
    StructField("address_line2", StringType(), nullable=True),
    StructField("city", StringType(), nullable=True),
    StructField("state", StringType(), nullable=True),
    StructField("zip_code", StringType(), nullable=True),
    StructField("country", StringType(), nullable=True),
    StructField("registration_date", StringType(), nullable=True),
    StructField("customer_segment", StringType(), nullable=True),
    StructField("is_active", StringType(), nullable=True),
    StructField("created_at", StringType(), nullable=True),
    StructField("updated_at", StringType(), nullable=True),
])

# Silver layer - cleansed and typed
CUSTOMERS_SILVER_SCHEMA = StructType([
    StructField("customer_id", StringType(), nullable=False),
    StructField("email", StringType(), nullable=True),
    StructField("full_name", StringType(), nullable=True),
    StructField("phone", StringType(), nullable=True),
    StructField("city", StringType(), nullable=True),
    StructField("state", StringType(), nullable=True),
    StructField("zip_code", StringType(), nullable=True),
    StructField("country", StringType(), nullable=True),
    StructField("registration_date", TimestampType(), nullable=True),
    StructField("customer_segment", StringType(), nullable=True),
    StructField("is_active", BooleanType(), nullable=False),
    StructField("lifetime_order_count", IntegerType(), nullable=True),
    StructField("lifetime_order_value", DoubleType(), nullable=True),
    StructField("avg_order_value", DoubleType(), nullable=True),
    StructField("first_order_date", TimestampType(), nullable=True),
    StructField("last_order_date", TimestampType(), nullable=True),
    StructField("days_since_last_order", IntegerType(), nullable=True),
    StructField("rfm_segment", StringType(), nullable=True),
    StructField("_processed_at", TimestampType(), nullable=False),
    StructField("_version", LongType(), nullable=False),
])
