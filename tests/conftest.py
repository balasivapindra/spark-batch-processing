"""Shared test fixtures for PySpark testing."""

import os
import sys
import pytest
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    TimestampType, IntegerType,
)

# Add src to path for imports
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))


@pytest.fixture(scope="session")
def spark():
    """Create a SparkSession for testing with Delta Lake support."""
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("spark-batch-etl-tests")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.default.parallelism", "2")
        .config("spark.sql.warehouse.dir", "/tmp/spark-warehouse-test")
        .config("spark.driver.extraJavaOptions", "-Dderby.system.home=/tmp/derby-test")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def sample_raw_orders(spark):
    """Create a sample raw orders DataFrame."""
    data = [
        ("ORD-001", "CUST-001", "2024-01-15 10:30:00", "completed", "150.00", "USD",
         "123 Main St", None, "New York", "NY", "10001", "US",
         '[{"product_id":"P1","quantity":2,"unit_price":50.0,"discount":5.0},'
         '{"product_id":"P2","quantity":1,"unit_price":55.0,"discount":0.0}]',
         "2024-01-15 10:30:00", "2024-01-15 10:30:00"),
        ("ORD-002", "CUST-002", "2024-01-15 11:00:00", "pending", "75.50", "USD",
         "456 Oak Ave", "Apt 2B", "Los Angeles", "CA", "90001", "US",
         '[{"product_id":"P3","quantity":1,"unit_price":75.50,"discount":0.0}]',
         "2024-01-15 11:00:00", "2024-01-15 11:00:00"),
        ("ORD-003", "CUST-003", "2024-01-16 09:00:00", "cancelled", "200.00", "EUR",
         "789 Rue Example", None, "Paris", None, "75001", "FR",
         '[{"product_id":"P1","quantity":4,"unit_price":50.0,"discount":10.0}]',
         "2024-01-16 09:00:00", "2024-01-16 09:00:00"),
        ("ORD-001", "CUST-001", "2024-01-15 10:30:00", "shipped", "150.00", "USD",
         "123 Main St", None, "New York", "NY", "10001", "US",
         '[{"product_id":"P1","quantity":2,"unit_price":50.0,"discount":5.0},'
         '{"product_id":"P2","quantity":1,"unit_price":55.0,"discount":0.0}]',
         "2024-01-15 10:30:00", "2024-01-16 08:00:00"),  # Updated version of ORD-001
    ]

    from schemas.orders import ORDERS_SCHEMA
    return spark.createDataFrame(data, schema=ORDERS_SCHEMA)


@pytest.fixture
def sample_raw_customers(spark):
    """Create a sample raw customers DataFrame."""
    data = [
        ("CUST-001", "alice@example.com", "Alice", "Johnson", "+1-555-0101",
         "123 Main St", None, "New York", "NY", "10001", "US",
         "2023-01-15", "premium", "true", "2023-01-15 00:00:00", "2024-01-10 00:00:00"),
        ("CUST-002", "bob@example.com", "Bob", "Smith", "+1-555-0102",
         "456 Oak Ave", "Apt 2B", "Los Angeles", "CA", "90001", "US",
         "2023-06-20", "standard", "true", "2023-06-20 00:00:00", "2024-01-08 00:00:00"),
        ("CUST-003", "carol@example.com", "Carol", "Dupont", "+33-1-234567",
         "789 Rue Example", None, "Paris", None, "75001", "FR",
         "2023-09-01", "premium", "false", "2023-09-01 00:00:00", "2023-12-15 00:00:00"),
    ]

    from schemas.customers import CUSTOMERS_SCHEMA
    return spark.createDataFrame(data, schema=CUSTOMERS_SCHEMA)


@pytest.fixture
def sample_raw_inventory(spark):
    """Create a sample raw inventory DataFrame."""
    data = [
        ("P1", "WH-001", "SKU-001", "Widget A", "Electronics", "Gadgets",
         "100", "10", "90", "20", "50", "10.00", "29.99",
         "2024-01-01 00:00:00", "2024-01-15 06:00:00"),
        ("P2", "WH-001", "SKU-002", "Widget B", "Electronics", "Gadgets",
         "5", "2", "3", "10", "25", "15.00", "39.99",
         "2023-12-01 00:00:00", "2024-01-15 06:00:00"),
        ("P3", "WH-002", "SKU-003", "Gizmo C", "Home", "Kitchen",
         "0", "0", "0", "5", "10", "8.00", "19.99",
         "2023-10-15 00:00:00", "2024-01-15 06:00:00"),
        ("P1", "WH-002", "SKU-001", "Widget A", "Electronics", "Gadgets",
         "50", "5", "45", "20", "50", "10.00", "29.99",
         "2024-01-10 00:00:00", "2024-01-15 06:00:00"),
    ]

    from schemas.inventory import INVENTORY_SCHEMA
    return spark.createDataFrame(data, schema=INVENTORY_SCHEMA)


@pytest.fixture
def sample_silver_orders(spark):
    """Create a sample silver orders DataFrame for downstream tests."""
    data = [
        ("ORD-001", "CUST-001", datetime(2024, 1, 15, 10, 30), 2024, 1,
         "SHIPPED", 150.00, "USD", 2, 5.00, 145.00, "US", "NY", False,
         datetime(2024, 1, 15, 10, 30), datetime(2024, 1, 16, 8, 0),
         datetime(2024, 1, 16, 12, 0), 1),
        ("ORD-002", "CUST-002", datetime(2024, 1, 15, 11, 0), 2024, 1,
         "PENDING", 75.50, "USD", 1, 0.00, 75.50, "US", "CA", False,
         datetime(2024, 1, 15, 11, 0), datetime(2024, 1, 15, 11, 0),
         datetime(2024, 1, 16, 12, 0), 1),
        ("ORD-003", "CUST-003", datetime(2024, 1, 16, 9, 0), 2024, 1,
         "CANCELLED", 200.00, "EUR", 4, 10.00, 190.00, "FR", None, True,
         datetime(2024, 1, 16, 9, 0), datetime(2024, 1, 16, 9, 0),
         datetime(2024, 1, 16, 12, 0), 1),
    ]

    from schemas.orders import ORDERS_SILVER_SCHEMA
    return spark.createDataFrame(data, schema=ORDERS_SILVER_SCHEMA)


@pytest.fixture
def tmp_delta_path(tmp_path):
    """Provide a temporary directory path for Delta table writes."""
    return str(tmp_path / "delta_test")
