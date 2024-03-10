"""Tests for order transformation pipeline."""

import pytest
from pyspark.sql import functions as F
from datetime import datetime

from jobs.transform_orders import (
    cleanse_orders,
    deduplicate_orders,
    enrich_orders,
    select_silver_columns,
)


class TestCleanseOrders:
    """Tests for order data cleansing."""

    def test_status_normalized_to_uppercase(self, spark, sample_raw_orders):
        """Verify status values are normalized to uppercase."""
        result = cleanse_orders(sample_raw_orders)
        statuses = [row["status"] for row in result.select("status").collect()]
        for status in statuses:
            assert status == status.upper()

    def test_currency_defaults_to_usd(self, spark):
        """Verify null currency defaults to USD."""
        from schemas.orders import ORDERS_SCHEMA
        data = [("O1", "C1", "2024-01-15", "completed", "100.00", None,
                 "addr", None, "city", "ST", "00000", "US", "[]",
                 "2024-01-15", "2024-01-15")]
        df = spark.createDataFrame(data, schema=ORDERS_SCHEMA)

        result = cleanse_orders(df)
        currency = result.select("currency").collect()[0]["currency"]
        assert currency == "USD"

    def test_negative_amounts_filtered(self, spark):
        """Verify orders with negative total_amount are removed."""
        from schemas.orders import ORDERS_SCHEMA
        data = [
            ("O1", "C1", "2024-01-15", "completed", "100.00", "USD",
             "addr", None, "city", "ST", "00000", "US", "[]",
             "2024-01-15", "2024-01-15"),
            ("O2", "C2", "2024-01-15", "completed", "-50.00", "USD",
             "addr", None, "city", "ST", "00000", "US", "[]",
             "2024-01-15", "2024-01-15"),
        ]
        df = spark.createDataFrame(data, schema=ORDERS_SCHEMA)

        result = cleanse_orders(df)
        assert result.count() == 1
        assert result.collect()[0]["order_id"] == "O1"

    def test_null_order_id_filtered(self, spark):
        """Verify orders with null order_id are removed."""
        from schemas.orders import ORDERS_SCHEMA
        data = [(None, "C1", "2024-01-15", "completed", "100.00", "USD",
                 "addr", None, "city", "ST", "00000", "US", "[]",
                 "2024-01-15", "2024-01-15")]
        df = spark.createDataFrame(data, schema=ORDERS_SCHEMA)

        result = cleanse_orders(df)
        assert result.count() == 0


class TestDeduplicateOrders:
    """Tests for order deduplication."""

    def test_keeps_latest_version(self, spark, sample_raw_orders):
        """Verify only the latest version of each order is kept."""
        cleansed = cleanse_orders(sample_raw_orders)
        result = deduplicate_orders(cleansed)

        # ORD-001 appears twice; should keep the one with later updated_at
        ord_001 = result.filter(F.col("order_id") == "ORD-001").collect()
        assert len(ord_001) == 1
        assert ord_001[0]["status"] == "SHIPPED"

    def test_unique_order_ids(self, spark, sample_raw_orders):
        """Verify all order_ids are unique after deduplication."""
        cleansed = cleanse_orders(sample_raw_orders)
        result = deduplicate_orders(cleansed)

        total = result.count()
        distinct = result.select("order_id").distinct().count()
        assert total == distinct


class TestEnrichOrders:
    """Tests for order enrichment."""

    def test_year_month_extracted(self, spark, sample_raw_orders):
        """Verify order_year and order_month are correctly extracted."""
        cleansed = cleanse_orders(sample_raw_orders)
        deduped = deduplicate_orders(cleansed)
        result = enrich_orders(deduped)

        row = result.filter(F.col("order_id") == "ORD-001").collect()[0]
        assert row["order_year"] == 2024
        assert row["order_month"] == 1

    def test_international_flag(self, spark, sample_raw_orders):
        """Verify is_international flag is set correctly."""
        cleansed = cleanse_orders(sample_raw_orders)
        deduped = deduplicate_orders(cleansed)
        result = enrich_orders(deduped)

        us_order = result.filter(F.col("order_id") == "ORD-001").collect()[0]
        assert us_order["is_international"] is False

        fr_order = result.filter(F.col("order_id") == "ORD-003").collect()[0]
        assert fr_order["is_international"] is True

    def test_processed_at_set(self, spark, sample_raw_orders):
        """Verify _processed_at timestamp is set."""
        cleansed = cleanse_orders(sample_raw_orders)
        deduped = deduplicate_orders(cleansed)
        result = enrich_orders(deduped)

        null_count = result.filter(F.col("_processed_at").isNull()).count()
        assert null_count == 0
