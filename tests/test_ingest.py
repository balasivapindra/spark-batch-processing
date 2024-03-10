"""Tests for raw data ingestion job."""

import pytest
from pyspark.sql import functions as F

from jobs.ingest_raw_data import add_ingestion_metadata, read_source_data


class TestAddIngestionMetadata:
    """Tests for ingestion metadata enrichment."""

    def test_adds_metadata_columns(self, spark, sample_raw_orders):
        """Verify all expected metadata columns are added."""
        result = add_ingestion_metadata(sample_raw_orders, "orders")
        columns = result.columns

        assert "_ingested_at" in columns
        assert "_source_file" in columns
        assert "_source_table" in columns
        assert "_ingestion_date" in columns

    def test_source_table_value(self, spark, sample_raw_orders):
        """Verify _source_table is set correctly."""
        result = add_ingestion_metadata(sample_raw_orders, "orders")
        source_tables = [
            row["_source_table"]
            for row in result.select("_source_table").distinct().collect()
        ]
        assert source_tables == ["orders"]

    def test_preserves_original_columns(self, spark, sample_raw_orders):
        """Verify original columns are preserved after adding metadata."""
        original_columns = set(sample_raw_orders.columns)
        result = add_ingestion_metadata(sample_raw_orders, "orders")
        result_columns = set(result.columns)

        assert original_columns.issubset(result_columns)

    def test_preserves_row_count(self, spark, sample_raw_orders):
        """Verify row count is unchanged after adding metadata."""
        original_count = sample_raw_orders.count()
        result = add_ingestion_metadata(sample_raw_orders, "orders")
        assert result.count() == original_count


class TestReadSourceData:
    """Tests for source data reading with schema enforcement."""

    def test_read_json_data(self, spark, tmp_path):
        """Test reading JSON source data."""
        # Write sample data as JSON
        data = [
            {"order_id": "O1", "customer_id": "C1", "order_date": "2024-01-15",
             "status": "completed", "total_amount": "100.00", "currency": "USD",
             "shipping_address_line1": "123 Main", "shipping_address_line2": None,
             "shipping_city": "NYC", "shipping_state": "NY", "shipping_zip": "10001",
             "shipping_country": "US", "items": "[]",
             "created_at": "2024-01-15", "updated_at": "2024-01-15"},
        ]
        json_path = str(tmp_path / "orders")
        spark.createDataFrame(data).write.json(json_path)

        result = read_source_data(spark, json_path, "orders", "json")
        assert result.count() == 1
        assert "order_id" in result.columns

    def test_invalid_table_raises_error(self, spark, tmp_path):
        """Test that an unknown table name raises ValueError."""
        with pytest.raises(ValueError, match="No schema registered"):
            read_source_data(spark, str(tmp_path), "nonexistent_table", "csv")

    def test_invalid_format_raises_error(self, spark, tmp_path):
        """Test that an unsupported file format raises ValueError."""
        with pytest.raises(ValueError, match="Unsupported file format"):
            read_source_data(spark, str(tmp_path), "orders", "avro")
