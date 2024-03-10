"""Tests for schema validation."""

import pytest
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType,
    TimestampType,
)

from quality.schema_validator import SchemaValidator


@pytest.fixture
def expected_schema():
    return StructType([
        StructField("id", StringType(), nullable=False),
        StructField("name", StringType(), nullable=True),
        StructField("amount", DoubleType(), nullable=False),
        StructField("count", IntegerType(), nullable=True),
    ])


@pytest.fixture
def matching_df(spark, expected_schema):
    data = [("1", "Alice", 100.0, 5)]
    return spark.createDataFrame(data, schema=expected_schema)


@pytest.fixture
def mismatched_df(spark):
    schema = StructType([
        StructField("id", StringType(), nullable=False),
        StructField("name", StringType(), nullable=True),
        StructField("amount", StringType(), nullable=False),  # Wrong type
        StructField("extra_col", StringType(), nullable=True),  # Extra column
        # Missing 'count' column
    ])
    data = [("1", "Alice", "100.0", "extra")]
    return spark.createDataFrame(data, schema=schema)


class TestSchemaValidation:
    """Tests for schema validation logic."""

    def test_valid_schema_passes(self, matching_df, expected_schema):
        validator = SchemaValidator()
        result = validator.validate(matching_df, expected_schema)
        assert result.is_valid is True
        assert len(result.violations) == 0

    def test_missing_column_detected(self, mismatched_df, expected_schema):
        validator = SchemaValidator(allow_extra_columns=True, strict_types=False)
        result = validator.validate(mismatched_df, expected_schema)
        missing = [v for v in result.violations if v.violation_type == "missing_column"]
        assert len(missing) == 1
        assert missing[0].column_name == "count"

    def test_extra_column_detected(self, mismatched_df, expected_schema):
        validator = SchemaValidator(allow_extra_columns=False, strict_types=False)
        result = validator.validate(mismatched_df, expected_schema)
        extra = [v for v in result.violations if v.violation_type == "extra_column"]
        assert len(extra) == 1
        assert extra[0].column_name == "extra_col"

    def test_type_mismatch_detected(self, mismatched_df, expected_schema):
        validator = SchemaValidator(allow_extra_columns=True, strict_nullability=False)
        result = validator.validate(mismatched_df, expected_schema)
        type_violations = [v for v in result.violations if v.violation_type == "type_mismatch"]
        assert any(v.column_name == "amount" for v in type_violations)

    def test_extra_columns_allowed(self, mismatched_df, expected_schema):
        validator = SchemaValidator(
            allow_extra_columns=True,
            strict_types=False,
            strict_nullability=False,
        )
        result = validator.validate(mismatched_df, expected_schema)
        extra = [v for v in result.violations if v.violation_type == "extra_column"]
        assert len(extra) == 0


class TestSchemaEnforcement:
    """Tests for schema enforcement (auto-correction)."""

    def test_enforce_adds_missing_columns(self, spark, expected_schema):
        partial_schema = StructType([
            StructField("id", StringType(), nullable=False),
            StructField("name", StringType(), nullable=True),
        ])
        df = spark.createDataFrame([("1", "Alice")], schema=partial_schema)

        validator = SchemaValidator(strict_nullability=False)
        result = validator.validate_and_enforce(df, expected_schema)

        assert "amount" in result.columns
        assert "count" in result.columns
        assert result.count() == 1

    def test_enforce_drops_extra_columns(self, spark, expected_schema):
        extended_schema = StructType([
            StructField("id", StringType(), nullable=False),
            StructField("name", StringType(), nullable=True),
            StructField("amount", DoubleType(), nullable=False),
            StructField("count", IntegerType(), nullable=True),
            StructField("extra", StringType(), nullable=True),
        ])
        df = spark.createDataFrame(
            [("1", "Alice", 100.0, 5, "extra")], schema=extended_schema
        )

        validator = SchemaValidator()
        result = validator.validate_and_enforce(df, expected_schema)

        assert "extra" not in result.columns
        assert len(result.columns) == 4

    def test_enforce_preserves_valid_schema(self, matching_df, expected_schema):
        validator = SchemaValidator()
        result = validator.validate_and_enforce(matching_df, expected_schema)
        assert result.columns == matching_df.columns
        assert result.count() == matching_df.count()
