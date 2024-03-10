"""Tests for data quality check framework."""

import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType

from quality.data_quality_checks import (
    DataQualityChecker,
    DataQualityError,
    CheckSeverity,
    CheckResult,
)


@pytest.fixture
def quality_df(spark):
    """Create a DataFrame for quality check testing."""
    schema = StructType([
        StructField("id", StringType(), False),
        StructField("value", DoubleType(), True),
        StructField("category", StringType(), True),
    ])
    data = [
        ("1", 100.0, "A"),
        ("2", 200.0, "B"),
        ("3", None, "A"),
        ("4", 50.0, "C"),
        ("5", 300.0, None),
    ]
    return spark.createDataFrame(data, schema=schema)


@pytest.fixture
def duplicate_df(spark):
    """Create a DataFrame with duplicate keys."""
    schema = StructType([
        StructField("id", StringType(), False),
        StructField("value", DoubleType(), True),
    ])
    data = [
        ("1", 100.0),
        ("1", 100.0),  # duplicate
        ("2", 200.0),
        ("3", 300.0),
    ]
    return spark.createDataFrame(data, schema=schema)


class TestNullCheck:
    """Tests for null value checks."""

    def test_null_check_passes_with_no_nulls(self, quality_df):
        checker = DataQualityChecker("test_table").add_null_check("id", 0.0)
        results = checker.run(quality_df)
        assert results[0].passed is True

    def test_null_check_fails_on_nulls(self, quality_df):
        checker = DataQualityChecker("test_table").add_null_check(
            "value", 0.0, severity=CheckSeverity.WARNING
        )
        results = checker.run(quality_df)
        assert results[0].passed is False
        assert results[0].metric_value == pytest.approx(0.2, abs=0.01)

    def test_null_check_passes_within_threshold(self, quality_df):
        checker = DataQualityChecker("test_table").add_null_check("value", 0.25)
        results = checker.run(quality_df)
        assert results[0].passed is True


class TestUniquenessCheck:
    """Tests for uniqueness checks."""

    def test_uniqueness_passes_no_duplicates(self, quality_df):
        checker = DataQualityChecker("test_table").add_uniqueness_check(["id"])
        results = checker.run(quality_df)
        assert results[0].passed is True

    def test_uniqueness_fails_with_duplicates(self, duplicate_df):
        checker = DataQualityChecker("test_table").add_uniqueness_check(
            ["id"], severity=CheckSeverity.WARNING
        )
        results = checker.run(duplicate_df)
        assert results[0].passed is False
        assert results[0].details["total"] == 4
        assert results[0].details["distinct"] == 3


class TestRangeCheck:
    """Tests for value range checks."""

    def test_range_check_passes(self, quality_df):
        checker = DataQualityChecker("test_table").add_range_check(
            "value", min_value=0.0, max_value=500.0
        )
        results = checker.run(quality_df)
        assert results[0].passed is True

    def test_range_check_fails_out_of_range(self, quality_df):
        checker = DataQualityChecker("test_table").add_range_check(
            "value", min_value=100.0, max_value=250.0
        )
        results = checker.run(quality_df)
        assert results[0].passed is False


class TestRowCountCheck:
    """Tests for row count checks."""

    def test_row_count_passes(self, quality_df):
        checker = DataQualityChecker("test_table").add_row_count_check(min_rows=1)
        results = checker.run(quality_df)
        assert results[0].passed is True

    def test_row_count_fails_too_few(self, quality_df):
        checker = DataQualityChecker("test_table").add_row_count_check(
            min_rows=100, severity=CheckSeverity.WARNING
        )
        results = checker.run(quality_df)
        assert results[0].passed is False

    def test_row_count_fails_too_many(self, quality_df):
        checker = DataQualityChecker("test_table").add_row_count_check(
            min_rows=1, max_rows=3, severity=CheckSeverity.WARNING
        )
        results = checker.run(quality_df)
        assert results[0].passed is False


class TestCriticalFailure:
    """Tests for critical failure behavior."""

    def test_critical_failure_raises_error(self, quality_df):
        checker = (
            DataQualityChecker("test_table")
            .add_null_check("value", 0.0, severity=CheckSeverity.CRITICAL)
        )
        with pytest.raises(DataQualityError) as exc_info:
            checker.run(quality_df)
        assert len(exc_info.value.results) > 0

    def test_warning_does_not_raise(self, quality_df):
        checker = (
            DataQualityChecker("test_table")
            .add_null_check("value", 0.0, severity=CheckSeverity.WARNING)
        )
        results = checker.run(quality_df)
        assert any(not r.passed for r in results)


class TestMultipleChecks:
    """Tests for running multiple checks together."""

    def test_multiple_checks_all_pass(self, quality_df):
        checker = (
            DataQualityChecker("test_table")
            .add_null_check("id", 0.0)
            .add_row_count_check(min_rows=1)
            .add_uniqueness_check(["id"])
        )
        results = checker.run(quality_df)
        assert len(results) == 3
        assert all(r.passed for r in results)
