"""Data quality check framework for validating ETL pipeline outputs.

Provides a composable set of checks that can be run against any DataFrame
to validate completeness, uniqueness, consistency, and business rules.
"""

from dataclasses import dataclass, field
from enum import Enum
from typing import Callable, Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from utils.logging_utils import get_logger

logger = get_logger(__name__)


class CheckSeverity(Enum):
    CRITICAL = "critical"  # Fails the pipeline
    WARNING = "warning"    # Logs but continues
    INFO = "info"          # Informational only


@dataclass
class CheckResult:
    check_name: str
    passed: bool
    severity: CheckSeverity
    metric_value: float
    threshold: float
    message: str
    details: dict = field(default_factory=dict)


@dataclass
class QualityCheck:
    name: str
    check_fn: Callable[[DataFrame], CheckResult]
    severity: CheckSeverity = CheckSeverity.CRITICAL


class DataQualityChecker:
    """Orchestrates data quality checks against DataFrames."""

    def __init__(self, table_name: str):
        self.table_name = table_name
        self._checks: list[QualityCheck] = []

    def add_null_check(
        self,
        column: str,
        max_null_fraction: float = 0.0,
        severity: CheckSeverity = CheckSeverity.CRITICAL,
    ) -> "DataQualityChecker":
        """Check that null values in a column do not exceed the threshold."""

        def _check(df: DataFrame) -> CheckResult:
            total = df.count()
            if total == 0:
                return CheckResult(
                    f"null_check_{column}", True, severity, 0.0,
                    max_null_fraction, "Empty DataFrame", {},
                )
            null_count = df.filter(F.col(column).isNull()).count()
            null_fraction = null_count / total
            passed = null_fraction <= max_null_fraction
            return CheckResult(
                check_name=f"null_check_{column}",
                passed=passed,
                severity=severity,
                metric_value=null_fraction,
                threshold=max_null_fraction,
                message=f"Null fraction for {column}: {null_fraction:.4f} "
                        f"(threshold: {max_null_fraction})",
                details={"null_count": null_count, "total_count": total},
            )

        self._checks.append(QualityCheck(f"null_check_{column}", _check, severity))
        return self

    def add_uniqueness_check(
        self,
        columns: list[str],
        severity: CheckSeverity = CheckSeverity.CRITICAL,
    ) -> "DataQualityChecker":
        """Check that the specified columns form a unique key."""
        col_str = ",".join(columns)

        def _check(df: DataFrame) -> CheckResult:
            total = df.count()
            distinct = df.select(*columns).distinct().count()
            dup_count = total - distinct
            passed = dup_count == 0
            return CheckResult(
                check_name=f"uniqueness_check_{col_str}",
                passed=passed,
                severity=severity,
                metric_value=float(dup_count),
                threshold=0.0,
                message=f"Duplicate count for ({col_str}): {dup_count}",
                details={"total": total, "distinct": distinct},
            )

        self._checks.append(QualityCheck(f"uniqueness_check_{col_str}", _check, severity))
        return self

    def add_range_check(
        self,
        column: str,
        min_value: Optional[float] = None,
        max_value: Optional[float] = None,
        severity: CheckSeverity = CheckSeverity.WARNING,
    ) -> "DataQualityChecker":
        """Check that values fall within expected range."""

        def _check(df: DataFrame) -> CheckResult:
            violations = df
            if min_value is not None:
                violations = violations.filter(F.col(column) < min_value)
            if max_value is not None:
                violations = violations.union(
                    df.filter(F.col(column) > max_value)
                )
            violation_count = violations.count()
            total = df.count()
            fraction = violation_count / total if total > 0 else 0.0
            return CheckResult(
                check_name=f"range_check_{column}",
                passed=violation_count == 0,
                severity=severity,
                metric_value=fraction,
                threshold=0.0,
                message=f"Range violations for {column}: {violation_count} "
                        f"(range: [{min_value}, {max_value}])",
                details={"violations": violation_count, "total": total},
            )

        self._checks.append(QualityCheck(f"range_check_{column}", _check, severity))
        return self

    def add_row_count_check(
        self,
        min_rows: int = 1,
        max_rows: Optional[int] = None,
        severity: CheckSeverity = CheckSeverity.CRITICAL,
    ) -> "DataQualityChecker":
        """Check that row count is within expected bounds."""

        def _check(df: DataFrame) -> CheckResult:
            count = df.count()
            passed = count >= min_rows
            if max_rows is not None:
                passed = passed and count <= max_rows
            return CheckResult(
                check_name="row_count_check",
                passed=passed,
                severity=severity,
                metric_value=float(count),
                threshold=float(min_rows),
                message=f"Row count: {count} (expected: [{min_rows}, {max_rows}])",
                details={"count": count},
            )

        self._checks.append(QualityCheck("row_count_check", _check, severity))
        return self

    def add_referential_check(
        self,
        column: str,
        reference_df: DataFrame,
        reference_column: str,
        severity: CheckSeverity = CheckSeverity.WARNING,
    ) -> "DataQualityChecker":
        """Check referential integrity against another DataFrame."""

        def _check(df: DataFrame) -> CheckResult:
            orphans = (
                df.select(column)
                .distinct()
                .join(
                    reference_df.select(F.col(reference_column).alias(column)),
                    on=column,
                    how="left_anti",
                )
            )
            orphan_count = orphans.count()
            total = df.select(column).distinct().count()
            fraction = orphan_count / total if total > 0 else 0.0
            return CheckResult(
                check_name=f"referential_check_{column}",
                passed=orphan_count == 0,
                severity=severity,
                metric_value=fraction,
                threshold=0.0,
                message=f"Orphan records in {column}: {orphan_count}/{total}",
                details={"orphan_count": orphan_count, "total_distinct": total},
            )

        self._checks.append(
            QualityCheck(f"referential_check_{column}", _check, severity)
        )
        return self

    def add_custom_check(
        self,
        name: str,
        check_fn: Callable[[DataFrame], CheckResult],
        severity: CheckSeverity = CheckSeverity.WARNING,
    ) -> "DataQualityChecker":
        """Add a custom check function."""
        self._checks.append(QualityCheck(name, check_fn, severity))
        return self

    def run(self, df: DataFrame) -> list[CheckResult]:
        """Execute all registered checks against the DataFrame.

        Returns:
            List of CheckResult objects.

        Raises:
            DataQualityError: If any CRITICAL check fails.
        """
        results = []
        for check in self._checks:
            try:
                result = check.check_fn(df)
                results.append(result)
                status = "PASS" if result.passed else "FAIL"
                logger.info(
                    "[%s] %s: %s - %s",
                    status, self.table_name, result.check_name, result.message,
                )
            except Exception as e:
                logger.error("Check %s failed with error: %s", check.name, e)
                results.append(CheckResult(
                    check_name=check.name,
                    passed=False,
                    severity=check.severity,
                    metric_value=-1.0,
                    threshold=0.0,
                    message=f"Check execution error: {e}",
                ))

        critical_failures = [
            r for r in results
            if not r.passed and r.severity == CheckSeverity.CRITICAL
        ]
        if critical_failures:
            failure_msg = "; ".join(r.message for r in critical_failures)
            raise DataQualityError(
                f"Critical data quality failures for {self.table_name}: {failure_msg}",
                results=results,
            )

        return results


class DataQualityError(Exception):
    """Raised when critical data quality checks fail."""

    def __init__(self, message: str, results: list[CheckResult]):
        super().__init__(message)
        self.results = results
