"""Schema validation for DataFrames against expected PySpark StructType definitions.

Validates column names, types, nullability, and structural compatibility
between actual and expected schemas.
"""

from dataclasses import dataclass
from typing import Optional

from pyspark.sql import DataFrame
from pyspark.sql.types import StructType, StructField, ArrayType, MapType

from utils.logging_utils import get_logger

logger = get_logger(__name__)


@dataclass
class SchemaViolation:
    violation_type: str  # missing_column, extra_column, type_mismatch, nullability
    column_name: str
    expected: Optional[str]
    actual: Optional[str]
    message: str


@dataclass
class SchemaValidationResult:
    is_valid: bool
    violations: list[SchemaViolation]
    expected_columns: int
    actual_columns: int

    @property
    def summary(self) -> str:
        if self.is_valid:
            return f"Schema valid: {self.actual_columns} columns match expected"
        violation_types = {}
        for v in self.violations:
            violation_types[v.violation_type] = violation_types.get(v.violation_type, 0) + 1
        return (
            f"Schema invalid: {len(self.violations)} violations "
            f"({violation_types})"
        )


class SchemaValidator:
    """Validates DataFrame schemas against expected StructType definitions."""

    def __init__(
        self,
        allow_extra_columns: bool = False,
        strict_nullability: bool = True,
        strict_types: bool = True,
    ):
        """
        Args:
            allow_extra_columns: If True, extra columns in actual schema are allowed.
            strict_nullability: If True, nullability must match exactly.
            strict_types: If True, data types must match exactly.
        """
        self.allow_extra_columns = allow_extra_columns
        self.strict_nullability = strict_nullability
        self.strict_types = strict_types

    def validate(
        self,
        df: DataFrame,
        expected_schema: StructType,
    ) -> SchemaValidationResult:
        """Validate a DataFrame's schema against expected schema.

        Args:
            df: DataFrame to validate.
            expected_schema: Expected PySpark StructType.

        Returns:
            SchemaValidationResult with violation details.
        """
        actual_schema = df.schema
        violations = []

        expected_fields = {f.name: f for f in expected_schema.fields}
        actual_fields = {f.name: f for f in actual_schema.fields}

        # Check for missing columns
        for name, field in expected_fields.items():
            if name not in actual_fields:
                violations.append(SchemaViolation(
                    violation_type="missing_column",
                    column_name=name,
                    expected=str(field.dataType),
                    actual=None,
                    message=f"Expected column '{name}' ({field.dataType}) is missing",
                ))
            else:
                actual_field = actual_fields[name]
                # Type check
                if self.strict_types and not self._types_compatible(
                    field.dataType, actual_field.dataType
                ):
                    violations.append(SchemaViolation(
                        violation_type="type_mismatch",
                        column_name=name,
                        expected=str(field.dataType),
                        actual=str(actual_field.dataType),
                        message=(
                            f"Column '{name}' type mismatch: "
                            f"expected {field.dataType}, got {actual_field.dataType}"
                        ),
                    ))
                # Nullability check
                if self.strict_nullability and field.nullable != actual_field.nullable:
                    violations.append(SchemaViolation(
                        violation_type="nullability",
                        column_name=name,
                        expected=f"nullable={field.nullable}",
                        actual=f"nullable={actual_field.nullable}",
                        message=(
                            f"Column '{name}' nullability mismatch: "
                            f"expected nullable={field.nullable}, "
                            f"got nullable={actual_field.nullable}"
                        ),
                    ))

        # Check for extra columns
        if not self.allow_extra_columns:
            for name in actual_fields:
                if name not in expected_fields:
                    violations.append(SchemaViolation(
                        violation_type="extra_column",
                        column_name=name,
                        expected=None,
                        actual=str(actual_fields[name].dataType),
                        message=f"Unexpected column '{name}' ({actual_fields[name].dataType})",
                    ))

        result = SchemaValidationResult(
            is_valid=len(violations) == 0,
            violations=violations,
            expected_columns=len(expected_fields),
            actual_columns=len(actual_fields),
        )

        if result.is_valid:
            logger.info("Schema validation passed: %s", result.summary)
        else:
            logger.warning("Schema validation failed: %s", result.summary)
            for v in violations:
                logger.warning("  - [%s] %s", v.violation_type, v.message)

        return result

    @staticmethod
    def _types_compatible(expected, actual) -> bool:
        """Check if two PySpark types are structurally compatible."""
        if type(expected) != type(actual):
            return False
        if isinstance(expected, StructType):
            exp_names = {f.name for f in expected.fields}
            act_names = {f.name for f in actual.fields}
            return exp_names == act_names
        if isinstance(expected, ArrayType):
            return SchemaValidator._types_compatible(
                expected.elementType, actual.elementType
            )
        if isinstance(expected, MapType):
            return (
                SchemaValidator._types_compatible(expected.keyType, actual.keyType)
                and SchemaValidator._types_compatible(expected.valueType, actual.valueType)
            )
        return True

    def validate_and_enforce(
        self,
        df: DataFrame,
        expected_schema: StructType,
    ) -> DataFrame:
        """Validate schema and cast DataFrame to match expected schema.

        Missing columns are added as nulls, extra columns are dropped,
        and types are cast to expected types.
        """
        result = self.validate(df, expected_schema)
        if result.is_valid:
            return df

        # Apply corrections
        corrected = df
        expected_fields = {f.name: f for f in expected_schema.fields}
        actual_fields = {f.name for f in df.schema.fields}

        # Add missing columns as nulls
        from pyspark.sql import functions as F
        for name, field in expected_fields.items():
            if name not in actual_fields:
                corrected = corrected.withColumn(name, F.lit(None).cast(field.dataType))

        # Cast existing columns to expected types
        for name, field in expected_fields.items():
            if name in actual_fields:
                corrected = corrected.withColumn(name, F.col(name).cast(field.dataType))

        # Select only expected columns in order
        corrected = corrected.select(*[f.name for f in expected_schema.fields])

        logger.info("Schema enforced: corrected %d violations", len(result.violations))
        return corrected
