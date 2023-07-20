"""Data freshness monitoring for pipeline health checks.

Tracks the age of data partitions and tables to detect stale data,
late-arriving events, and pipeline delays.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from utils.logging_utils import get_logger
from utils.s3_utils import S3Client

logger = get_logger(__name__)


@dataclass
class FreshnessResult:
    table_name: str
    is_fresh: bool
    latest_timestamp: Optional[datetime]
    age_hours: float
    max_age_hours: float
    partition_checked: Optional[str]
    message: str


class FreshnessMonitor:
    """Monitor data freshness across tables and partitions."""

    def __init__(
        self,
        spark: SparkSession,
        s3_client: Optional[S3Client] = None,
    ):
        self.spark = spark
        self.s3_client = s3_client or S3Client()

    def check_table_freshness(
        self,
        table_path: str,
        table_name: str,
        timestamp_column: str = "_processed_at",
        max_age_hours: float = 24.0,
        reference_time: Optional[datetime] = None,
    ) -> FreshnessResult:
        """Check if a Delta table has been updated within the expected window.

        Args:
            table_path: S3 path to the Delta table.
            table_name: Human-readable table name for reporting.
            timestamp_column: Column containing processing timestamp.
            max_age_hours: Maximum acceptable age in hours.
            reference_time: Reference time for age calculation (default: now UTC).

        Returns:
            FreshnessResult with freshness status.
        """
        ref_time = reference_time or datetime.now(timezone.utc)

        try:
            df = self.spark.read.format("delta").load(table_path)
            latest_row = df.agg(F.max(timestamp_column).alias("latest")).collect()[0]
            latest_ts = latest_row["latest"]

            if latest_ts is None:
                return FreshnessResult(
                    table_name=table_name,
                    is_fresh=False,
                    latest_timestamp=None,
                    age_hours=float("inf"),
                    max_age_hours=max_age_hours,
                    partition_checked=None,
                    message=f"No data found in {table_name}",
                )

            # Ensure timezone awareness
            if latest_ts.tzinfo is None:
                latest_ts = latest_ts.replace(tzinfo=timezone.utc)

            age = ref_time - latest_ts
            age_hours = age.total_seconds() / 3600
            is_fresh = age_hours <= max_age_hours

            return FreshnessResult(
                table_name=table_name,
                is_fresh=is_fresh,
                latest_timestamp=latest_ts,
                age_hours=round(age_hours, 2),
                max_age_hours=max_age_hours,
                partition_checked=None,
                message=(
                    f"{table_name} is {'fresh' if is_fresh else 'STALE'}: "
                    f"age={age_hours:.1f}h (max={max_age_hours}h)"
                ),
            )
        except Exception as e:
            logger.error("Freshness check failed for %s: %s", table_name, e)
            return FreshnessResult(
                table_name=table_name,
                is_fresh=False,
                latest_timestamp=None,
                age_hours=float("inf"),
                max_age_hours=max_age_hours,
                partition_checked=None,
                message=f"Freshness check error: {e}",
            )

    def check_partition_freshness(
        self,
        table_path: str,
        table_name: str,
        expected_partition: str,
        partition_column: str = "_ingestion_date",
    ) -> FreshnessResult:
        """Check if an expected partition exists and has data.

        Args:
            table_path: S3 path to the Delta table.
            table_name: Table name for reporting.
            expected_partition: Expected partition value (e.g., "2024-01-15").
            partition_column: Partition column name.

        Returns:
            FreshnessResult indicating partition existence.
        """
        try:
            df = self.spark.read.format("delta").load(table_path)
            partition_df = df.filter(F.col(partition_column) == expected_partition)
            count = partition_df.count()

            return FreshnessResult(
                table_name=table_name,
                is_fresh=count > 0,
                latest_timestamp=None,
                age_hours=0.0 if count > 0 else float("inf"),
                max_age_hours=0.0,
                partition_checked=expected_partition,
                message=(
                    f"Partition {partition_column}={expected_partition} "
                    f"{'exists' if count > 0 else 'MISSING'} "
                    f"({count} records)"
                ),
            )
        except Exception as e:
            logger.error("Partition freshness check failed: %s", e)
            return FreshnessResult(
                table_name=table_name,
                is_fresh=False,
                latest_timestamp=None,
                age_hours=float("inf"),
                max_age_hours=0.0,
                partition_checked=expected_partition,
                message=f"Partition check error: {e}",
            )

    def check_all_tables(
        self,
        table_configs: list[dict],
    ) -> list[FreshnessResult]:
        """Run freshness checks across multiple tables.

        Args:
            table_configs: List of dicts with keys:
                - path: S3 path
                - name: table name
                - timestamp_column: (optional)
                - max_age_hours: (optional, default 24)

        Returns:
            List of FreshnessResult objects.
        """
        results = []
        for config in table_configs:
            result = self.check_table_freshness(
                table_path=config["path"],
                table_name=config["name"],
                timestamp_column=config.get("timestamp_column", "_processed_at"),
                max_age_hours=config.get("max_age_hours", 24.0),
            )
            results.append(result)
            log_fn = logger.info if result.is_fresh else logger.warning
            log_fn(result.message)

        stale_count = sum(1 for r in results if not r.is_fresh)
        logger.info(
            "Freshness check complete: %d/%d tables fresh",
            len(results) - stale_count,
            len(results),
        )
        return results
