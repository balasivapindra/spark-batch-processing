"""Statistical anomaly detection for data pipeline metrics.

Uses historical statistics to detect anomalous values in record counts,
value distributions, and derived metrics.
"""

from dataclasses import dataclass
from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from utils.logging_utils import get_logger

logger = get_logger(__name__)


@dataclass
class AnomalyResult:
    metric_name: str
    is_anomalous: bool
    current_value: float
    mean: float
    std_dev: float
    z_score: float
    threshold: float
    direction: str  # "above", "below", "both"
    message: str


class AnomalyDetector:
    """Detect statistical anomalies in pipeline metrics using z-score method."""

    def __init__(
        self,
        spark: SparkSession,
        lookback_days: int = 30,
        z_score_threshold: float = 3.0,
    ):
        """
        Args:
            spark: SparkSession instance.
            lookback_days: Number of historical days for baseline calculation.
            z_score_threshold: Z-score beyond which a value is anomalous.
        """
        self.spark = spark
        self.lookback_days = lookback_days
        self.z_score_threshold = z_score_threshold

    def check_record_count_anomaly(
        self,
        current_count: int,
        history_df: DataFrame,
        count_column: str = "record_count",
        date_column: str = "metric_date",
    ) -> AnomalyResult:
        """Check if today's record count is anomalous vs. historical baseline.

        Args:
            current_count: Current record count to evaluate.
            history_df: DataFrame with historical counts.
            count_column: Column with historical count values.
            date_column: Column with date values.

        Returns:
            AnomalyResult with detection details.
        """
        stats = history_df.agg(
            F.mean(count_column).alias("mean"),
            F.stddev(count_column).alias("std_dev"),
            F.min(count_column).alias("min_val"),
            F.max(count_column).alias("max_val"),
            F.count(count_column).alias("sample_size"),
        ).collect()[0]

        mean = stats["mean"] or 0.0
        std_dev = stats["std_dev"] or 0.0
        sample_size = stats["sample_size"] or 0

        if sample_size < 7:
            return AnomalyResult(
                metric_name="record_count",
                is_anomalous=False,
                current_value=float(current_count),
                mean=mean,
                std_dev=std_dev,
                z_score=0.0,
                threshold=self.z_score_threshold,
                direction="both",
                message=f"Insufficient history ({sample_size} days) for anomaly detection",
            )

        z_score = (current_count - mean) / std_dev if std_dev > 0 else 0.0
        is_anomalous = abs(z_score) > self.z_score_threshold

        direction = "above" if z_score > 0 else "below" if z_score < 0 else "normal"

        return AnomalyResult(
            metric_name="record_count",
            is_anomalous=is_anomalous,
            current_value=float(current_count),
            mean=round(mean, 2),
            std_dev=round(std_dev, 2),
            z_score=round(z_score, 2),
            threshold=self.z_score_threshold,
            direction=direction,
            message=(
                f"Record count {'ANOMALY' if is_anomalous else 'normal'}: "
                f"{current_count} (mean={mean:.0f}, std={std_dev:.0f}, z={z_score:.2f})"
            ),
        )

    def check_value_distribution(
        self,
        current_df: DataFrame,
        history_df: DataFrame,
        value_column: str,
        date_column: str = "metric_date",
    ) -> AnomalyResult:
        """Check if the distribution of a value column is anomalous.

        Compares current mean against historical rolling mean.
        """
        current_stats = current_df.agg(
            F.mean(value_column).alias("current_mean"),
            F.count(value_column).alias("current_count"),
        ).collect()[0]

        current_mean = current_stats["current_mean"] or 0.0

        history_stats = history_df.agg(
            F.mean(value_column).alias("hist_mean"),
            F.stddev(value_column).alias("hist_std"),
            F.count(value_column).alias("hist_count"),
        ).collect()[0]

        hist_mean = history_stats["hist_mean"] or 0.0
        hist_std = history_stats["hist_std"] or 0.0

        z_score = (current_mean - hist_mean) / hist_std if hist_std > 0 else 0.0
        is_anomalous = abs(z_score) > self.z_score_threshold

        return AnomalyResult(
            metric_name=f"distribution_{value_column}",
            is_anomalous=is_anomalous,
            current_value=round(current_mean, 2),
            mean=round(hist_mean, 2),
            std_dev=round(hist_std, 2),
            z_score=round(z_score, 2),
            threshold=self.z_score_threshold,
            direction="above" if z_score > 0 else "below",
            message=(
                f"Value distribution for {value_column} "
                f"{'ANOMALY' if is_anomalous else 'normal'}: "
                f"current_mean={current_mean:.2f}, hist_mean={hist_mean:.2f}, "
                f"z={z_score:.2f}"
            ),
        )

    def detect_trend_break(
        self,
        history_df: DataFrame,
        value_column: str,
        date_column: str = "metric_date",
        window_size: int = 7,
    ) -> AnomalyResult:
        """Detect sudden trend breaks using moving average comparison.

        Compares the latest window's mean against the prior window's mean.
        """
        window_spec = Window.orderBy(date_column).rowsBetween(
            -(window_size - 1), Window.currentRow
        )

        with_ma = history_df.withColumn(
            "moving_avg", F.avg(value_column).over(window_spec)
        ).orderBy(F.col(date_column).desc())

        recent = with_ma.limit(2).collect()
        if len(recent) < 2:
            return AnomalyResult(
                metric_name=f"trend_break_{value_column}",
                is_anomalous=False,
                current_value=0.0,
                mean=0.0,
                std_dev=0.0,
                z_score=0.0,
                threshold=self.z_score_threshold,
                direction="both",
                message="Insufficient data for trend analysis",
            )

        current_ma = recent[0]["moving_avg"]
        previous_ma = recent[1]["moving_avg"]

        pct_change = (
            (current_ma - previous_ma) / previous_ma * 100
            if previous_ma != 0 else 0.0
        )
        is_anomalous = abs(pct_change) > 50  # >50% change in moving average

        return AnomalyResult(
            metric_name=f"trend_break_{value_column}",
            is_anomalous=is_anomalous,
            current_value=round(current_ma, 2),
            mean=round(previous_ma, 2),
            std_dev=0.0,
            z_score=round(pct_change, 2),
            threshold=50.0,
            direction="above" if pct_change > 0 else "below",
            message=(
                f"Trend {'BREAK' if is_anomalous else 'stable'} for {value_column}: "
                f"MA change={pct_change:.1f}%"
            ),
        )
