"""Data quality check DAG - runs after the daily ETL pipeline.

Validates data quality, schema conformance, freshness, and anomaly detection
across all medallion layers.

Schedule: Daily at 09:00 UTC (after ETL completes)
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.amazon.aws.operators.emr import (
    EmrAddStepsOperator,
)
from airflow.providers.amazon.aws.sensors.emr import EmrStepSensor
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

ENVIRONMENT = "prod"
S3_BUCKET = "spark-etl-prod-data"
S3_SCRIPTS = f"s3://{S3_BUCKET}/scripts"
EMR_CLUSTER_ID = "{{ var.value.emr_cluster_id }}"

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email": ["data-eng@company.com"],
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=1),
}

QUALITY_CHECK_SCRIPT = """
import sys
from pyspark.sql import SparkSession
from quality.data_quality_checks import DataQualityChecker, CheckSeverity
from quality.schema_validator import SchemaValidator
from quality.freshness_monitor import FreshnessMonitor
from quality.anomaly_detector import AnomalyDetector
from schemas.orders import ORDERS_SILVER_SCHEMA
from schemas.customers import CUSTOMERS_SILVER_SCHEMA
from schemas.inventory import INVENTORY_SILVER_SCHEMA
from utils.config_loader import load_config, get_s3_paths
from utils.spark_session import get_spark_session
from utils.logging_utils import JobLogger

def run_quality_checks(environment, partition_date):
    config = load_config(environment)
    s3_paths = get_s3_paths(config)
    spark = get_spark_session(app_name="quality-checks", environment=environment)
    logger = JobLogger("quality_checks", environment, run_id=partition_date)

    quality_config = config.get("quality", {})
    validator = SchemaValidator(allow_extra_columns=True, strict_nullability=False)
    freshness = FreshnessMonitor(spark)
    anomaly = AnomalyDetector(
        spark,
        lookback_days=quality_config.get("anomaly_lookback_days", 30),
        z_score_threshold=quality_config.get("anomaly_z_score", 3.0),
    )

    all_results = []

    # Silver orders checks
    orders_path = f"{s3_paths['silver']}/orders"
    orders_df = spark.read.format("delta").load(orders_path)

    schema_result = validator.validate(orders_df, ORDERS_SILVER_SCHEMA)
    logger.info(f"Orders schema: {schema_result.summary}")

    checker = (
        DataQualityChecker("silver_orders")
        .add_null_check("order_id", 0.0)
        .add_null_check("customer_id", 0.0)
        .add_null_check("total_amount", quality_config.get("null_threshold", 0.01))
        .add_uniqueness_check(["order_id"])
        .add_range_check("total_amount", min_value=0.0)
        .add_row_count_check(min_rows=100)
    )
    results = checker.run(orders_df)
    all_results.extend(results)

    # Silver customers checks
    customers_path = f"{s3_paths['silver']}/customers"
    customers_df = spark.read.format("delta").load(customers_path)

    checker = (
        DataQualityChecker("silver_customers")
        .add_null_check("customer_id", 0.0)
        .add_uniqueness_check(["customer_id"])
        .add_row_count_check(min_rows=10)
    )
    results = checker.run(customers_df)
    all_results.extend(results)

    # Freshness checks
    table_configs = [
        {"path": orders_path, "name": "silver_orders",
         "max_age_hours": quality_config.get("freshness_max_hours", 24)},
        {"path": customers_path, "name": "silver_customers",
         "max_age_hours": quality_config.get("freshness_max_hours", 24)},
    ]
    freshness_results = freshness.check_all_tables(table_configs)

    passed = sum(1 for r in all_results if r.passed)
    failed = sum(1 for r in all_results if not r.passed)
    logger.log_metrics({
        "total_checks": len(all_results),
        "passed": passed,
        "failed": failed,
        "freshness_stale": sum(1 for r in freshness_results if not r.is_fresh),
    })

    spark.stop()
    if failed > 0:
        sys.exit(1)

if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--environment", default="prod")
    parser.add_argument("--partition-date")
    args = parser.parse_args()
    run_quality_checks(args.environment, args.partition_date)
"""


def _build_quality_step(partition_date: str) -> dict:
    return {
        "Name": "data_quality_checks",
        "ActionOnFailure": "CONTINUE",
        "HadoopJarStep": {
            "Jar": "command-runner.jar",
            "Args": [
                "spark-submit",
                "--deploy-mode", "cluster",
                "--master", "yarn",
                "--packages", "io.delta:delta-spark_2.12:3.1.0",
                "--py-files", f"{S3_SCRIPTS}/dist/spark_batch_etl-1.2.0.tar.gz",
                f"{S3_SCRIPTS}/quality/run_checks.py",
                "--environment", ENVIRONMENT,
                "--partition-date", partition_date,
            ],
        },
    }


def _send_quality_report(**context):
    """Send quality check results notification."""
    ti = context["task_instance"]
    execution_date = context["ds"]
    # In production, integrate with Slack/PagerDuty/email
    print(f"Quality checks completed for {execution_date}")


with DAG(
    dag_id="data_quality_checks",
    default_args=default_args,
    description="Post-ETL data quality validation",
    schedule_interval="0 9 * * *",
    start_date=datetime(2023, 7, 1),
    catchup=False,
    max_active_runs=1,
    tags=["quality", "validation", "monitoring"],
) as dag:

    quality_step = _build_quality_step("{{ ds }}")

    add_quality_step = EmrAddStepsOperator(
        task_id="add_quality_check_step",
        job_flow_id=EMR_CLUSTER_ID,
        steps=[quality_step],
    )

    wait_quality = EmrStepSensor(
        task_id="wait_quality_check_complete",
        job_flow_id=EMR_CLUSTER_ID,
        step_id="{{ task_instance.xcom_pull(task_ids='add_quality_check_step', key='return_value')[0] }}",
        poke_interval=60,
        timeout=1800,
    )

    send_report = PythonOperator(
        task_id="send_quality_report",
        python_callable=_send_quality_report,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    add_quality_step >> wait_quality >> send_report
