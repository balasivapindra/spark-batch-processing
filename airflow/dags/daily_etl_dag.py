"""Daily ETL pipeline DAG for the Spark batch processing system.

Orchestrates the full medallion architecture pipeline:
raw -> bronze (ingest) -> silver (transform) -> gold (aggregate)

Schedule: Daily at 06:00 UTC
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.amazon.aws.operators.emr import (
    EmrAddStepsOperator,
    EmrCreateJobFlowOperator,
    EmrTerminateJobFlowOperator,
)
from airflow.providers.amazon.aws.sensors.emr import EmrStepSensor
from airflow.operators.python import PythonOperator, BranchPythonOperator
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
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(hours=2),
}


def _build_spark_submit_step(step_name: str, script: str, args: list[str]) -> dict:
    """Build an EMR step configuration for spark-submit."""
    return {
        "Name": step_name,
        "ActionOnFailure": "CONTINUE",
        "HadoopJarStep": {
            "Jar": "command-runner.jar",
            "Args": [
                "spark-submit",
                "--deploy-mode", "cluster",
                "--master", "yarn",
                "--conf", "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension",
                "--conf", "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog",
                "--packages", "io.delta:delta-spark_2.12:3.1.0",
                "--py-files", f"{S3_SCRIPTS}/dist/spark_batch_etl-1.2.0.tar.gz",
                f"{S3_SCRIPTS}/{script}",
                *args,
            ],
        },
    }


def _check_source_data(**context):
    """Check if source data has arrived for today's partition."""
    import boto3
    execution_date = context["ds"]
    s3 = boto3.client("s3")
    tables = ["orders", "customers", "inventory"]
    missing = []
    for table in tables:
        prefix = f"raw/{table}/dt={execution_date}/"
        response = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix=prefix, MaxKeys=1)
        if response.get("KeyCount", 0) == 0:
            missing.append(table)
    if missing:
        raise ValueError(f"Missing source data for tables: {missing}")
    return True


with DAG(
    dag_id="daily_etl_pipeline",
    default_args=default_args,
    description="Daily batch ETL: raw -> bronze -> silver -> gold",
    schedule_interval="0 6 * * *",
    start_date=datetime(2023, 5, 1),
    catchup=False,
    max_active_runs=1,
    tags=["etl", "batch", "daily", "medallion"],
) as dag:

    check_source = PythonOperator(
        task_id="check_source_data",
        python_callable=_check_source_data,
    )

    # --- Ingest: raw -> bronze ---
    ingest_step = _build_spark_submit_step(
        "ingest_raw_data",
        "jobs/ingest_raw_data.py",
        [
            "--tables", "orders", "customers", "inventory",
            "--partition-date", "{{ ds }}",
            "--environment", ENVIRONMENT,
        ],
    )

    add_ingest_step = EmrAddStepsOperator(
        task_id="add_ingest_step",
        job_flow_id=EMR_CLUSTER_ID,
        steps=[ingest_step],
    )

    wait_ingest = EmrStepSensor(
        task_id="wait_ingest_complete",
        job_flow_id=EMR_CLUSTER_ID,
        step_id="{{ task_instance.xcom_pull(task_ids='add_ingest_step', key='return_value')[0] }}",
        poke_interval=60,
        timeout=3600,
    )

    # --- Transform: bronze -> silver ---
    transform_orders_step = _build_spark_submit_step(
        "transform_orders",
        "jobs/transform_orders.py",
        [
            "--partition-date", "{{ ds }}",
            "--environment", ENVIRONMENT,
        ],
    )

    add_transform_step = EmrAddStepsOperator(
        task_id="add_transform_orders_step",
        job_flow_id=EMR_CLUSTER_ID,
        steps=[transform_orders_step],
    )

    wait_transform = EmrStepSensor(
        task_id="wait_transform_complete",
        job_flow_id=EMR_CLUSTER_ID,
        step_id="{{ task_instance.xcom_pull(task_ids='add_transform_orders_step', key='return_value')[0] }}",
        poke_interval=60,
        timeout=3600,
    )

    # --- Aggregate: silver -> gold ---
    aggregate_step = _build_spark_submit_step(
        "aggregate_daily_metrics",
        "jobs/aggregate_daily_metrics.py",
        [
            "--metric-date", "{{ ds }}",
            "--environment", ENVIRONMENT,
        ],
    )

    add_aggregate_step = EmrAddStepsOperator(
        task_id="add_aggregate_step",
        job_flow_id=EMR_CLUSTER_ID,
        steps=[aggregate_step],
    )

    wait_aggregate = EmrStepSensor(
        task_id="wait_aggregate_complete",
        job_flow_id=EMR_CLUSTER_ID,
        step_id="{{ task_instance.xcom_pull(task_ids='add_aggregate_step', key='return_value')[0] }}",
        poke_interval=60,
        timeout=3600,
    )

    # --- Customer 360: silver -> gold ---
    customer_360_step = _build_spark_submit_step(
        "customer_360",
        "jobs/customer_360.py",
        [
            "--reference-date", "{{ ds }}",
            "--environment", ENVIRONMENT,
        ],
    )

    add_customer_360_step = EmrAddStepsOperator(
        task_id="add_customer_360_step",
        job_flow_id=EMR_CLUSTER_ID,
        steps=[customer_360_step],
    )

    wait_customer_360 = EmrStepSensor(
        task_id="wait_customer_360_complete",
        job_flow_id=EMR_CLUSTER_ID,
        step_id="{{ task_instance.xcom_pull(task_ids='add_customer_360_step', key='return_value')[0] }}",
        poke_interval=60,
        timeout=3600,
    )

    # --- Inventory snapshot ---
    inventory_step = _build_spark_submit_step(
        "inventory_snapshot",
        "jobs/inventory_snapshot.py",
        [
            "--snapshot-date", "{{ ds }}",
            "--environment", ENVIRONMENT,
        ],
    )

    add_inventory_step = EmrAddStepsOperator(
        task_id="add_inventory_step",
        job_flow_id=EMR_CLUSTER_ID,
        steps=[inventory_step],
    )

    wait_inventory = EmrStepSensor(
        task_id="wait_inventory_complete",
        job_flow_id=EMR_CLUSTER_ID,
        step_id="{{ task_instance.xcom_pull(task_ids='add_inventory_step', key='return_value')[0] }}",
        poke_interval=60,
        timeout=3600,
    )

    # Task dependencies
    check_source >> add_ingest_step >> wait_ingest
    wait_ingest >> add_transform_step >> wait_transform
    wait_ingest >> add_inventory_step >> wait_inventory
    wait_transform >> add_aggregate_step >> wait_aggregate
    wait_transform >> add_customer_360_step >> wait_customer_360
