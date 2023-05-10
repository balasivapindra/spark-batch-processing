"""Spark session factory with environment-aware configuration."""

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip


def get_spark_session(
    app_name: str = "spark-batch-etl",
    environment: str = "dev",
    enable_delta: bool = True,
    enable_hive: bool = True,
    extra_config: dict | None = None,
) -> SparkSession:
    """Create or retrieve a configured SparkSession.

    Args:
        app_name: Application name for Spark UI.
        environment: Target environment (dev, staging, prod).
        enable_delta: Whether to configure Delta Lake support.
        enable_hive: Whether to enable Hive metastore integration.
        extra_config: Additional Spark configuration key-value pairs.

    Returns:
        Configured SparkSession instance.
    """
    builder = SparkSession.builder.appName(f"{app_name}-{environment}")

    # Core settings
    config = {
        "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
        "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.sql.shuffle.partitions": "200",
        "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
        "spark.sql.parquet.mergeSchema": "false",
        "spark.sql.sources.partitionOverwriteMode": "dynamic",
        "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "spark.hadoop.fs.s3a.aws.credentials.provider": (
            "com.amazonaws.auth.DefaultAWSCredentialsProviderChain"
        ),
    }

    # Environment-specific tuning
    if environment == "prod":
        config.update({
            "spark.sql.shuffle.partitions": "400",
            "spark.executor.memory": "8g",
            "spark.executor.cores": "4",
            "spark.dynamicAllocation.enabled": "true",
            "spark.dynamicAllocation.minExecutors": "2",
            "spark.dynamicAllocation.maxExecutors": "20",
        })
    elif environment == "staging":
        config.update({
            "spark.sql.shuffle.partitions": "200",
            "spark.executor.memory": "4g",
            "spark.executor.cores": "2",
        })
    else:
        config.update({
            "spark.sql.shuffle.partitions": "8",
            "spark.executor.memory": "2g",
            "spark.executor.cores": "1",
            "spark.driver.memory": "2g",
        })

    if extra_config:
        config.update(extra_config)

    for key, value in config.items():
        builder = builder.config(key, value)

    if enable_hive:
        builder = builder.enableHiveSupport()

    if enable_delta:
        spark = configure_spark_with_delta_pip(builder).getOrCreate()
    else:
        spark = builder.getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    return spark
