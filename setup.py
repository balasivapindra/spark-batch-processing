from setuptools import setup, find_packages

setup(
    name="spark-batch-processing",
    version="1.2.0",
    description="PySpark batch ETL pipeline with data quality framework on AWS EMR",
    author="Bala Sivapindra",
    author_email="bala@example.com",
    packages=find_packages(where="src"),
    package_dir={"": "src"},
    python_requires=">=3.9",
    install_requires=[
        "pyspark>=3.5.0",
        "delta-spark>=3.1.0",
        "boto3>=1.34.0",
        "pyyaml>=6.0",
        "pyarrow>=15.0.0",
    ],
    extras_require={
        "dev": [
            "pytest>=8.0.0",
            "pytest-cov>=5.0.0",
            "chispa>=0.9.0",
        ],
        "quality": [
            "great-expectations>=0.18.0",
            "pydeequ>=1.1.0",
        ],
    },
    entry_points={
        "console_scripts": [
            "ingest=jobs.ingest_raw_data:main",
            "transform-orders=jobs.transform_orders:main",
            "aggregate-metrics=jobs.aggregate_daily_metrics:main",
            "customer-360=jobs.customer_360:main",
            "inventory-snapshot=jobs.inventory_snapshot:main",
        ],
    },
)
