# Spark Batch Processing

[![Python 3.9+](https://img.shields.io/badge/python-3.9%2B-blue.svg)](https://www.python.org/downloads/)
[![PySpark 3.5](https://img.shields.io/badge/pyspark-3.5-orange.svg)](https://spark.apache.org/)
[![Delta Lake 3.1](https://img.shields.io/badge/delta--lake-3.1-00ADD8.svg)](https://delta.io/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

Production-grade PySpark batch ETL pipeline implementing a **medallion architecture** (bronze/silver/gold) with a data quality framework, running on AWS EMR with S3 and Glue Data Catalog.

## Architecture

```mermaid
flowchart TB
    subgraph Sources["Source Systems"]
        S1[Orders - JSON]
        S2[Customers - CSV]
        S3[Inventory - CSV]
    end

    subgraph Landing["S3 Landing Zone"]
        RAW[("raw/")]
    end

    subgraph Bronze["Bronze Layer"]
        B1[("bronze/orders")]
        B2[("bronze/customers")]
        B3[("bronze/inventory")]
    end

    subgraph Silver["Silver Layer"]
        SV1[("silver/orders")]
        SV2[("silver/customers")]
        SV3[("silver/inventory_snapshots")]
    end

    subgraph Gold["Gold Layer"]
        G1[("gold/daily_order_metrics")]
        G2[("gold/daily_customer_metrics")]
        G3[("gold/customer_360")]
    end

    subgraph Quality["Data Quality Framework"]
        Q1[Schema Validator]
        Q2[Data Quality Checks]
        Q3[Freshness Monitor]
        Q4[Anomaly Detector]
    end

    S1 & S2 & S3 --> RAW
    RAW -->|ingest_raw_data| B1 & B2 & B3
    B1 -->|transform_orders| SV1
    B2 -->|transform| SV2
    B3 -->|inventory_snapshot| SV3
    SV1 -->|aggregate_daily_metrics| G1 & G2
    SV1 & SV2 -->|customer_360| G3
    Q1 & Q2 & Q3 & Q4 -.->|validate| SV1 & SV2 & G1 & G3

    style Bronze fill:#cd7f32,color:#fff
    style Silver fill:#c0c0c0,color:#000
    style Gold fill:#ffd700,color:#000
    style Quality fill:#e8e8e8,stroke:#999
```

## Medallion Architecture

| Layer | Purpose | Format | Example |
|-------|---------|--------|---------|
| **Raw** | Landing zone for source data | JSON, CSV | `s3://bucket/raw/orders/dt=2024-01-15/` |
| **Bronze** | Schema-enforced ingestion with metadata | Delta Lake | Partitioned by `_ingestion_date` |
| **Silver** | Cleansed, deduplicated, business-typed | Delta Lake | Merge/upsert with versioning |
| **Gold** | Aggregated KPIs and dimensional models | Delta Lake | Daily metrics, Customer 360 |

## Project Structure

```
spark-batch-processing/
├── src/
│   ├── jobs/                    # ETL job entry points
│   │   ├── ingest_raw_data.py   # Raw -> Bronze ingestion
│   │   ├── transform_orders.py  # Bronze -> Silver transformation
│   │   ├── aggregate_daily_metrics.py  # Silver -> Gold aggregation
│   │   ├── customer_360.py      # Customer profile with RFM
│   │   └── inventory_snapshot.py # Daily inventory snapshots
│   ├── quality/                 # Data quality framework
│   │   ├── data_quality_checks.py  # Null, uniqueness, range checks
│   │   ├── schema_validator.py     # Schema conformance
│   │   ├── freshness_monitor.py    # Staleness detection
│   │   └── anomaly_detector.py     # Statistical anomaly detection
│   ├── schemas/                 # PySpark StructType definitions
│   │   ├── orders.py
│   │   ├── customers.py
│   │   └── inventory.py
│   └── utils/                   # Shared utilities
│       ├── spark_session.py     # SparkSession factory
│       ├── s3_utils.py          # S3 operations
│       ├── logging_utils.py     # Structured logging
│       └── config_loader.py     # YAML config loader
├── config/                      # Environment configs
│   ├── dev.yaml
│   ├── staging.yaml
│   └── prod.yaml
├── airflow/dags/                # Airflow DAGs
│   ├── daily_etl_dag.py
│   └── quality_check_dag.py
├── infra/terraform/             # AWS infrastructure
│   ├── main.tf
│   ├── emr.tf                   # EMR with auto-scaling
│   ├── s3.tf                    # S3 with lifecycle policies
│   ├── glue.tf                  # Glue catalog and crawlers
│   ├── variables.tf
│   └── outputs.tf
├── tests/
│   ├── conftest.py
│   ├── test_ingest.py
│   ├── test_transforms.py
│   ├── test_quality_checks.py
│   └── test_schema_validator.py
└── docs/
    ├── architecture.md
    └── data_lineage.md
```

## Quick Start

### Prerequisites

- Python 3.9+
- Java 11+ (for Spark)
- AWS CLI configured

### Installation

```bash
pip install -e ".[dev,quality]"
```

### Run Jobs Locally

```bash
# Ingest raw data
python src/jobs/ingest_raw_data.py \
    --tables orders customers inventory \
    --partition-date 2024-01-15 \
    --environment dev

# Transform orders
python src/jobs/transform_orders.py \
    --partition-date 2024-01-15 \
    --environment dev

# Aggregate metrics
python src/jobs/aggregate_daily_metrics.py \
    --metric-date 2024-01-15 \
    --environment dev
```

### Run Tests

```bash
pytest tests/ -v --cov=src
```

### Deploy Infrastructure

```bash
cd infra/terraform
terraform init
terraform plan -var="environment=prod" -var="vpc_id=vpc-xxx" -var="subnet_id=subnet-xxx"
terraform apply
```

## Data Quality

The pipeline includes a four-pillar quality framework:

- **Data Quality Checks**: Null thresholds, uniqueness constraints, value range validation, referential integrity
- **Schema Validation**: Column presence, type matching, nullability enforcement with auto-correction
- **Freshness Monitoring**: Table and partition age tracking with configurable SLA thresholds
- **Anomaly Detection**: Z-score based statistical detection and trend break analysis

Quality checks run automatically after each ETL cycle via the `data_quality_checks` Airflow DAG.

## Configuration

Environment-specific settings in `config/`:

| Setting | Dev | Staging | Prod |
|---------|-----|---------|------|
| Shuffle partitions | 8 | 200 | 400 |
| Executor memory | 2g | 4g | 8g |
| Max executors | 1 | 10 | 20 |
| Freshness SLA | 48h | 24h | 6h |
| Anomaly z-score | 3.0 | 3.0 | 2.5 |
