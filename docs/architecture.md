# Architecture

## Overview

The Spark Batch Processing system implements a **medallion architecture** (bronze/silver/gold) for ETL data processing on AWS. Data flows from source systems through progressively refined layers, with quality checks at each stage.

## Data Flow

```
Source Systems (S3 Landing Zone)
    |
    v
[Bronze Layer] -- Raw data with ingestion metadata
    |              Format: Delta Lake
    |              Partitioned by: ingestion_date
    v
[Silver Layer] -- Cleansed, deduplicated, typed
    |              Format: Delta Lake
    |              Partitioned by: business keys (year/month)
    v
[Gold Layer]   -- Aggregated, business-ready
                   Format: Delta Lake
                   Partitioned by: metric_date
```

## Infrastructure

### Compute
- **AWS EMR** cluster with auto-scaling (2-20 nodes)
- Spark 3.5 with Delta Lake 3.1
- Dynamic allocation based on YARN memory utilization

### Storage
- **S3** data lake with lifecycle policies:
  - Raw: 30d -> Standard-IA, 90d expiration
  - Bronze/Silver: 60-90d -> Standard-IA, 365d -> Glacier
  - Gold: 180d -> Standard-IA (no expiration)
- KMS encryption at rest, versioning enabled

### Catalog
- **AWS Glue Data Catalog** as the Hive-compatible metastore
- Delta table crawlers run daily to sync metadata
- Tables registered: bronze_orders, silver_orders, gold_daily_metrics, gold_customer_360

### Orchestration
- **Apache Airflow** with two DAGs:
  - `daily_etl_pipeline` (06:00 UTC): ingestion, transformation, aggregation
  - `data_quality_checks` (09:00 UTC): post-ETL validation

## Jobs

| Job | Layer | Description |
|-----|-------|-------------|
| `ingest_raw_data` | Raw -> Bronze | Schema-enforced ingestion with metadata |
| `transform_orders` | Bronze -> Silver | Cleansing, dedup, enrichment with Delta merge |
| `aggregate_daily_metrics` | Silver -> Gold | Daily KPI aggregation |
| `customer_360` | Silver -> Gold | Unified customer profile with RFM segmentation |
| `inventory_snapshot` | Raw -> Silver | Daily point-in-time inventory state |

## Data Quality

Four-pillar quality framework:

1. **Data Quality Checks** - Null, uniqueness, range, referential integrity
2. **Schema Validation** - Column names, types, nullability conformance
3. **Freshness Monitoring** - Table/partition age tracking
4. **Anomaly Detection** - Statistical z-score and trend break detection

## Environments

| Environment | Cluster Size | Partitions | Freshness SLA |
|-------------|-------------|------------|---------------|
| dev | 1 executor, 2g | 8 | 48h |
| staging | 2-10 executors, 4g | 200 | 24h |
| prod | 4-20 executors, 8g | 400 | 6h |
