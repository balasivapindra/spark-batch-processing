# Data Lineage

## Table Lineage

### Bronze Layer

| Table | Source | Format | Partition Key | Refresh |
|-------|--------|--------|---------------|---------|
| `bronze.orders` | S3 `raw/orders/` | JSON -> Delta | `_ingestion_date` | Daily append |
| `bronze.customers` | S3 `raw/customers/` | CSV -> Delta | `_ingestion_date` | Daily append |
| `bronze.inventory` | S3 `raw/inventory/` | CSV -> Delta | `_ingestion_date` | Daily append |

### Silver Layer

| Table | Source | Transformation | Partition Key | Refresh |
|-------|--------|---------------|---------------|---------|
| `silver.orders` | `bronze.orders` | Cleanse, dedup, enrich, Delta merge | `order_year`, `order_month` | Daily upsert |
| `silver.customers` | `bronze.customers` | Cleanse, type cast | - | Daily overwrite |
| `silver.inventory_snapshots` | `raw/inventory/` | Cleanse, enrich, alert classification | `snapshot_date` | Daily upsert |

### Gold Layer

| Table | Source(s) | Transformation | Partition Key | Refresh |
|-------|-----------|---------------|---------------|---------|
| `gold.daily_order_metrics` | `silver.orders` | Aggregate by date/currency/country | `metric_date` | Daily upsert |
| `gold.daily_customer_metrics` | `silver.orders` | Aggregate by date | `metric_date` | Daily upsert |
| `gold.customer_360` | `silver.orders`, `silver.customers` | Join, RFM scoring | - | Daily overwrite |

## Column Lineage

### silver.orders

| Column | Source Column | Transformation |
|--------|-------------|----------------|
| `order_id` | `bronze.orders.order_id` | Pass-through |
| `customer_id` | `bronze.orders.customer_id` | Pass-through |
| `order_date` | `bronze.orders.order_date` | Cast string -> timestamp |
| `order_year` | `bronze.orders.order_date` | `year(to_timestamp(order_date))` |
| `order_month` | `bronze.orders.order_date` | `month(to_timestamp(order_date))` |
| `status` | `bronze.orders.status` | `UPPER(TRIM(status))` |
| `total_amount` | `bronze.orders.total_amount` | Cast string -> double, filter >= 0 |
| `currency` | `bronze.orders.currency` | `COALESCE(UPPER(TRIM(currency)), 'USD')` |
| `item_count` | `bronze.orders.items` | `SIZE(FROM_JSON(items))` |
| `total_discount` | `bronze.orders.items` | `AGGREGATE(items, SUM(discount))` |
| `net_amount` | `total_amount`, `total_discount` | `total_amount - total_discount` |
| `is_international` | `bronze.orders.shipping_country` | `shipping_country != 'US'` |

### gold.customer_360

| Column | Source | Transformation |
|--------|--------|----------------|
| `customer_id` | `silver.customers` | Pass-through |
| `full_name` | `silver.customers.first_name`, `last_name` | `CONCAT_WS(' ', first_name, last_name)` |
| `lifetime_order_count` | `silver.orders` | `COUNT(order_id) GROUP BY customer_id` |
| `lifetime_order_value` | `silver.orders` | `SUM(net_amount) GROUP BY customer_id` |
| `avg_order_value` | `silver.orders` | `AVG(net_amount) GROUP BY customer_id` |
| `rfm_segment` | Derived | Z-score based RFM (recency, frequency, monetary) |
| `days_since_last_order` | `silver.orders.order_date` | `DATEDIFF(reference_date, MAX(order_date))` |

## Data Flow Dependencies

```
raw/orders (JSON)
    |
    +-- [ingest_raw_data] --> bronze.orders
            |
            +-- [transform_orders] --> silver.orders
                    |
                    +-- [aggregate_daily_metrics] --> gold.daily_order_metrics
                    |                              --> gold.daily_customer_metrics
                    |
                    +-- [customer_360] --> gold.customer_360
                            |
                            +-- silver.customers <-- [ingest_raw_data] <-- raw/customers (CSV)

raw/inventory (CSV)
    |
    +-- [inventory_snapshot] --> silver.inventory_snapshots
```

## Quality Checkpoints

Quality checks run at each layer transition:

1. **Bronze entry**: Schema enforcement, null primary keys, row count > 0
2. **Silver entry**: Uniqueness on business keys, range validation, referential integrity
3. **Gold entry**: Freshness SLA, anomaly detection on aggregated metrics
