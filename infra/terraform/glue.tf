# --- Glue Catalog Database ---

resource "aws_glue_catalog_database" "etl_database" {
  name = "${var.glue_database_name}_${var.environment}"

  description = "Data catalog for spark-batch-processing ${var.environment} environment"

  create_table_default_permission {
    permissions = ["ALL"]

    principal {
      data_lake_principal_identifier = "IAM_ALLOWED_PRINCIPALS"
    }
  }
}

# --- Glue Catalog Tables ---

resource "aws_glue_catalog_table" "bronze_orders" {
  name          = "bronze_orders"
  database_name = aws_glue_catalog_database.etl_database.name

  table_type = "EXTERNAL_TABLE"
  parameters = {
    "classification"  = "delta"
    "delta.table.path" = "s3://${aws_s3_bucket.data_lake.id}/bronze/orders"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.data_lake.id}/bronze/orders"
    input_format  = "org.apache.hadoop.hive.ql.io.SymlinkTextInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"

    ser_de_info {
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }

    columns {
      name = "order_id"
      type = "string"
    }
    columns {
      name = "customer_id"
      type = "string"
    }
    columns {
      name = "order_date"
      type = "timestamp"
    }
    columns {
      name = "status"
      type = "string"
    }
    columns {
      name = "total_amount"
      type = "double"
    }
    columns {
      name = "currency"
      type = "string"
    }
    columns {
      name = "_ingested_at"
      type = "timestamp"
    }
    columns {
      name = "_source_file"
      type = "string"
    }
  }

  partition_keys {
    name = "_ingestion_date"
    type = "date"
  }
}

resource "aws_glue_catalog_table" "silver_orders" {
  name          = "silver_orders"
  database_name = aws_glue_catalog_database.etl_database.name

  table_type = "EXTERNAL_TABLE"
  parameters = {
    "classification"  = "delta"
    "delta.table.path" = "s3://${aws_s3_bucket.data_lake.id}/silver/orders"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.data_lake.id}/silver/orders"
    input_format  = "org.apache.hadoop.hive.ql.io.SymlinkTextInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"

    ser_de_info {
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }

    columns {
      name = "order_id"
      type = "string"
    }
    columns {
      name = "customer_id"
      type = "string"
    }
    columns {
      name = "order_date"
      type = "timestamp"
    }
    columns {
      name = "order_year"
      type = "int"
    }
    columns {
      name = "order_month"
      type = "int"
    }
    columns {
      name = "status"
      type = "string"
    }
    columns {
      name = "total_amount"
      type = "double"
    }
    columns {
      name = "net_amount"
      type = "double"
    }
    columns {
      name = "item_count"
      type = "int"
    }
    columns {
      name = "shipping_country"
      type = "string"
    }
    columns {
      name = "is_international"
      type = "boolean"
    }
    columns {
      name = "_processed_at"
      type = "timestamp"
    }
  }

  partition_keys {
    name = "order_year"
    type = "int"
  }
  partition_keys {
    name = "order_month"
    type = "int"
  }
}

resource "aws_glue_catalog_table" "gold_daily_metrics" {
  name          = "gold_daily_order_metrics"
  database_name = aws_glue_catalog_database.etl_database.name

  table_type = "EXTERNAL_TABLE"
  parameters = {
    "classification"  = "delta"
    "delta.table.path" = "s3://${aws_s3_bucket.data_lake.id}/gold/daily_order_metrics"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.data_lake.id}/gold/daily_order_metrics"
    input_format  = "org.apache.hadoop.hive.ql.io.SymlinkTextInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"

    ser_de_info {
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }

    columns {
      name = "metric_date"
      type = "date"
    }
    columns {
      name = "currency"
      type = "string"
    }
    columns {
      name = "shipping_country"
      type = "string"
    }
    columns {
      name = "total_orders"
      type = "bigint"
    }
    columns {
      name = "total_revenue"
      type = "double"
    }
    columns {
      name = "avg_order_value"
      type = "double"
    }
    columns {
      name = "unique_customers"
      type = "bigint"
    }
    columns {
      name = "cancellation_rate"
      type = "double"
    }
  }

  partition_keys {
    name = "metric_date"
    type = "date"
  }
}

resource "aws_glue_catalog_table" "gold_customer_360" {
  name          = "gold_customer_360"
  database_name = aws_glue_catalog_database.etl_database.name

  table_type = "EXTERNAL_TABLE"
  parameters = {
    "classification"  = "delta"
    "delta.table.path" = "s3://${aws_s3_bucket.data_lake.id}/gold/customer_360"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.data_lake.id}/gold/customer_360"
    input_format  = "org.apache.hadoop.hive.ql.io.SymlinkTextInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"

    ser_de_info {
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }

    columns {
      name = "customer_id"
      type = "string"
    }
    columns {
      name = "full_name"
      type = "string"
    }
    columns {
      name = "email"
      type = "string"
    }
    columns {
      name = "lifetime_order_count"
      type = "int"
    }
    columns {
      name = "lifetime_order_value"
      type = "double"
    }
    columns {
      name = "rfm_segment"
      type = "string"
    }
    columns {
      name = "is_active"
      type = "boolean"
    }
    columns {
      name = "_processed_at"
      type = "timestamp"
    }
  }
}

# --- Glue Crawler ---

resource "aws_iam_role" "glue_crawler_role" {
  name = "${local.name_prefix}-glue-crawler-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action = "sts:AssumeRole"
      Effect = "Allow"
      Principal = {
        Service = "glue.amazonaws.com"
      }
    }]
  })
}

resource "aws_iam_role_policy_attachment" "glue_crawler_service" {
  role       = aws_iam_role.glue_crawler_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

resource "aws_iam_role_policy" "glue_crawler_s3" {
  name = "${local.name_prefix}-glue-s3-access"
  role = aws_iam_role.glue_crawler_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Action = [
        "s3:GetObject",
        "s3:ListBucket",
      ]
      Resource = [
        aws_s3_bucket.data_lake.arn,
        "${aws_s3_bucket.data_lake.arn}/*",
      ]
    }]
  })
}

resource "aws_glue_crawler" "delta_tables" {
  name          = "${local.name_prefix}-delta-crawler"
  role          = aws_iam_role.glue_crawler_role.arn
  database_name = aws_glue_catalog_database.etl_database.name
  schedule      = "cron(0 12 * * ? *)"

  delta_target {
    delta_tables = [
      "s3://${aws_s3_bucket.data_lake.id}/silver/orders",
      "s3://${aws_s3_bucket.data_lake.id}/silver/customers",
      "s3://${aws_s3_bucket.data_lake.id}/gold/daily_order_metrics",
      "s3://${aws_s3_bucket.data_lake.id}/gold/customer_360",
    ]
    write_manifest = true
  }

  configuration = jsonencode({
    Version = 1.0
    Grouping = {
      TableGroupingPolicy = "CombineCompatibleSchemas"
    }
  })
}
