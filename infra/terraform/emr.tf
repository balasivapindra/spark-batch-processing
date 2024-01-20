# --- IAM Roles ---

resource "aws_iam_role" "emr_service_role" {
  name = "${local.name_prefix}-emr-service-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action = "sts:AssumeRole"
      Effect = "Allow"
      Principal = {
        Service = "elasticmapreduce.amazonaws.com"
      }
    }]
  })
}

resource "aws_iam_role_policy_attachment" "emr_service_policy" {
  role       = aws_iam_role.emr_service_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonElasticMapReduceRole"
}

resource "aws_iam_role" "emr_ec2_role" {
  name = "${local.name_prefix}-emr-ec2-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action = "sts:AssumeRole"
      Effect = "Allow"
      Principal = {
        Service = "ec2.amazonaws.com"
      }
    }]
  })
}

resource "aws_iam_role_policy_attachment" "emr_ec2_policy" {
  role       = aws_iam_role.emr_ec2_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonElasticMapReduceforEC2Role"
}

resource "aws_iam_role_policy" "emr_ec2_s3_access" {
  name = "${local.name_prefix}-s3-access"
  role = aws_iam_role.emr_ec2_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:PutObject",
          "s3:DeleteObject",
          "s3:ListBucket",
        ]
        Resource = [
          aws_s3_bucket.data_lake.arn,
          "${aws_s3_bucket.data_lake.arn}/*",
          aws_s3_bucket.scripts.arn,
          "${aws_s3_bucket.scripts.arn}/*",
        ]
      },
      {
        Effect = "Allow"
        Action = [
          "glue:GetDatabase",
          "glue:GetTable",
          "glue:GetTables",
          "glue:CreateTable",
          "glue:UpdateTable",
          "glue:DeleteTable",
          "glue:GetPartitions",
          "glue:BatchCreatePartition",
          "glue:BatchDeletePartition",
        ]
        Resource = ["*"]
      },
    ]
  })
}

resource "aws_iam_instance_profile" "emr_ec2_profile" {
  name = "${local.name_prefix}-emr-ec2-profile"
  role = aws_iam_role.emr_ec2_role.name
}

resource "aws_iam_role" "emr_autoscaling_role" {
  name = "${local.name_prefix}-emr-autoscaling-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action = "sts:AssumeRole"
      Effect = "Allow"
      Principal = {
        Service = [
          "elasticmapreduce.amazonaws.com",
          "application-autoscaling.amazonaws.com",
        ]
      }
    }]
  })
}

resource "aws_iam_role_policy_attachment" "emr_autoscaling_policy" {
  role       = aws_iam_role.emr_autoscaling_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonElasticMapReduceforAutoScalingRole"
}

# --- Security Group ---

resource "aws_security_group" "emr_master" {
  name_prefix = "${local.name_prefix}-emr-master-"
  vpc_id      = var.vpc_id

  ingress {
    from_port   = 22
    to_port     = 22
    protocol    = "tcp"
    cidr_blocks = ["10.0.0.0/8"]
    description = "SSH from internal network"
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
    description = "Allow all outbound"
  }

  tags = {
    Name = "${local.name_prefix}-emr-master-sg"
  }

  lifecycle {
    create_before_destroy = true
  }
}

resource "aws_security_group" "emr_core" {
  name_prefix = "${local.name_prefix}-emr-core-"
  vpc_id      = var.vpc_id

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
    description = "Allow all outbound"
  }

  tags = {
    Name = "${local.name_prefix}-emr-core-sg"
  }

  lifecycle {
    create_before_destroy = true
  }
}

# --- EMR Cluster ---

resource "aws_emr_cluster" "spark_etl" {
  name          = "${local.name_prefix}-cluster"
  release_label = var.emr_release_label
  applications  = ["Spark", "Hive", "Livy", "JupyterEnterpriseGateway"]
  service_role  = aws_iam_role.emr_service_role.arn

  log_uri         = "s3://${aws_s3_bucket.emr_logs.id}/emr-logs/"
  autoscaling_role = aws_iam_role.emr_autoscaling_role.arn

  ec2_attributes {
    instance_profile                  = aws_iam_instance_profile.emr_ec2_profile.arn
    subnet_id                         = var.subnet_id
    emr_managed_master_security_group = aws_security_group.emr_master.id
    emr_managed_slave_security_group  = aws_security_group.emr_core.id
    key_name                          = var.emr_key_pair != "" ? var.emr_key_pair : null
  }

  master_instance_group {
    instance_type  = var.emr_master_instance_type
    instance_count = 1

    ebs_config {
      size                 = 64
      type                 = "gp3"
      volumes_per_instance = 1
    }
  }

  core_instance_group {
    instance_type  = var.emr_core_instance_type
    instance_count = var.emr_core_instance_count

    ebs_config {
      size                 = 128
      type                 = "gp3"
      volumes_per_instance = 2
    }

    autoscaling_policy = jsonencode({
      Constraints = {
        MinCapacity = var.emr_core_min_instances
        MaxCapacity = var.emr_core_max_instances
      }
      Rules = [
        {
          Name        = "ScaleOutOnYARNMemory"
          Description = "Scale out when YARN memory available < 15%"
          Action = {
            SimpleScalingPolicyConfiguration = {
              AdjustmentType = "CHANGE_IN_CAPACITY"
              ScalingAdjustment = 2
              CoolDown = 300
            }
          }
          Trigger = {
            CloudWatchAlarmDefinition = {
              ComparisonOperator = "LESS_THAN"
              EvaluationPeriods  = 1
              MetricName         = "YARNMemoryAvailablePercentage"
              Namespace          = "AWS/ElasticMapReduce"
              Period             = 300
              Statistic          = "AVERAGE"
              Threshold          = 15
              Unit               = "PERCENT"
            }
          }
        },
        {
          Name        = "ScaleInOnYARNMemory"
          Description = "Scale in when YARN memory available > 75%"
          Action = {
            SimpleScalingPolicyConfiguration = {
              AdjustmentType = "CHANGE_IN_CAPACITY"
              ScalingAdjustment = -1
              CoolDown = 600
            }
          }
          Trigger = {
            CloudWatchAlarmDefinition = {
              ComparisonOperator = "GREATER_THAN"
              EvaluationPeriods  = 2
              MetricName         = "YARNMemoryAvailablePercentage"
              Namespace          = "AWS/ElasticMapReduce"
              Period             = 300
              Statistic          = "AVERAGE"
              Threshold          = 75
              Unit               = "PERCENT"
            }
          }
        },
      ]
    })
  }

  configurations_json = jsonencode([
    {
      Classification = "spark-defaults"
      Properties = {
        "spark.sql.extensions"                           = "io.delta.sql.DeltaSparkSessionExtension"
        "spark.sql.catalog.spark_catalog"                = "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        "spark.serializer"                               = "org.apache.spark.serializer.KryoSerializer"
        "spark.sql.adaptive.enabled"                     = "true"
        "spark.sql.adaptive.coalescePartitions.enabled"  = "true"
        "spark.hadoop.fs.s3a.impl"                       = "org.apache.hadoop.fs.s3a.S3AFileSystem"
        "spark.sql.sources.partitionOverwriteMode"       = "dynamic"
        "spark.jars.packages"                            = "io.delta:delta-spark_2.12:3.1.0"
      }
    },
    {
      Classification = "spark-hive-site"
      Properties = {
        "hive.metastore.client.factory.class" = "com.amazonaws.glue.catalog.metastore.AWSGlueDataCatalogHiveClientFactory"
      }
    },
    {
      Classification = "hive-site"
      Properties = {
        "hive.metastore.client.factory.class" = "com.amazonaws.glue.catalog.metastore.AWSGlueDataCatalogHiveClientFactory"
      }
    },
  ])

  step_concurrency_level = 3

  tags = {
    Name = "${local.name_prefix}-cluster"
  }
}
