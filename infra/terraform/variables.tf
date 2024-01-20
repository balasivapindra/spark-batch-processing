variable "aws_region" {
  description = "AWS region for all resources"
  type        = string
  default     = "us-east-1"
}

variable "environment" {
  description = "Deployment environment (dev, staging, prod)"
  type        = string
  default     = "dev"

  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "Environment must be dev, staging, or prod."
  }
}

variable "emr_release_label" {
  description = "EMR release version"
  type        = string
  default     = "emr-7.0.0"
}

variable "emr_master_instance_type" {
  description = "EC2 instance type for EMR master node"
  type        = string
  default     = "m5.xlarge"
}

variable "emr_core_instance_type" {
  description = "EC2 instance type for EMR core nodes"
  type        = string
  default     = "m5.2xlarge"
}

variable "emr_core_instance_count" {
  description = "Number of EMR core instances"
  type        = number
  default     = 2
}

variable "emr_core_min_instances" {
  description = "Minimum number of core instances for auto-scaling"
  type        = number
  default     = 2
}

variable "emr_core_max_instances" {
  description = "Maximum number of core instances for auto-scaling"
  type        = number
  default     = 10
}

variable "emr_task_instance_type" {
  description = "EC2 instance type for EMR task nodes"
  type        = string
  default     = "m5.2xlarge"
}

variable "emr_task_min_instances" {
  description = "Minimum number of task instances"
  type        = number
  default     = 0
}

variable "emr_task_max_instances" {
  description = "Maximum number of task instances for auto-scaling"
  type        = number
  default     = 20
}

variable "emr_key_pair" {
  description = "EC2 key pair for SSH access to EMR nodes"
  type        = string
  default     = ""
}

variable "vpc_id" {
  description = "VPC ID for EMR cluster"
  type        = string
}

variable "subnet_id" {
  description = "Subnet ID for EMR cluster"
  type        = string
}

variable "s3_data_retention_days" {
  description = "S3 lifecycle policy: days before transitioning to Glacier"
  type        = number
  default     = 365
}

variable "s3_raw_expiration_days" {
  description = "Days before raw data is expired"
  type        = number
  default     = 90
}

variable "glue_database_name" {
  description = "Glue catalog database name"
  type        = string
  default     = "spark_etl"
}
