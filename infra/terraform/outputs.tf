output "emr_cluster_id" {
  description = "EMR cluster ID"
  value       = aws_emr_cluster.spark_etl.id
}

output "emr_master_public_dns" {
  description = "EMR master node public DNS"
  value       = aws_emr_cluster.spark_etl.master_public_dns
}

output "s3_data_bucket_name" {
  description = "S3 data lake bucket name"
  value       = aws_s3_bucket.data_lake.id
}

output "s3_data_bucket_arn" {
  description = "S3 data lake bucket ARN"
  value       = aws_s3_bucket.data_lake.arn
}

output "s3_scripts_bucket_name" {
  description = "S3 scripts bucket name"
  value       = aws_s3_bucket.scripts.id
}

output "s3_logs_bucket_name" {
  description = "S3 logs bucket name"
  value       = aws_s3_bucket.emr_logs.id
}

output "glue_database_name" {
  description = "Glue catalog database name"
  value       = aws_glue_catalog_database.etl_database.name
}

output "emr_service_role_arn" {
  description = "EMR service IAM role ARN"
  value       = aws_iam_role.emr_service_role.arn
}

output "emr_ec2_role_arn" {
  description = "EMR EC2 instance profile role ARN"
  value       = aws_iam_role.emr_ec2_role.arn
}
