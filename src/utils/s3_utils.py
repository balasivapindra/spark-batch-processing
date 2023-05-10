"""S3 utility functions for reading/writing data and managing paths."""

import boto3
from botocore.exceptions import ClientError
from datetime import datetime
from typing import Optional

from .logging_utils import get_logger

logger = get_logger(__name__)


class S3Client:
    """Wrapper around boto3 S3 client with common ETL operations."""

    def __init__(self, region: str = "us-east-1"):
        self._client = boto3.client("s3", region_name=region)
        self._resource = boto3.resource("s3", region_name=region)

    def path_exists(self, bucket: str, prefix: str) -> bool:
        """Check if an S3 path (prefix) has any objects."""
        try:
            response = self._client.list_objects_v2(
                Bucket=bucket, Prefix=prefix, MaxKeys=1
            )
            return response.get("KeyCount", 0) > 0
        except ClientError as e:
            logger.error("Failed to check S3 path s3://%s/%s: %s", bucket, prefix, e)
            raise

    def list_partitions(self, bucket: str, prefix: str) -> list[str]:
        """List partition directories under a given prefix."""
        try:
            response = self._client.list_objects_v2(
                Bucket=bucket, Prefix=prefix, Delimiter="/"
            )
            return [
                cp["Prefix"].rstrip("/").split("/")[-1]
                for cp in response.get("CommonPrefixes", [])
            ]
        except ClientError as e:
            logger.error("Failed to list partitions at s3://%s/%s: %s", bucket, prefix, e)
            raise

    def get_latest_partition(self, bucket: str, prefix: str) -> Optional[str]:
        """Return the latest date partition (assumes YYYY-MM-DD format)."""
        partitions = self.list_partitions(bucket, prefix)
        date_partitions = []
        for p in partitions:
            try:
                # Handle dt=YYYY-MM-DD or just YYYY-MM-DD
                date_str = p.split("=")[-1] if "=" in p else p
                date_partitions.append(
                    (datetime.strptime(date_str, "%Y-%m-%d"), p)
                )
            except ValueError:
                continue
        if not date_partitions:
            return None
        date_partitions.sort(key=lambda x: x[0], reverse=True)
        return date_partitions[0][1]

    def copy_with_prefix(
        self,
        source_bucket: str,
        source_prefix: str,
        dest_bucket: str,
        dest_prefix: str,
    ) -> int:
        """Copy all objects from one prefix to another. Returns count of copied objects."""
        paginator = self._client.get_paginator("list_objects_v2")
        copied = 0
        for page in paginator.paginate(Bucket=source_bucket, Prefix=source_prefix):
            for obj in page.get("Contents", []):
                source_key = obj["Key"]
                relative_key = source_key[len(source_prefix):]
                dest_key = f"{dest_prefix}{relative_key}"
                self._client.copy_object(
                    Bucket=dest_bucket,
                    Key=dest_key,
                    CopySource={"Bucket": source_bucket, "Key": source_key},
                )
                copied += 1
        logger.info("Copied %d objects from s3://%s/%s to s3://%s/%s",
                     copied, source_bucket, source_prefix, dest_bucket, dest_prefix)
        return copied

    def delete_prefix(self, bucket: str, prefix: str) -> int:
        """Delete all objects under a prefix. Returns count of deleted objects."""
        bucket_resource = self._resource.Bucket(bucket)
        objects = list(bucket_resource.objects.filter(Prefix=prefix))
        if not objects:
            return 0
        delete_keys = [{"Key": obj.key} for obj in objects]
        # S3 delete_objects supports max 1000 keys per request
        deleted = 0
        for i in range(0, len(delete_keys), 1000):
            batch = delete_keys[i : i + 1000]
            self._client.delete_objects(
                Bucket=bucket, Delete={"Objects": batch}
            )
            deleted += len(batch)
        logger.info("Deleted %d objects from s3://%s/%s", deleted, bucket, prefix)
        return deleted

    def generate_s3_path(
        self,
        bucket: str,
        layer: str,
        table: str,
        partition_date: Optional[str] = None,
    ) -> str:
        """Generate a standardized S3 path for the data lakehouse.

        Args:
            bucket: S3 bucket name.
            layer: Data layer (raw, bronze, silver, gold).
            table: Table name.
            partition_date: Optional partition date (YYYY-MM-DD).

        Returns:
            Full S3 path string.
        """
        path = f"s3a://{bucket}/{layer}/{table}"
        if partition_date:
            path = f"{path}/dt={partition_date}"
        return path
