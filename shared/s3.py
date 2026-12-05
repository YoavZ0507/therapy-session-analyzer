"""SeaweedFS S3 client wrapper used by the API and worker containers."""

from __future__ import annotations

import json
import os
from typing import Any, BinaryIO

import boto3
from botocore.client import BaseClient
from botocore.exceptions import ClientError


class S3Storage:
    """Thin wrapper over boto3 for SeaweedFS S3 operations."""

    def __init__(
        self,
        endpoint_url: str | None = None,
        access_key: str | None = None,
        secret_key: str | None = None,
        bucket: str | None = None,
    ) -> None:
        self.endpoint_url = endpoint_url or os.getenv("S3_ENDPOINT_URL", "http://seaweedfs:8333")
        self.access_key = access_key or os.getenv("S3_ACCESS_KEY", "admin")
        self.secret_key = secret_key or os.getenv("S3_SECRET_KEY", "secret")
        self.bucket = bucket or os.getenv("S3_BUCKET", "therapy-sessions")
        self.client: BaseClient = boto3.client(
            "s3",
            endpoint_url=self.endpoint_url,
            aws_access_key_id=self.access_key,
            aws_secret_access_key=self.secret_key,
        )

    def ensure_bucket(self) -> None:
        """Create the configured bucket if it does not already exist."""
        try:
            self.client.head_bucket(Bucket=self.bucket)
        except ClientError:
            self.client.create_bucket(Bucket=self.bucket)

    def upload_file(self, local_path: str, key: str) -> str:
        """Upload a local file to S3 and return its object key."""
        self.ensure_bucket()
        self.client.upload_file(local_path, self.bucket, key)
        return key

    def upload_fileobj(self, file: BinaryIO, key: str) -> None:
        """Stream an open upload to S3."""
        self.ensure_bucket()
        self.client.upload_fileobj(file, self.bucket, key)

    def download_file(self, key: str, local_path: str) -> str:
        """Download an S3 object to local_path and return local_path."""
        self.client.download_file(self.bucket, key, local_path)
        return local_path

    def put_bytes(self, key: str, data: bytes, content_type: str = "application/octet-stream") -> str:
        """Upload raw bytes to S3 and return the object key."""
        self.ensure_bucket()
        self.client.put_object(Bucket=self.bucket, Key=key, Body=data, ContentType=content_type)
        return key

    def get_bytes(self, key: str) -> bytes:
        """Fetch raw bytes for an S3 object."""
        response = self.client.get_object(Bucket=self.bucket, Key=key)
        return response["Body"].read()

    def put_json(self, key: str, payload: Any) -> str:
        """Serialize payload as UTF-8 JSON and store it in S3."""
        raw = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
        return self.put_bytes(key, raw, content_type="application/json")

    def get_json(self, key: str) -> Any:
        """Download and parse a JSON object from S3."""
        return json.loads(self.get_bytes(key).decode("utf-8"))

    def delete_object(self, key: str) -> None:
        self.client.delete_object(Bucket=self.bucket, Key=key)
