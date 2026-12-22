"""Optional checksummed S3-compatible durable-object adapter.

It is disabled unless EDGEVAULT_OBJECT_BACKEND=s3.  The adapter intentionally
uses an explicit endpoint and path-style addressing so it works with MinIO and
other S3-compatible stores as well as AWS S3.
"""

import asyncio
import hashlib
import os

import boto3
from botocore.config import Config


class ObjectStoreError(RuntimeError):
    pass


class S3ObjectStore:
    def __init__(self):
        self.bucket = os.environ["EDGEVAULT_S3_BUCKET"]
        self.client = boto3.client(
            "s3",
            endpoint_url=os.getenv("EDGEVAULT_S3_ENDPOINT"),
            region_name=os.getenv("AWS_REGION", "us-east-1"),
            config=Config(
                connect_timeout=3, read_timeout=10, retries={"total_max_attempts": 3}, s3={"addressing_style": "path"}
            ),
        )

    async def put(self, key: str, payload: bytes, checksum: str) -> None:
        if hashlib.sha256(payload).hexdigest() != checksum:
            raise ObjectStoreError("refusing to persist payload with incorrect checksum")
        try:
            await asyncio.to_thread(
                self.client.put_object,
                Bucket=self.bucket,
                Key=key,
                Body=payload,
                Metadata={"sha256": checksum},
                ServerSideEncryption="AES256",
            )
        except Exception as error:
            raise ObjectStoreError(f"S3 put failed: {error}") from error

    async def get(self, key: str, expected_checksum: str) -> bytes:
        try:
            response = await asyncio.to_thread(self.client.get_object, Bucket=self.bucket, Key=key)
            try:
                if response["ContentLength"] > int(os.getenv("EDGEVAULT_MAX_UPLOAD_BYTES", "67108864")):
                    raise ObjectStoreError("object exceeds limit")
                payload = await asyncio.to_thread(response["Body"].read)
            finally:
                response["Body"].close()
        except Exception as error:
            raise ObjectStoreError(f"S3 get failed: {error}") from error
        if hashlib.sha256(payload).hexdigest() != expected_checksum:
            raise ObjectStoreError("S3 object checksum does not match immutable metadata")
        return payload


def configured_store() -> S3ObjectStore | None:
    if os.getenv("EDGEVAULT_OBJECT_BACKEND", "edge") != "s3":
        return None
    if not os.getenv("EDGEVAULT_S3_BUCKET"):
        raise ObjectStoreError("EDGEVAULT_S3_BUCKET is required when S3 storage is enabled")
    return S3ObjectStore()
