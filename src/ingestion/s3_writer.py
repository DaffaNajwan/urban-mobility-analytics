import os
from functools import lru_cache

import boto3


@lru_cache(maxsize=1)
def get_s3_client():
    """Klien S3 tunggal yang dipakai ulang (boto3 client mahal dibuat)."""
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("AWS_ENDPOINT_URL", "http://localhost:9000"),
        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID", "minioadmin"),
        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY", "minioadmin"),
        region_name=os.environ.get("AWS_REGION", "us-east-1"),
    )


def write_bytes_to_s3(bucket: str, key: str, body: bytes) -> None:
    get_s3_client().put_object(Bucket=bucket, Key=key, Body=body)


def read_bytes_from_s3(bucket: str, key: str) -> bytes:
    obj = get_s3_client().get_object(Bucket=bucket, Key=key)
    return obj["Body"].read()


def build_raw_object_key(
    provider_id: str, feed_name: str, source_last_updated_iso: str
) -> str:
    return (
        f"raw/gbfs/provider={provider_id}/feed={feed_name}/"
        f"source_last_updated={source_last_updated_iso}/payload.json"
    )


def build_quarantine_object_key(
    provider_id: str, feed_name: str, requested_at_iso: str
) -> str:
    return (
        f"quarantine/gbfs/provider={provider_id}/feed={feed_name}/"
        f"requested_at={requested_at_iso}/payload.json"
    )
