"""S3-compatible lake operations and local control-state paths."""

from pathlib import Path
from urllib.parse import urlparse

from chicago_taxi.config import LAKE_BUCKET, S3_ACCESS_KEY, S3_ENDPOINT_URL, S3_SECRET_KEY


def s3_client():
    """Create a boto3 client for the configured S3-compatible endpoint."""
    import boto3

    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT_URL,
        aws_access_key_id=S3_ACCESS_KEY,
        aws_secret_access_key=S3_SECRET_KEY,
        region_name="us-east-1",
    )


def _bucket_key(uri: str) -> tuple[str, str]:
    parsed = urlparse(uri)
    if parsed.scheme not in {"s3", "s3a"} or not parsed.netloc:
        raise ValueError(f"Expected an s3:// or s3a:// URI, got {uri!r}")
    return parsed.netloc, parsed.path.lstrip("/")


def ensure_bucket() -> None:
    client = s3_client()
    try:
        client.head_bucket(Bucket=LAKE_BUCKET)
    except Exception as exc:
        code = getattr(exc, "response", {}).get("Error", {}).get("Code")
        if code not in {"404", "NoSuchBucket", "NotFound"}:
            raise
        client.create_bucket(Bucket=LAKE_BUCKET)


def put_bytes(uri: str, payload: bytes, content_type: str = "application/octet-stream") -> None:
    bucket, key = _bucket_key(uri)
    s3_client().put_object(Bucket=bucket, Key=key, Body=payload, ContentType=content_type)


def get_bytes(uri: str) -> bytes:
    bucket, key = _bucket_key(uri)
    response = s3_client().get_object(Bucket=bucket, Key=key)
    return response["Body"].read()


def get_json(uri: str) -> dict:
    import json

    return json.loads(get_bytes(uri))


def object_exists(uri: str) -> bool:
    bucket, key = _bucket_key(uri)
    try:
        s3_client().head_object(Bucket=bucket, Key=key)
        return True
    except Exception as exc:
        code = getattr(exc, "response", {}).get("Error", {}).get("Code")
        if code in {"404", "NoSuchKey", "NotFound"}:
            return False
        raise


def list_objects(uri_prefix: str) -> list[str]:
    bucket, prefix = _bucket_key(uri_prefix)
    client = s3_client()
    keys = []
    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        keys.extend(item["Key"] for item in page.get("Contents", []))
    return keys


def upload_file(local_path: Path, uri: str, content_type: str = "application/octet-stream") -> None:
    bucket, key = _bucket_key(uri)
    s3_client().upload_file(
        str(local_path), bucket, key, ExtraArgs={"ContentType": content_type}
    )


def download_prefix(uri_prefix: str, destination: Path) -> int:
    bucket, prefix = _bucket_key(uri_prefix)
    client = s3_client()
    destination.mkdir(parents=True, exist_ok=True)
    keys = list_objects(uri_prefix)
    for key in keys:
        relative = key[len(prefix):].lstrip("/")
        if not relative:
            continue
        local_path = destination / relative
        local_path.parent.mkdir(parents=True, exist_ok=True)
        client.download_file(bucket, key, str(local_path))
    return len(keys)


def delete_prefix(uri_prefix: str) -> None:
    bucket, prefix = _bucket_key(uri_prefix)
    client = s3_client()
    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        objects = [{"Key": item["Key"]} for item in page.get("Contents", [])]
        if objects:
            client.delete_objects(Bucket=bucket, Delete={"Objects": objects, "Quiet": True})


def publish_prefix(staged_uri: str, target_uri: str) -> None:
    """Replace one S3 prefix after staging has completed.

    S3-compatible object stores do not provide atomic directory renames. This
    helper copies the completed staging prefix to its stable partition and then
    removes staging; callers should treat a failed copy as a failed run.
    """
    staged_prefix_uri = staged_uri.rstrip("/") + "/"
    target_prefix_uri = target_uri.rstrip("/") + "/"
    source_bucket, source_prefix = _bucket_key(staged_prefix_uri)
    target_bucket, target_prefix = _bucket_key(target_prefix_uri)
    if source_bucket != target_bucket:
        raise ValueError("Staged and target prefixes must use the same bucket")
    keys = list_objects(staged_prefix_uri)
    if not keys:
        raise RuntimeError(f"No objects found under staged prefix {staged_uri}")
    # Keep the trailing slash so deleting the stable partition cannot also
    # match a sibling name such as partition.staging-<uuid>.
    delete_prefix(target_prefix_uri)
    client = s3_client()
    for source_key in keys:
        relative_key = source_key[len(source_prefix):].lstrip("/")
        target_key = f"{target_prefix}{relative_key}"
        client.copy_object(
            Bucket=target_bucket,
            Key=target_key,
            CopySource={"Bucket": source_bucket, "Key": source_key},
        )
    delete_prefix(staged_prefix_uri)
