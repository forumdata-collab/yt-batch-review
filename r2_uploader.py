"""封裝現有 r2_snapshot 邏輯，提供 upload_file / upload_bytes 接口。"""
import os
import boto3
from botocore.config import Config
from config import R2_ENDPOINT, R2_ACCESS_KEY, R2_SECRET_KEY, R2_BUCKET, R2_PUBLIC_DOMAIN

_s3 = None


def _get_s3():
    global _s3
    if _s3 is None:
        _s3 = boto3.client(
            "s3",
            endpoint_url=R2_ENDPOINT,
            aws_access_key_id=R2_ACCESS_KEY,
            aws_secret_access_key=R2_SECRET_KEY,
            config=Config(signature_version="s3v4"),
        )
    return _s3


def upload_bytes(data: bytes, key: str, content_type: str = "image/jpeg") -> str:
    if not all([R2_ENDPOINT, R2_ACCESS_KEY, R2_SECRET_KEY]):
        raise RuntimeError("R2 credentials not configured")
    _get_s3().put_object(Bucket=R2_BUCKET, Key=key, Body=data, ContentType=content_type)
    if R2_PUBLIC_DOMAIN:
        return f"{R2_PUBLIC_DOMAIN}/{key}"
    return f"{R2_ENDPOINT}/{R2_BUCKET}/{key}"


def upload_file(local_path: str, key: str) -> str:
    with open(local_path, "rb") as f:
        data = f.read()
    ct = "image/jpeg"
    if local_path.endswith(".png"):
        ct = "image/png"
    elif local_path.endswith(".webp"):
        ct = "image/webp"
    return upload_bytes(data, key, ct)