"""Tiny object-storage wrapper: MinIO (S3 API) in Docker, local folder in tests."""

from __future__ import annotations

from pathlib import Path
from typing import Protocol

from common.settings import BUCKETS, Settings, get_settings


class ObjectStore(Protocol):
    def put_bytes(self, bucket: str, key: str, data: bytes) -> None: ...
    def put_text(self, bucket: str, key: str, text: str) -> None: ...
    def list_keys(self, bucket: str, prefix: str = "") -> list[str]: ...
    def get_text(self, bucket: str, key: str) -> str: ...


class LocalStore:
    def __init__(self, root: str):
        self.root = Path(root)

    def put_bytes(self, bucket: str, key: str, data: bytes) -> None:
        path = self.root / bucket / key
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)

    def put_text(self, bucket: str, key: str, text: str) -> None:
        self.put_bytes(bucket, key, text.encode("utf-8"))

    def list_keys(self, bucket: str, prefix: str = "") -> list[str]:
        base = self.root / bucket
        if not base.exists():
            return []
        keys = (p.relative_to(base).as_posix() for p in base.rglob("*") if p.is_file())
        return sorted(k for k in keys if k.startswith(prefix))

    def get_text(self, bucket: str, key: str) -> str:
        return (self.root / bucket / key).read_text(encoding="utf-8")


class S3Store:
    def __init__(self, s: Settings):
        import boto3
        from botocore.config import Config

        self.client = boto3.client(
            "s3",
            endpoint_url=s.s3_endpoint,
            aws_access_key_id=s.s3_access_key,
            aws_secret_access_key=s.s3_secret_key,
            region_name="us-east-1",
            config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 5}),
        )

    def put_bytes(self, bucket: str, key: str, data: bytes) -> None:
        self.client.put_object(Bucket=bucket, Key=key, Body=data)

    def put_text(self, bucket: str, key: str, text: str) -> None:
        self.put_bytes(bucket, key, text.encode("utf-8"))

    def list_keys(self, bucket: str, prefix: str = "") -> list[str]:
        keys: list[str] = []
        for page in self.client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
            keys += [o["Key"] for o in page.get("Contents", [])]
        return sorted(keys)

    def get_text(self, bucket: str, key: str) -> str:
        return self.client.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")

    def ensure_buckets(self, names: list[str] = BUCKETS) -> None:
        existing = {b["Name"] for b in self.client.list_buckets().get("Buckets", [])}
        for name in names:
            if name not in existing:
                self.client.create_bucket(Bucket=name)


def get_store(s: Settings | None = None) -> ObjectStore:
    s = s or get_settings()
    return LocalStore(s.local_root) if s.storage_mode == "local" else S3Store(s)
