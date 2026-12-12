"""Connection settings, read from environment variables (see .env.example).

Defaults work from inside the Docker network; override them in .env when
running scripts from the Codespace terminal (use localhost instead).
"""

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    pg_dsn: str = os.getenv("QC_PG_DSN", "postgresql://qcommerce:qcommerce@postgres:5432/qcommerce")
    s3_endpoint: str = os.getenv("QC_S3_ENDPOINT", "http://minio:9000")
    s3_access_key: str = os.getenv("QC_S3_ACCESS_KEY", "minioadmin")
    s3_secret_key: str = os.getenv("QC_S3_SECRET_KEY", "minioadmin")
    landing_bucket: str = os.getenv("QC_LANDING_BUCKET", "landing")
    # "s3" writes to MinIO; "local" writes under QC_LOCAL_ROOT (tests, no Docker)
    storage_mode: str = os.getenv("QC_STORAGE_MODE", "s3")
    local_root: str = os.getenv("QC_LOCAL_ROOT", "./data")
    slack_webhook_url: str = os.getenv("QC_SLACK_WEBHOOK_URL", "")


BUCKETS = ["landing", "bronze", "silver", "quarantine"]


def get_settings() -> Settings:
    return Settings()
