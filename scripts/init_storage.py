"""Create the MinIO buckets (landing, bronze, silver, quarantine). Safe to rerun."""

import time

from common.settings import BUCKETS, get_settings
from common.storage import S3Store

for attempt in range(1, 31):
    try:
        S3Store(get_settings()).ensure_buckets()
        print(f"Buckets ready: {', '.join(BUCKETS)}")
        break
    except Exception as exc:  # MinIO may still be starting
        print(f"MinIO not ready yet ({exc.__class__.__name__}), retry {attempt}/30")
        time.sleep(2)
else:
    raise SystemExit("MinIO never became ready")
