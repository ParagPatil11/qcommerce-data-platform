"""Delta table housekeeping: compact small files, then remove files no longer referenced.

Many small MERGE batches leave many small Parquet files; OPTIMIZE rewrites them into
fewer larger ones (faster reads). VACUUM deletes files older than the retention window
that no table version needs any more (time travel works only inside that window).
"""

from __future__ import annotations

import logging
import sys

from spark_jobs.session import build_spark, lake_uri
from spark_jobs.silver import JOBS

log = logging.getLogger("maintenance")
RETENTION_HOURS = 168   # keep 7 days of time travel


def run(retention_hours: int = RETENTION_HOURS) -> list[dict]:
    from delta.tables import DeltaTable

    spark = build_spark("qc-maintenance")
    results = []
    for job in JOBS:
        path = lake_uri("silver", job.name)
        if not DeltaTable.isDeltaTable(spark, path):
            continue
        table = DeltaTable.forPath(spark, path)
        compacted = table.optimize().executeCompaction().collect()[0]["metrics"]["numFilesRemoved"]
        table.vacuum(retention_hours)
        results.append({"table": job.name, "files_compacted": compacted})
        log.info("maintained %s", results[-1])
    spark.stop()
    return results


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    for r in run():
        print(r)
    sys.exit(0)
