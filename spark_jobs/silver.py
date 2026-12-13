"""Bronze -> Silver jobs. One function per Silver table, one shared skeleton.

Skeleton for every table (see `run_table`):
  1. read Bronze rows newer than this table's Silver watermark
  2. table-specific prep (parse JSON, drop duplicate lines, ...)
  3. apply the data contract  -> valid / rejected
  4. circuit breaker: reject rate above the contract's max_reject_pct -> quarantine,
     log, fail WITHOUT touching Silver (bad upstream data must not leak further)
  5. dedupe + write to Delta (MERGE / SCD2 / insert-new), quarantine the rejects
  6. run_log + Silver watermark in one transaction

    python -m spark_jobs.silver                       # all tables, dependency order
    python -m spark_jobs.silver --group dims
    python -m spark_jobs.silver --tables orders order_items
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Callable
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException

from common.settings import get_settings
from ingestion import control
from ingestion.control import RunStats
from spark_jobs import transforms, writers
from spark_jobs.contracts import Contract, apply_contract, load_contract
from spark_jobs.session import build_spark, lake_uri

log = logging.getLogger("silver")


class DataQualityError(RuntimeError):
    """Raised when a batch breaks the contract's reject threshold."""


@dataclass
class TableJob:
    name: str
    group: str
    write: str                                   # upsert | scd2 | insert_new | derived
    newer_than: str | None = None                # column deciding which version wins
    prep: Callable[[DataFrame], tuple[DataFrame, DataFrame | None]] | None = None


def _no_prep(df: DataFrame) -> tuple[DataFrame, None]:
    return df, None


def _prep_events(df: DataFrame) -> tuple[DataFrame, None]:
    return transforms.parse_events(df), None


JOBS: list[TableJob] = [
    TableJob("dark_stores", "dims", "upsert", newer_than="updated_at"),
    TableJob("riders", "dims", "upsert", newer_than="updated_at"),
    TableJob("customers", "dims", "upsert", newer_than="updated_at"),
    TableJob("products", "dims", "scd2"),
    TableJob("orders", "facts", "upsert", newer_than="updated_at"),
    TableJob("order_items", "facts", "upsert", newer_than="updated_at"),
    TableJob("inventory_daily", "facts", "upsert", newer_than="_ingested_at"),
    TableJob("weather_hourly", "facts", "upsert", newer_than="extracted_at"),
    TableJob("order_events", "events", "insert_new", prep=_prep_events),
    TableJob("order_status_current", "events", "derived"),
]
GROUPS = ["dims", "facts", "events"]


def _max_ts_string(df: DataFrame, col: str) -> str:
    """Max timestamp as an ISO string formatted by Spark in UTC. (Collecting it as a Python
    datetime would silently shift it into the machine's local time zone.)"""
    return df.agg(F.date_format(F.max(col), "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX")).first()[0]


# ------------------------------------------------------------------------------- read
def read_bronze(spark: SparkSession, c: Contract, watermark: str | None) -> DataFrame | None:
    path = lake_uri("bronze", c.bronze_path)
    try:
        df = spark.read.option("mergeSchema", "true").parquet(path)
    except AnalysisException as exc:
        if "PATH_NOT_FOUND" in str(exc) or "Path does not exist" in str(exc):
            return None
        raise
    if watermark:
        # partition pruning first (cheap), then the exact filter
        df = df.where(F.col("ingest_date") >= F.to_date(F.lit(watermark[:10]))) \
               .where(F.col("_ingested_at") > F.to_timestamp(F.lit(watermark)))
    return df.drop("ingest_date")


# -------------------------------------------------------------------------- per table
def run_table(spark: SparkSession, job: TableJob, batch_id: str, conn, dag_id: str | None = None) -> dict:
    if job.write == "derived":
        return build_order_status_current(spark, batch_id, conn, dag_id)

    c = load_contract(job.name)
    wm = control.get_layer_watermark(conn, "silver", job.name)
    run_id = control.start_run(conn, batch_id=batch_id, source_name=job.name, layer="silver",
                               dag_id=dag_id, task_id=f"silver_{job.name}")
    try:
        stats = _process(spark, job, c, wm, batch_id)
    except Exception as exc:
        control.fail_run(conn, run_id, exc)
        if isinstance(exc, DataQualityError):
            control.log_alert(conn, severity="critical", message=str(exc), dag_id=dag_id,
                              task_id=f"silver_{job.name}", batch_id=batch_id)
        raise
    control.finish_layer_run(conn, run_id, stats, layer="silver", table=job.name)
    log.info("silver.%s %s", job.name, {"read": stats.rows_read, "written": stats.rows_written,
                                         "quarantined": stats.rows_quarantined, **stats.details})
    return {"table": job.name, "read": stats.rows_read, "written": stats.rows_written,
            "quarantined": stats.rows_quarantined}


def _process(spark: SparkSession, job: TableJob, c: Contract, wm: str | None, batch_id: str) -> RunStats:
    stats = RunStats(watermark_from=wm, watermark_to=wm)
    bronze = read_bronze(spark, c, wm)
    if bronze is None:
        return stats
    bronze = bronze.cache()
    stats.rows_read = bronze.count()
    if stats.rows_read == 0:
        bronze.unpersist()
        return stats
    stats.watermark_to = _max_ts_string(bronze, "_ingested_at")

    prepped, _ = (job.prep or _no_prep)(bronze)
    valid, rejected = apply_contract(prepped, c)
    if job.name == "order_items":
        valid, dup_lines = transforms.split_duplicate_lines(valid)
        rejected = rejected.unionByName(dup_lines, allowMissingColumns=True)

    rejected = rejected.withColumn("_quarantined_batch_id", F.lit(batch_id)).cache()
    n_rejected = rejected.count()
    reject_pct = 100.0 * n_rejected / stats.rows_read
    qpath = lake_uri("quarantine", f"{job.name}/batch_id={batch_id}")
    stats.rows_quarantined = writers.write_quarantine(rejected, qpath)
    stats.details = {"reject_pct": round(reject_pct, 3),
                     "reject_reasons": {r["rule_failed"]: r["n"] for r in
                                        rejected.groupBy("rule_failed").agg(F.count("*").alias("n")).collect()}}
    if reject_pct > c.max_reject_pct:
        raise DataQualityError(f"silver.{job.name}: {reject_pct:.2f}% rows rejected "
                               f"(limit {c.max_reject_pct}%) in batch {batch_id}; Silver not updated. "
                               f"Reasons: {stats.details['reject_reasons']}")

    path = lake_uri("silver", job.name)
    if job.write == "scd2":
        latest = transforms.dedupe_latest(valid, c.primary_key, ["updated_at", "_ingested_at"])
        stats.details |= writers.scd2_merge(spark, latest, path, c.primary_key[0], c.scd2_tracked_columns)
        stats.rows_written = latest.count()
    elif job.write == "insert_new":
        deduped = valid.dropDuplicates(c.primary_key)
        stats.details["duplicates_dropped"] = valid.count() - deduped.count()
        writers.insert_new(spark, deduped, path, c.primary_key)
        stats.rows_written = deduped.count()
    else:
        order = [job.newer_than, "_ingested_at"] if job.newer_than != "_ingested_at" else ["_ingested_at"]
        latest = transforms.dedupe_latest(valid, c.primary_key, order)
        writers.upsert(spark, latest, path, c.primary_key, newer_than=job.newer_than)
        stats.rows_written = latest.count()
    bronze.unpersist()
    rejected.unpersist()
    return stats


def build_order_status_current(spark: SparkSession, batch_id: str, conn, dag_id: str | None) -> dict:
    """Recompute status for every order that received an event since the last run,
    from that order's FULL event history (so a late event fixes an old order)."""
    from delta.tables import DeltaTable

    events_path, target = lake_uri("silver", "order_events"), lake_uri("silver", "order_status_current")
    wm = control.get_layer_watermark(conn, "silver", "order_status_current")
    run_id = control.start_run(conn, batch_id=batch_id, source_name="order_status_current", layer="silver",
                               dag_id=dag_id, task_id="silver_order_status_current")
    stats = RunStats(watermark_from=wm, watermark_to=wm)
    try:
        if DeltaTable.isDeltaTable(spark, events_path):
            events = spark.read.format("delta").load(events_path)
            new = events if wm is None else events.where(F.col("_ingested_at") > F.to_timestamp(F.lit(wm)))
            touched = new.select("order_id").distinct()
            stats.rows_read = touched.count()
            if stats.rows_read:
                stats.watermark_to = _max_ts_string(new, "_ingested_at")
                snapshot = (transforms.order_status_snapshot(events.join(touched, "order_id"))
                            .withColumn("_rebuilt_at", F.current_timestamp()))   # lets Gold pick up late fixes
                writers.upsert(spark, snapshot, target, ["order_id"])
                stats.rows_written = stats.rows_read
    except Exception as exc:
        control.fail_run(conn, run_id, exc)
        raise
    control.finish_layer_run(conn, run_id, stats, layer="silver", table="order_status_current")
    return {"table": "order_status_current", "read": stats.rows_read, "written": stats.rows_written,
            "quarantined": 0}


def run(tables: list[str] | None = None, groups: list[str] | None = None, batch_id: str | None = None,
        dag_id: str | None = None, spark: SparkSession | None = None) -> list[dict]:
    jobs = [j for j in JOBS if (not tables or j.name in tables) and (not groups or j.group in groups)]
    batch_id = batch_id or control.new_batch_id()
    settings = get_settings()
    spark = spark or build_spark("qc-silver", settings)
    results = []
    with control.connect(settings.pg_dsn) as conn:
        for job in jobs:
            results.append(run_table(spark, job, batch_id, conn, dag_id))
    return results


def main(argv: list[str]) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    p = argparse.ArgumentParser(prog="python -m spark_jobs.silver")
    p.add_argument("--tables", nargs="*")
    p.add_argument("--group", choices=GROUPS, action="append")
    p.add_argument("--batch-id")
    a = p.parse_args(argv)
    for r in run(a.tables, a.group, a.batch_id):
        print(r)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
