"""Pure DataFrame -> DataFrame transformations (no I/O), unit-tested in tests/."""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

# Order of the lifecycle. Used to break ties when two statuses share a timestamp.
STATUS_RANK = {"PLACED": 1, "PACKED": 2, "DISPATCHED": 3, "DELIVERED": 4, "CANCELLED": 4}

EVENT_JSON_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("order_id", T.StringType()),
    T.StructField("store_id", T.StringType()),
    T.StructField("rider_id", T.StringType()),
    T.StructField("riderId", T.StringType()),      # renamed field after schema drift
    T.StructField("status", T.StringType()),
    T.StructField("event_ts", T.StringType()),     # parsed later by the contract (mixed offsets)
    T.StructField("app_version", T.StringType()),
])


def dedupe_latest(df: DataFrame, keys: list[str], order_by: list[str]) -> DataFrame:
    """Keep one row per key: the one with the greatest `order_by` values."""
    w = Window.partitionBy(*keys).orderBy(*[F.col(c).desc_nulls_last() for c in order_by])
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def parse_events(raw: DataFrame) -> DataFrame:
    """Bronze keeps each JSON line as a string; parse it here.

    A line that is not valid JSON gets every field NULL, so the contract's
    `required:event_id` rule sends it to quarantine instead of crashing the job.
    """
    parsed = raw.withColumn("_j", F.from_json("raw", EVENT_JSON_SCHEMA, {"mode": "PERMISSIVE"}))
    fields = [f.name for f in EVENT_JSON_SCHEMA.fields]
    return parsed.select(*[F.col(f"_j.{f}").alias(f) for f in fields],
                         *[c for c in raw.columns if c.startswith("_")], "raw")


def split_duplicate_lines(items: DataFrame) -> tuple[DataFrame, DataFrame]:
    """The app's "double tap" bug writes the same product twice into one order
    (second line id ends with 'b'). Keep the first line, quarantine the rest."""
    w = Window.partitionBy("order_id", "product_id").orderBy("order_item_id")
    ranked = items.withColumn("_rn", F.row_number().over(w))
    keep = ranked.where("_rn = 1").drop("_rn")
    dups = ranked.where("_rn > 1").drop("_rn").withColumn("rule_failed", F.lit("duplicate_order_line"))
    return keep, dups


def status_rank(col: str = "status"):
    expr = F.lit(0)
    for status, rank in STATUS_RANK.items():
        expr = F.when(F.col(col) == status, F.lit(rank)).otherwise(expr)
    return expr


def order_status_snapshot(events: DataFrame) -> DataFrame:
    """One row per order from its full event history.

    * current_status = latest by event_ts (status rank breaks ties), NOT by
      arrival order, so late and out-of-order events land in the right place.
    * one timestamp per lifecycle step (first occurrence) for SLA maths in Gold.
    """
    ev = events.withColumn("_rank", status_rank())
    agg = ev.groupBy("order_id").agg(
        F.max_by("status", F.struct("event_ts", "_rank")).alias("current_status"),
        F.max("event_ts").alias("last_event_ts"),
        F.first("store_id", ignorenulls=True).alias("store_id"),
        F.max("rider_id").alias("rider_id"),
        *[F.min(F.when(F.col("status") == s, F.col("event_ts"))).alias(f"{s.lower()}_ts") for s in STATUS_RANK],
        F.count("*").alias("event_count"),
    )
    minutes = (F.col("delivered_ts").cast("long") - F.col("placed_ts").cast("long")) / 60.0
    return (agg.withColumn("delivery_minutes", F.round(minutes, 2))
               .withColumn("is_complete", F.col("current_status").isin("DELIVERED", "CANCELLED"))
               .withColumn("has_gap", F.col("delivered_ts").isNotNull()
                           & (F.col("packed_ts").isNull() | F.col("dispatched_ts").isNull())))
