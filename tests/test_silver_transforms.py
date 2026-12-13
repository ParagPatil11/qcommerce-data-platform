"""Unit tests for Silver logic on a plain local SparkSession (no Delta, no S3).

Skipped automatically when PySpark or Java is not available.
"""

from __future__ import annotations

import shutil

import pytest

pyspark = pytest.importorskip("pyspark")
if not shutil.which("java"):
    pytest.skip("Java not installed", allow_module_level=True)

from datetime import datetime  # noqa: E402

from pyspark.sql import Row  # noqa: E402

from spark_jobs import transforms  # noqa: E402
from spark_jobs.contracts import Contract, apply_contract, load_contract  # noqa: E402
from spark_jobs.session import build_local_spark  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    s = build_local_spark()
    s.sparkContext.setLogLevel("ERROR")
    yield s


def _event(eid, oid, status, ts, **extra):
    import json

    return Row(raw=json.dumps({"event_id": eid, "order_id": oid, "store_id": "DS001", "status": status,
                               "event_ts": ts, "app_version": "5.3.1", **extra}),
               _batch_id="b1", _ingested_at=datetime(2026, 11, 13, 12, 0), _source_system="t", _source_file="f")


def test_contract_rejects_and_flags(spark):
    c = Contract(
        table="t", bronze_path="x", primary_key=["id"], max_reject_pct=50,
        columns={"id": {"type": "int", "required": True},
                 "qty": {"type": "int"},
                 "status": {"type": "string", "normalize": "upper", "allowed_values": ["OK"]},
                 "phone": {"type": "string"}},
        value_maps={"status": {"OKK": "OK"}},
        rules=[{"name": "qty_positive", "expr": "qty > 0", "action": "reject"},
               {"name": "bad_phone", "expr": "phone LIKE '+91%'", "action": "flag"}],
    )
    df = spark.createDataFrame([
        ("1", "2", " ok ", "+9198"),     # valid (normalised)
        ("2", "3", "okk", "123"),        # valid after value map, phone flagged
        ("x", "1", "OK", "+91"),         # id is not an int -> bad_type
        (None, "-1", "nope", "+91"),     # three problems at once
    ], ["id", "qty", "status", "phone"])
    valid, rejected = apply_contract(df, c)
    v = {r["id"]: r for r in valid.collect()}
    assert set(v) == {1, 2}
    assert v[1]["status"] == "OK" and v[2]["status"] == "OK"
    assert v[2]["dq_flags"] == "bad_phone" and v[1]["dq_flags"] == ""
    reasons = sorted(r["rule_failed"] for r in rejected.collect())
    assert reasons == ["bad_type:id", "required:id,not_allowed:status,qty_positive"]


def test_events_contract_handles_drift_typos_and_timezones(spark):
    c = load_contract("order_events")
    raw = spark.createDataFrame([
        _event("e1", "o1", "PLACED", "2026-11-13T10:00:00Z", rider_id=None),
        _event("e2", "o1", "DELIVERD", "2026-11-13T15:40:00+05:30", riderId="R0001"),   # typo + IST + renamed
        _event("e3", None, "PACKED", "2026-11-13T10:02:00Z"),                            # null order_id
        Row(raw="{broken", _batch_id="b1", _ingested_at=datetime(2026, 11, 13, 12, 0), _source_system="t", _source_file="f"),
    ])
    valid, rejected = apply_contract(transforms.parse_events(raw), c)
    rows = {r["event_id"]: r for r in valid.withColumn("ts_utc", valid.event_ts.cast("string")).collect()}
    assert set(rows) == {"e1", "e2"}
    assert rows["e2"]["status"] == "DELIVERED"
    assert rows["e2"]["rider_id"] == "R0001"
    assert rows["e2"]["ts_utc"] == "2026-11-13 10:10:00"   # 15:40 IST = 10:10 UTC
    assert rejected.count() == 2


def test_split_duplicate_lines(spark):
    df = spark.createDataFrame([("o1-1", "o1", "P1"), ("o1-1b", "o1", "P1"), ("o1-2", "o1", "P2")],
                               ["order_item_id", "order_id", "product_id"])
    keep, dups = transforms.split_duplicate_lines(df)
    assert sorted(r[0] for r in keep.collect()) == ["o1-1", "o1-2"]
    assert [r["order_item_id"] for r in dups.collect()] == ["o1-1b"]


def test_dedupe_latest(spark):
    df = spark.createDataFrame([("a", 1, "old"), ("a", 2, "new"), ("b", 1, "only")], ["k", "v", "label"])
    got = {r["k"]: r["label"] for r in transforms.dedupe_latest(df, ["k"], ["v"]).collect()}
    assert got == {"a": "new", "b": "only"}


def test_status_snapshot_uses_event_time_not_arrival(spark):
    from datetime import datetime

    t = lambda m: datetime(2026, 11, 13, 10, m)  # noqa: E731
    events = spark.createDataFrame([
        ("o1", "DS001", None, "PLACED", t(0)),
        ("o1", "DS001", "R1", "DELIVERED", t(12)),   # arrived first (out of order) ...
        ("o1", "DS001", "R1", "PACKED", t(2)),       # ... these two arrived late
        ("o1", "DS001", "R1", "DISPATCHED", t(3)),
        ("o2", "DS002", None, "PLACED", t(5)),
        ("o2", "DS002", None, "CANCELLED", t(5)),    # same timestamp: rank decides
    ], ["order_id", "store_id", "rider_id", "status", "event_ts"])
    snap = {r["order_id"]: r for r in transforms.order_status_snapshot(events).collect()}
    assert snap["o1"]["current_status"] == "DELIVERED"
    assert snap["o1"]["delivery_minutes"] == 12.0
    assert snap["o1"]["is_complete"] and not snap["o1"]["has_gap"]
    assert snap["o2"]["current_status"] == "CANCELLED"


def test_all_contract_files_load():
    from spark_jobs.silver import JOBS

    for job in JOBS:
        if job.write != "derived":
            c = load_contract(job.name)
            assert c.primary_key and set(c.primary_key) <= set(c.columns)
