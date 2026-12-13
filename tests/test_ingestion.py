"""Unit tests for Bronze ingestion helpers (no Postgres, no network)."""

from __future__ import annotations

from datetime import UTC, date, datetime

import pyarrow as pa

from ingestion import bronze, control
from ingestion.extractors import files, postgres, weather


def test_split_location():
    assert files.split_location("landing/events/") == ("landing", "events/")


def test_new_keys_only_after_watermark_and_matching_pattern():
    keys = [
        "events/dt=2026-11-13/hour=10/events_20261113T1000_aa.jsonl",
        "events/dt=2026-11-13/hour=10/events_20261113T1015_bb.jsonl",
        "events/dt=2026-11-13/hour=11/events_20261113T1100_cc.jsonl",
        "events/dt=2026-11-13/hour=11/notes.txt",
    ]
    got = files.new_keys(keys, keys[0], "*.jsonl")
    assert got == [keys[1], keys[2]]
    assert files.new_keys(keys, None, "*.jsonl") == keys[:3]


def test_keys_sort_in_time_order_across_days():
    a = "events/dt=2026-11-13/hour=23/events_20261113T2345_zz.jsonl"
    b = "events/dt=2026-11-14/hour=00/events_20261114T0000_aa.jsonl"
    assert a < b


def test_parse_jsonl_keeps_raw_lines_even_if_broken():
    rows = files.parse_jsonl('{"a": 1}\nnot json\n\n', "k")
    assert [r["raw"] for r in rows] == ['{"a": 1}', "not json"]
    assert rows[1]["_line_no"] == 2


def test_parse_csv_all_strings_and_empty_as_null():
    rows = files.parse_csv("store_id,on_hand_qty\nDS001,5\nDS002,\n", "k")
    table = files.to_arrow(rows)
    assert table.schema.field("on_hand_qty").type == pa.string()
    assert table.column("on_hand_qty").to_pylist() == ["5", None]


def test_bronze_key_and_audit_columns():
    ts = datetime(2026, 11, 20, 5, 0, tzinfo=UTC)
    assert bronze.bronze_key("oltp/orders", "b1", 3, ts) == "oltp/orders/ingest_date=2026-11-20/b1_part0003.parquet"
    t = bronze.add_audit_columns(pa.table({"x": [1, 2]}), batch_id="b1", ingested_at=ts, source_system="test")
    assert t.column_names == ["x", "_batch_id", "_ingested_at", "_source_system", "_source_file"]
    assert t.column("_batch_id").to_pylist() == ["b1", "b1"]


def test_postgres_query_uses_watermark_only_when_present():
    assert "WHERE" not in postgres.build_query("oltp.orders", "updated_at", False)
    q = postgres.build_query("oltp.orders", "updated_at", True)
    assert "updated_at > %(since)s" in q and q.endswith("ORDER BY updated_at")


def test_weather_window():
    today = date(2026, 12, 13)
    assert weather.fetch_window(None, 2, 32, today) == (date(2026, 11, 11), today)
    assert weather.fetch_window("2026-12-12", 2, 32, today) == (date(2026, 12, 10), today)


def test_safe_batch_id():
    assert control.safe_batch_id("manual__2026-12-13T10:00:00+00:00") == "manual__2026-12-13T10_00_00_00_00"


def test_source_target_split():
    s = control.Source("x", "postgres", "oltp.orders", "incremental", "updated_at", "order_id", "parquet",
                       "bronze/oltp/orders", None, 10)
    assert (s.target_bucket, s.target_prefix) == ("bronze", "oltp/orders")
