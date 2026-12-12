"""Unit tests for the data generator (pure logic, no Postgres or MinIO needed)."""

from __future__ import annotations

import csv
import io
import json
from datetime import date, datetime, timedelta

import pytest

from common.storage import LocalStore
from generator import reference
from generator.config import MESS
from generator.sim import IST, SimState, simulate_step

ORDER = {"PLACED": 0, "PACKED": 1, "DISPATCHED": 2, "DELIVERED": 3, "CANCELLED": 1}


def make_state(today: date = date(2026, 12, 13)) -> tuple[SimState, datetime]:
    start = reference.sim_start_for(today)
    ref = reference.build_all(start)
    riders: dict[str, list[str]] = {}
    for r in ref["riders"]:
        riders.setdefault(r["store_id"], []).append(r["rider_id"])
    state = SimState(
        seed_ist_date=start.astimezone(IST).date(),
        stores=ref["dark_stores"],
        products={p["product_id"]: p for p in ref["products"]},
        customers={c["customer_id"]: c for c in ref["customers"]},
        riders_by_store=riders,
        stock={(r["store_id"], r["product_id"]): [r["on_hand"], r["par_level"]] for r in ref["stock"]},
    )
    return state, start


@pytest.fixture(scope="module")
def five_days():
    state, t = make_state()
    results = []
    for _ in range(5):
        results.append(simulate_step(state, t, t + timedelta(days=1), {}))
        t += timedelta(days=1)
    return state, results


def events_of(res) -> list[dict]:
    return [json.loads(line) for k, v in res.files.items() if k.startswith("events/") for line in v.splitlines()]


def test_seed_starts_at_ist_midnight():
    start = reference.sim_start_for(date(2026, 12, 13))
    local = start.astimezone(IST)
    assert (local.hour, local.minute) == (0, 0)
    assert local.date() == date(2026, 11, 13)


def test_reference_data_is_deterministic():
    start = reference.sim_start_for(date(2026, 12, 13))
    a, b = reference.build_all(start), reference.build_all(start)
    assert a["products"] == b["products"]
    assert a["customers"][:50] == b["customers"][:50]
    assert len({p["product_id"] for p in a["products"]}) == len(a["products"])


def test_step_is_deterministic():
    s1, t = make_state()
    s2, _ = make_state()
    r1 = simulate_step(s1, t, t + timedelta(hours=12), {})
    r2 = simulate_step(s2, t, t + timedelta(hours=12), {})
    assert r1.new_orders == r2.new_orders
    assert r1.files.keys() == r2.files.keys()


def test_window_must_align():
    state, t = make_state()
    with pytest.raises(AssertionError):
        simulate_step(state, t + timedelta(minutes=10), t + timedelta(hours=1), {})


def test_volume_is_realistic(five_days):
    _, results = five_days
    per_day = [len(r.new_orders) for r in results]
    assert all(1500 < n < 3500 for n in per_day), per_day


def test_lifecycle_order_and_sla_spread(five_days):
    _, results = five_days
    by_order: dict[str, dict[str, datetime]] = {}
    for res in results:
        for e in events_of(res):
            if e["order_id"] and e["status"] in ORDER:
                ts = datetime.fromisoformat(e["event_ts"].replace("Z", "+00:00"))
                by_order.setdefault(e["order_id"], {})[e["status"]] = ts
    delivered = [s for s in by_order.values() if {"PLACED", "PACKED", "DISPATCHED", "DELIVERED"} <= s.keys()]
    assert delivered
    for s in delivered:
        assert s["PLACED"] < s["PACKED"] < s["DISPATCHED"] < s["DELIVERED"]
    minutes = [(s["DELIVERED"] - s["PLACED"]).total_seconds() / 60 for s in delivered]
    breach = sum(m > 10 for m in minutes) / len(minutes)
    assert 0.05 < breach < 0.6, breach   # some, not all, orders miss the 10-minute promise


def test_timestamps_mix_utc_and_ist(five_days):
    _, results = five_days
    stamps = [e["event_ts"] for e in events_of(results[0])]
    assert any(s.endswith("Z") for s in stamps)
    assert any(s.endswith("+05:30") for s in stamps)


def test_duplicates_and_bad_values_injected(five_days):
    _, results = five_days
    events = [e for r in results for e in events_of(r)]
    ids = [e["event_id"] for e in events]
    dup_rate = 1 - len(set(ids)) / len(ids)
    assert 0.005 < dup_rate < 0.05, dup_rate
    assert any(e["order_id"] is None for e in events)
    assert any(e["status"] not in ORDER for e in events)
    items = [i for r in results for i in r.new_order_items]
    assert any(i["quantity"] <= 0 for i in items)
    assert any(i["order_item_id"].endswith("b") for i in items)


def test_schema_drift_after_drift_day(five_days):
    state, results = five_days
    assert all("promo_code" not in o for o in results[0].new_orders)
    assert all("promo_code" in o for o in results[MESS.drift_day].new_orders)
    early = events_of(results[0])
    late = events_of(results[MESS.drift_day + 1])
    assert all("rider_id" in e and "riderId" not in e for e in early)
    assert all("riderId" in e and "rider_id" not in e for e in late)


def test_pending_events_are_not_applied_early():
    state, t = make_state()
    t1 = t + timedelta(hours=20)
    res = simulate_step(state, t, t1, {})
    for o in res.new_orders:
        assert o["updated_at"] < t1
    assert all(not e["applied_db"] or not e["emitted"] for e in state.pending)
    assert all(e["event_ts"] >= t1 or e["arrival_ts"] >= t1 for e in state.pending)


def test_late_events_land_in_later_steps(five_days):
    _, results = five_days
    later = results[1]
    late = [e for e in events_of(later)
            if datetime.fromisoformat(e["event_ts"].replace("Z", "+00:00")).astimezone(IST).date()
            < date(2026, 11, 14)]
    assert late, "expected some day-1 events to arrive during day 2"


def test_stockouts_happen_and_restock(five_days):
    _, results = five_days
    items = [i for r in results for i in r.new_order_items]
    oos = sum(i["item_status"] == "out_of_stock" for i in items) / len(items)
    assert 0.01 < oos < 0.30, oos


def test_inventory_snapshot_files(five_days):
    state, results = five_days
    files = {k: v for k, v in results[1].files.items() if k.startswith("inventory/")}
    assert len(files) == len(state.stores)
    rows = list(csv.DictReader(io.StringIO(next(iter(files.values())))))
    assert rows[0].keys() >= {"store_id", "product_id", "snapshot_date", "on_hand_qty", "par_level"}
    assert len(rows) >= len(state.products)


def test_price_changes_and_new_customers(five_days):
    _, results = five_days
    assert sum(len(r.product_updates) for r in results) > 0
    assert sum(len(r.customer_upserts) for r in results) > 0


def test_local_store_roundtrip(tmp_path):
    store = LocalStore(str(tmp_path))
    store.put_text("landing", "events/dt=2026-11-13/a.jsonl", '{"x": 1}\n')
    store.put_text("landing", "inventory/b.csv", "a,b\n")
    assert store.list_keys("landing", "events/") == ["events/dt=2026-11-13/a.jsonl"]
    assert store.get_text("landing", "inventory/b.csv") == "a,b\n"
