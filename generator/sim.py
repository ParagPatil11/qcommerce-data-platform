"""Core simulation: advance the QuickBasket world through a time window.

`simulate_step` is pure: it takes the current world state plus a window and
returns everything that should be written (DB rows, landing files) and the
updated state. Writing is done by generator.sinks, so this module is easy to
unit-test without Postgres or object storage.

Time model
----------
* All timestamps are timezone-aware UTC.
* The business day is IST (UTC+05:30). The window is walked in 30-minute
  slices so IST midnight (18:30 UTC) and 06:00 IST always fall on a slice edge.
* Two clocks per status event:
    - event_ts:   when it happened -> drives the OLTP `orders.status` update
    - arrival_ts: when the event file lands -> drives the landing file bucket
  Late events have arrival_ts much later than event_ts. Anything not yet due at
  the window end is kept in `state.pending` for the next step.
"""

from __future__ import annotations

import csv
import io
import json
import random
import uuid
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta, timezone

from generator import config
from generator.config import MESS

IST = timezone(timedelta(hours=5, minutes=30))
SLICE = timedelta(minutes=30)
TERMINAL = {"DELIVERED", "CANCELLED"}
PAYMENT_METHODS = ["UPI", "UPI", "UPI", "CARD", "COD", "WALLET"]
PROMO_CODES = ["SAVE50", "FIRST10", "RAINY20", "WEEKEND15"]


@dataclass
class SimState:
    seed_ist_date: date
    stores: list[dict]
    products: dict[str, dict]                    # product_id -> row
    customers: dict[int, dict]                   # customer_id -> row
    riders_by_store: dict[str, list[str]]
    stock: dict[tuple[str, str], list[int]]      # (store_id, product_id) -> [on_hand, par_level]
    pending: list[dict] = field(default_factory=list)
    order_status: dict[str, str] = field(default_factory=dict)  # non-terminal orders only

    def popularity(self) -> tuple[list[str], list[float]]:
        """Zipf-like demand: a few products sell a lot, most sell little."""
        ids = sorted(self.products)
        rnd = random.Random(config.SEED)
        ranks = list(range(1, len(ids) + 1))
        rnd.shuffle(ranks)
        return ids, [1 / r ** 0.9 for r in ranks]

    @property
    def customers_by_city(self) -> dict[str, list[int]]:
        out: dict[str, list[int]] = {}
        for c in self.customers.values():
            if not c["is_deleted"]:
                out.setdefault(c["city"], []).append(c["customer_id"])
        return out


@dataclass
class StepResult:
    new_orders: list[dict] = field(default_factory=list)
    new_order_items: list[dict] = field(default_factory=list)
    order_updates: list[dict] = field(default_factory=list)   # status changes for orders created earlier
    customer_upserts: list[dict] = field(default_factory=list)
    product_updates: list[dict] = field(default_factory=list)
    files: dict[str, str] = field(default_factory=dict)       # landing key -> file content
    stats: dict[str, int] = field(default_factory=dict)


def ist_day_index(state: SimState, ts: datetime) -> int:
    return (ts.astimezone(IST).date() - state.seed_ist_date).days


def _iso(ts: datetime, rng: random.Random) -> str:
    """Serialise a timestamp, sometimes in IST instead of UTC (injected mess)."""
    if rng.random() < MESS.ist_timestamp_rate:
        return ts.astimezone(IST).isoformat(timespec="seconds")
    return ts.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _uid(rng: random.Random) -> str:
    return uuid.UUID(int=rng.getrandbits(128), version=4).hex


def _count(rng: random.Random, expected: float) -> int:
    """Cheap Poisson-like draw: Gaussian noise around the expectation."""
    return max(0, round(rng.gauss(expected, expected ** 0.5)))


# --------------------------------------------------------------------- daily ops
def _restock(state: SimState) -> None:
    for v in state.stock.values():
        v[0] = v[1]


def _inventory_files(state: SimState, snapshot_date: date, counted_at: datetime, rng: random.Random) -> dict[str, str]:
    files = {}
    for store in state.stores:
        buf = io.StringIO()
        w = csv.writer(buf)
        w.writerow(["store_id", "product_id", "snapshot_date", "on_hand_qty", "par_level", "counted_at"])
        for pid in state.products:
            on_hand, par = state.stock[(store["store_id"], pid)]
            row = [store["store_id"], pid, snapshot_date.isoformat(), on_hand, par, _iso(counted_at, rng)]
            w.writerow(row)
            if rng.random() < 0.005:   # scanner double-count -> duplicate line
                w.writerow(row)
        key = f"inventory/snapshot_date={snapshot_date.isoformat()}/{store['store_id']}.csv"
        files[key] = buf.getvalue()
    return files


def _day_open(state: SimState, ts: datetime, rng: random.Random, res: StepResult) -> None:
    """IST midnight: repricing, customer changes, new sign-ups."""
    for p in state.products.values():
        if rng.random() < MESS.price_change_rate:
            change = rng.choice([-1, 1]) * rng.uniform(0.05, 0.15)
            new_price = round(min(p["mrp"], max(p["mrp"] * 0.5, p["selling_price"] * (1 + change))), 2)
            if new_price != p["selling_price"]:
                p["selling_price"] = new_price
                p["updated_at"] = ts
                res.product_updates.append(dict(p))

    cities = list(config.CITIES)
    for c in list(state.customers.values()):
        if c["is_deleted"]:
            continue
        r = rng.random()
        if r < MESS.customer_soft_delete_rate:
            c["is_deleted"] = True
        elif r < MESS.customer_soft_delete_rate + MESS.customer_update_rate:
            c["email"] = f"user{c['customer_id']}.{rng.randint(1, 99)}@gmail.com"
            c["phone"] = f"+91{rng.choice('6789')}{rng.randint(100000000, 999999999)}"
        else:
            continue
        c["updated_at"] = ts + timedelta(minutes=rng.randint(1, 600))
        res.customer_upserts.append(dict(c))

    next_id = max(state.customers) + 1
    for i in range(rng.randint(10, 25)):
        signup = ts + timedelta(minutes=rng.randint(1, 1400))
        c = {
            "customer_id": next_id + i,
            "full_name": f"Customer {next_id + i}",
            "email": f"user{next_id + i}@gmail.com",
            "phone": f"+91{rng.choice('6789')}{rng.randint(100000000, 999999999)}",
            "city": rng.choice(cities),
            "signup_ts": signup,
            "is_deleted": False,
            "created_at": signup,
            "updated_at": signup,
        }
        state.customers[c["customer_id"]] = c
        res.customer_upserts.append(dict(c))


# ------------------------------------------------------------------------ orders
def _make_order(state: SimState, store: dict, ts: datetime, rain: bool, day_idx: int,
                city_customers: list[int], popularity: tuple[list[str], list[float]],
                rng: random.Random) -> tuple[dict, list[dict], list[dict]]:
    sid = store["store_id"]
    order_id = _uid(rng)[:20]
    rider_id = rng.choice(state.riders_by_store[sid])
    k = rng.choices([1, 2, 3, 4, 5, 6], weights=[15, 25, 25, 18, 10, 7])[0]
    ids, weights = popularity
    pids: list[str] = []
    while len(pids) < k:
        pid = rng.choices(ids, weights=weights)[0]
        if pid not in pids:
            pids.append(pid)

    items, amount = [], 0.0
    for line, pid in enumerate(pids, start=1):
        qty = rng.choices([1, 2, 3], weights=[70, 22, 8])[0]
        price = state.products[pid]["selling_price"]
        stock = state.stock[(sid, pid)]
        status = "fulfilled" if stock[0] >= qty else "out_of_stock"
        if status == "fulfilled":
            stock[0] -= qty
            amount += price * qty
        item = {
            "order_item_id": f"{order_id}-{line}",
            "order_id": order_id,
            "product_id": pid,
            "quantity": qty,
            "unit_price": price,
            "line_amount": round(price * qty, 2),
            "item_status": status,
            "created_at": ts,
            "updated_at": ts,
        }
        if rng.random() < MESS.negative_quantity_rate:
            item["quantity"] = -qty
        items.append(item)
        if rng.random() < MESS.duplicate_order_item_rate:   # app "double tap" bug
            items.append({**item, "order_item_id": f"{order_id}-{line}b"})

    all_oos = all(i["item_status"] == "out_of_stock" for i in items)
    cancelled = all_oos or rng.random() < config.CANCEL_RATE

    # lifecycle timings in minutes
    events = [("PLACED", ts, None)]
    if cancelled:
        events.append(("CANCELLED", ts + timedelta(minutes=rng.uniform(0.5, 3)), None))
    else:
        packed = ts + timedelta(minutes=rng.uniform(1.0, 2.0) + 0.4 * len(items))
        dispatched = packed + timedelta(minutes=rng.uniform(0.3, 1.5))
        travel = rng.uniform(3.0, 9.0) * (config.RAIN_DELAY_FACTOR if rain else 1.0)
        events += [("PACKED", packed, rider_id), ("DISPATCHED", dispatched, rider_id),
                   ("DELIVERED", dispatched + timedelta(minutes=travel), rider_id)]

    order = {
        "order_id": order_id,
        "customer_id": rng.choice(city_customers),
        "store_id": sid,
        "rider_id": None if cancelled else rider_id,
        "order_ts": ts,
        "status": "PLACED",
        "item_count": len(items),
        "order_amount": round(amount, 2),
        "payment_method": rng.choice(PAYMENT_METHODS),
        "cancel_reason": ("out_of_stock" if all_oos else "customer_cancelled") if cancelled else None,
        "created_at": ts,
        "updated_at": ts,
    }
    if day_idx >= MESS.drift_day:
        order["promo_code"] = rng.choice(PROMO_CODES) if rng.random() < MESS.promo_code_rate else None

    evs = []
    for status, ets, rid in events:
        arrival = ets + timedelta(seconds=rng.uniform(1, 90))
        if rng.random() < MESS.late_event_rate:
            arrival = ets + timedelta(hours=rng.uniform(1, MESS.late_event_max_hours))
        ev = {"event_id": _uid(rng), "order_id": order_id, "store_id": sid, "rider_id": rid,
              "status": status, "event_ts": ets, "arrival_ts": arrival, "app_version": rng.choice(["5.2.0", "5.3.1"]),
              "applied_db": False, "emitted": False}
        evs.append(ev)
        if rng.random() < MESS.duplicate_event_rate:   # at-least-once delivery -> same event_id again
            evs.append({**ev, "arrival_ts": arrival + timedelta(minutes=rng.uniform(0, 60)), "applied_db": True})
    return order, items, evs


def _serialise_event(ev: dict, state: SimState, rng: random.Random) -> dict:
    out = {
        "event_id": ev["event_id"],
        "order_id": ev["order_id"],
        "store_id": ev["store_id"],
        "rider_id": ev["rider_id"],
        "status": ev["status"],
        "event_ts": _iso(ev["event_ts"], rng),
        "app_version": ev["app_version"],
    }
    if rng.random() < MESS.bad_status_rate:
        out["status"] = {"DELIVERED": "DELIVERD", "DISPATCHED": "dispatched"}.get(out["status"], "UNKNOWN")
    if rng.random() < MESS.null_order_id_event_rate:
        out["order_id"] = None
    if ist_day_index(state, ev["arrival_ts"]) >= MESS.drift_day:   # schema drift: renamed field
        for old, new in MESS.drifted_event_fields.items():
            out[new] = out.pop(old)
    return out


def _flush_events(state: SimState, due: list[dict], rng: random.Random, res: StepResult) -> None:
    """Group due events into 15-minute arrival buckets -> one JSONL file each."""
    buckets: dict[datetime, list[dict]] = {}
    for ev in due:
        a = ev["arrival_ts"]
        b = a.replace(minute=a.minute - a.minute % config.EVENT_FILE_MINUTES, second=0, microsecond=0)
        buckets.setdefault(b, []).append(ev)
    for b, evs in sorted(buckets.items()):
        rng.shuffle(evs)   # file order != event order
        lines = "\n".join(json.dumps(_serialise_event(e, state, rng)) for e in evs) + "\n"
        key = f"events/dt={b:%Y-%m-%d}/hour={b:%H}/events_{b:%Y%m%dT%H%M}_{_uid(rng)[:6]}.jsonl"
        res.files[key] = lines


# -------------------------------------------------------------------------- step
def simulate_step(state: SimState, t0: datetime, t1: datetime, rain_mm: dict[tuple[str, date], float],
                  seed: int = config.SEED) -> StepResult:
    """Advance the world from t0 to t1 (UTC, aligned to 30 minutes)."""
    assert t0.tzinfo and t1.tzinfo and t1 > t0
    assert t0.minute % 30 == 0 and t1.minute % 30 == 0, "window must align to 30 minutes"
    rng = random.Random(f"{seed}-{t0.isoformat()}")
    res = StepResult()
    weight_sum = sum(config.HOURLY_DEMAND)
    created_now: set[str] = set()

    by_city = state.customers_by_city
    popularity = state.popularity()
    slice_start = t0
    while slice_start < t1:
        local = slice_start.astimezone(IST)
        if local.hour == 0 and local.minute == 0:
            close_day = local.date() - timedelta(days=1)
            if close_day >= state.seed_ist_date:
                res.files.update(_inventory_files(state, close_day, slice_start - timedelta(minutes=1), rng))
            _day_open(state, slice_start, rng, res)
            by_city = state.customers_by_city
        if local.hour == config.RESTOCK_HOUR_IST and local.minute == 0:
            _restock(state)

        day_idx = ist_day_index(state, slice_start)
        weekend = config.WEEKEND_MULTIPLIER if local.weekday() >= 5 else 1.0
        for store in state.stores:
            rain = rain_mm.get((store["city"], local.date()), 0.0) >= config.RAIN_MM_THRESHOLD
            expected = (config.BASE_ORDERS_PER_STORE_DAY * store["demand_factor"] * weekend
                        * (config.RAIN_MULTIPLIER if rain else 1.0)
                        * config.HOURLY_DEMAND[local.hour] / weight_sum / 2)
            for _ in range(_count(rng, expected)):
                ts = slice_start + timedelta(seconds=rng.uniform(0, SLICE.total_seconds()))
                order, items, evs = _make_order(state, store, ts, rain, day_idx,
                                                 by_city.get(store["city"]) or list(state.customers), popularity, rng)
                res.new_orders.append(order)
                res.new_order_items.extend(items)
                state.pending.extend(evs)
                state.order_status[order["order_id"]] = "PLACED"
                created_now.add(order["order_id"])
        slice_start += SLICE

    # ---- apply status changes that happened before t1 (OLTP view) ----------
    orders_by_id = {o["order_id"]: o for o in res.new_orders}
    for ev in sorted(state.pending, key=lambda e: e["event_ts"]):
        if ev["applied_db"] or ev["event_ts"] >= t1:
            continue
        ev["applied_db"] = True
        oid = ev["order_id"]
        if oid in orders_by_id:
            orders_by_id[oid]["status"] = ev["status"]
            orders_by_id[oid]["updated_at"] = ev["event_ts"]
        else:
            res.order_updates.append({"order_id": oid, "status": ev["status"], "updated_at": ev["event_ts"]})
        if ev["status"] in TERMINAL:
            state.order_status.pop(oid, None)
        else:
            state.order_status[oid] = ev["status"]

    # ---- emit event files for everything that has arrived before t1 ---------
    due = [e for e in state.pending if not e["emitted"] and e["arrival_ts"] < t1]
    for e in due:
        e["emitted"] = True
    _flush_events(state, due, rng, res)
    state.pending = [e for e in state.pending if not (e["applied_db"] and e["emitted"])]

    res.stats = {
        "orders": len(res.new_orders),
        "order_items": len(res.new_order_items),
        "order_updates": len(res.order_updates),
        "events_emitted": len(due),
        "events_pending": len(state.pending),
        "customer_upserts": len(res.customer_upserts),
        "product_updates": len(res.product_updates),
        "files": len(res.files),
    }
    return res
