"""Postgres persistence for the generator: seed, load state, save a step."""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

import psycopg
from psycopg.types.json import Jsonb

from generator.sim import IST, SimState, StepResult

SQL_DIR = Path(__file__).resolve().parent.parent / "sql" / "init"

ORDER_COLS = ["order_id", "customer_id", "store_id", "rider_id", "order_ts", "status", "item_count",
              "order_amount", "payment_method", "cancel_reason", "created_at", "updated_at"]
ITEM_COLS = ["order_item_id", "order_id", "product_id", "quantity", "unit_price", "line_amount",
             "item_status", "created_at", "updated_at"]
CUSTOMER_COLS = ["customer_id", "full_name", "email", "phone", "city", "signup_ts", "is_deleted",
                 "created_at", "updated_at"]
STORE_COLS = ["store_id", "store_name", "city", "area", "latitude", "longitude", "opened_date", "status",
              "created_at", "updated_at"]
PRODUCT_COLS = ["product_id", "product_name", "category", "brand", "mrp", "selling_price", "is_active",
                "created_at", "updated_at"]
RIDER_COLS = ["rider_id", "full_name", "store_id", "vehicle_type", "joined_date", "is_active",
              "created_at", "updated_at"]


def connect(dsn: str) -> psycopg.Connection:
    # autocommit: every `with conn.transaction()` block below is a real, committed transaction
    return psycopg.connect(dsn, autocommit=True)


def init_schema(conn: psycopg.Connection) -> None:
    """Run the same DDL Docker runs on first start (skips CREATE DATABASE airflow)."""
    for f in sorted(SQL_DIR.glob("*.sql")):
        if f.name.startswith("00_"):
            continue
        conn.execute(f.read_text())
    conn.commit()


def _copy(cur: psycopg.Cursor, table: str, cols: list[str], rows: list[dict]) -> None:
    if not rows:
        return
    with cur.copy(f"COPY {table} ({', '.join(cols)}) FROM STDIN") as cp:
        for r in rows:
            cp.write_row([r.get(c) for c in cols])


def is_seeded(conn: psycopg.Connection) -> bool:
    return conn.execute("SELECT count(*) FROM sim.clock").fetchone()[0] > 0


def seed(conn: psycopg.Connection, ref: dict[str, list[dict]], start: datetime) -> None:
    with conn.transaction(), conn.cursor() as cur:
        for t in ["oltp.order_items", "oltp.orders", "oltp.riders", "oltp.customers", "oltp.products",
                  "oltp.dark_stores", "sim.stock", "sim.store_profile", "sim.pending_events", "sim.clock",
                  "sim.step_log"]:
            cur.execute(f"TRUNCATE {t}")
        cur.execute("ALTER TABLE oltp.orders DROP COLUMN IF EXISTS promo_code")
        _copy(cur, "oltp.dark_stores", STORE_COLS, ref["dark_stores"])
        _copy(cur, "oltp.products", PRODUCT_COLS, ref["products"])
        _copy(cur, "oltp.customers", CUSTOMER_COLS, ref["customers"])
        _copy(cur, "oltp.riders", RIDER_COLS, ref["riders"])
        _copy(cur, "sim.store_profile", ["store_id", "demand_factor"], ref["dark_stores"])
        _copy(cur, "sim.stock", ["store_id", "product_id", "on_hand", "par_level"], ref["stock"])
        cur.execute("INSERT INTO sim.clock (seed_ts, sim_ts) VALUES (%s, %s)", (start, start))


def _rows(conn: psycopg.Connection, sql: str) -> list[dict]:
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        return cur.execute(sql).fetchall()


def load_state(conn: psycopg.Connection) -> tuple[SimState, datetime]:
    seed_ts, sim_ts = conn.execute("SELECT seed_ts, sim_ts FROM sim.clock").fetchone()
    stores = _rows(conn, """SELECT s.store_id, s.city, p.demand_factor::float AS demand_factor
                            FROM oltp.dark_stores s JOIN sim.store_profile p USING (store_id)
                            ORDER BY s.store_id""")
    products = {r["product_id"]: r for r in _rows(
        conn, "SELECT product_id, mrp::float AS mrp, selling_price::float AS selling_price, updated_at FROM oltp.products")}
    customers = {r["customer_id"]: r for r in _rows(conn, f"SELECT {', '.join(CUSTOMER_COLS)} FROM oltp.customers")}
    riders: dict[str, list[str]] = {}
    for r in _rows(conn, "SELECT store_id, rider_id FROM oltp.riders WHERE is_active ORDER BY rider_id"):
        riders.setdefault(r["store_id"], []).append(r["rider_id"])
    stock = {(r["store_id"], r["product_id"]): [r["on_hand"], r["par_level"]]
             for r in _rows(conn, "SELECT * FROM sim.stock")}
    pending = []
    for (p,) in conn.execute("SELECT payload FROM sim.pending_events"):
        for k in ("event_ts", "arrival_ts"):
            p[k] = datetime.fromisoformat(p[k])
        pending.append(p)
    open_orders = {r["order_id"]: r["status"] for r in _rows(
        conn, "SELECT order_id, status FROM oltp.orders WHERE status NOT IN ('DELIVERED', 'CANCELLED')")}
    state = SimState(seed_ist_date=seed_ts.astimezone(IST).date(), stores=stores, products=products,
                     customers=customers, riders_by_store=riders, stock=stock, pending=pending,
                     order_status=open_orders)
    return state, sim_ts


def save_step(conn: psycopg.Connection, state: SimState, res: StepResult, t0: datetime, t1: datetime) -> None:
    """Write one simulated window in a single transaction (all or nothing)."""
    with conn.transaction(), conn.cursor() as cur:
        order_cols = list(ORDER_COLS)
        if any("promo_code" in o for o in res.new_orders):
            # schema drift: the app team shipped a new column
            cur.execute("ALTER TABLE oltp.orders ADD COLUMN IF NOT EXISTS promo_code TEXT")
            order_cols.append("promo_code")
        _copy(cur, "oltp.orders", order_cols, res.new_orders)
        _copy(cur, "oltp.order_items", ITEM_COLS, res.new_order_items)

        if res.order_updates:
            cur.executemany(
                "UPDATE oltp.orders SET status = %(status)s, updated_at = %(updated_at)s "
                "WHERE order_id = %(order_id)s AND updated_at <= %(updated_at)s",
                res.order_updates)
        if res.product_updates:
            cur.executemany(
                "UPDATE oltp.products SET selling_price = %(selling_price)s, updated_at = %(updated_at)s "
                "WHERE product_id = %(product_id)s", res.product_updates)
        if res.customer_upserts:
            sets = ", ".join(f"{c} = EXCLUDED.{c}" for c in CUSTOMER_COLS[1:])
            cur.executemany(
                f"INSERT INTO oltp.customers ({', '.join(CUSTOMER_COLS)}) "
                f"VALUES ({', '.join('%(' + c + ')s' for c in CUSTOMER_COLS)}) "
                f"ON CONFLICT (customer_id) DO UPDATE SET {sets}", res.customer_upserts)

        cur.execute("CREATE TEMP TABLE tmp_stock (LIKE sim.stock) ON COMMIT DROP")
        _copy(cur, "tmp_stock", ["store_id", "product_id", "on_hand", "par_level"],
              [{"store_id": s, "product_id": p, "on_hand": v[0], "par_level": v[1]} for (s, p), v in state.stock.items()])
        cur.execute("""UPDATE sim.stock s SET on_hand = t.on_hand FROM tmp_stock t
                       WHERE s.store_id = t.store_id AND s.product_id = t.product_id""")

        cur.execute("TRUNCATE sim.pending_events")
        _copy(cur, "sim.pending_events", ["payload"],
              [{"payload": Jsonb(json.loads(json.dumps(e, default=str)))} for e in state.pending])
        cur.execute("UPDATE sim.clock SET sim_ts = %s", (t1,))
        cur.execute("INSERT INTO sim.step_log (window_start, window_end, stats) VALUES (%s, %s, %s)",
                    (t0, t1, Jsonb(res.stats)))


def cached_rain(conn: psycopg.Connection) -> dict:
    return {(c, d): float(mm) for c, d, mm in conn.execute("SELECT city, day, precip_mm FROM sim.weather_cache")}


def cache_rain(conn: psycopg.Connection, rows: list[tuple]) -> None:
    with conn.transaction(), conn.cursor() as cur:
        cur.executemany("INSERT INTO sim.weather_cache (city, day, precip_mm) VALUES (%s, %s, %s) "
                        "ON CONFLICT (city, day) DO UPDATE SET precip_mm = EXCLUDED.precip_mm", rows)
