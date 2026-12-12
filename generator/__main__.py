"""QuickBasket data generator CLI.

    python -m generator init-db              # create schemas (only needed outside Docker)
    python -m generator seed [--force]       # reference data + sim clock 30 days back
    python -m generator step --hours 24      # advance the simulated world
    python -m generator backfill --days 23   # many 24h steps, one transaction each
    python -m generator status               # clock, row counts, pending events

Each step first writes its landing files, then commits the database
transaction. Steps are deterministic per window, so a failed step can simply
be rerun: file keys are the same and get overwritten (idempotent).
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from datetime import UTC, datetime, timedelta

from common.settings import get_settings
from common.storage import get_store
from generator import config, db, reference
from generator.sim import IST, simulate_step

log = logging.getLogger("generator")
_weather_down = False   # stop retrying Open-Meteo for the rest of this run after a failure


def _rain_lookup(conn, t0: datetime, t1: datetime) -> dict:
    """Daily rain per (city, IST date); fetched once from Open-Meteo, then cached."""
    from ingestion.extractors.weather import date_range, fetch_daily_precipitation

    global _weather_down
    cache = db.cached_rain(conn)
    if _weather_down or os.getenv("QC_WEATHER_ENABLED", "true").lower() == "false":
        return cache
    start, end = t0.astimezone(IST).date(), (t1 - timedelta(seconds=1)).astimezone(IST).date()
    missing = [d for d in date_range(start, end) if any((c, d) not in cache for c in config.CITIES)]
    if not missing:
        return cache
    rows = []
    for city, (lat, lon, _) in config.CITIES.items():
        try:
            for d, mm in fetch_daily_precipitation(lat, lon, min(missing), max(missing), retries=2).items():
                rows.append((city, d, mm))
        except Exception as exc:   # weather is a nice-to-have for the generator
            log.warning("Open-Meteo unavailable (%s); treating days as dry for this run", exc)
            _weather_down = True
            break
    if rows:
        db.cache_rain(conn, rows)
    return db.cached_rain(conn)


def cmd_seed(conn, args) -> None:
    if db.is_seeded(conn) and not args.force:
        log.info("Already seeded. Use --force to wipe and reseed.")
        return
    start = reference.sim_start_for(datetime.now(UTC).date())
    ref = reference.build_all(start)
    db.seed(conn, ref, start)
    log.info("Seeded %s stores, %s products, %s customers, %s riders. Sim clock = %s (IST %s)",
             len(ref["dark_stores"]), len(ref["products"]), len(ref["customers"]), len(ref["riders"]),
             start.isoformat(), start.astimezone(IST).isoformat())


def run_step(conn, store, hours: float, allow_future: bool) -> bool:
    state, t0 = db.load_state(conn)
    t1 = t0 + timedelta(hours=hours)
    now = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    if t1 > now and not allow_future:
        t1 = now - timedelta(minutes=now.minute % 30)
        if t1 <= t0:
            log.info("Sim clock (%s) has caught up with real time; nothing to do.", t0.isoformat())
            return False
    res = simulate_step(state, t0, t1, _rain_lookup(conn, t0, t1))
    bucket = get_settings().landing_bucket
    for key, text in res.files.items():
        store.put_text(bucket, key, text)
    db.save_step(conn, state, res, t0, t1)
    log.info("Step %s -> %s (IST %s): %s", t0.isoformat(), t1.isoformat(),
             t1.astimezone(IST).strftime("%Y-%m-%d %H:%M"), res.stats)
    return True


def cmd_status(conn) -> None:
    seed_ts, sim_ts = conn.execute("SELECT seed_ts, sim_ts FROM sim.clock").fetchone()
    print(f"seed (IST): {seed_ts.astimezone(IST):%Y-%m-%d %H:%M}   sim now (IST): {sim_ts.astimezone(IST):%Y-%m-%d %H:%M}")
    for t in ["dark_stores", "products", "customers", "riders", "orders", "order_items"]:
        print(f"  oltp.{t:<12} {conn.execute(f'SELECT count(*) FROM oltp.{t}').fetchone()[0]:>10,}")
    print(f"  pending events  {conn.execute('SELECT count(*) FROM sim.pending_events').fetchone()[0]:>10,}")


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    p = argparse.ArgumentParser(prog="python -m generator")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("init-db")
    s = sub.add_parser("seed")
    s.add_argument("--force", action="store_true")
    s = sub.add_parser("step")
    s.add_argument("--hours", type=float, default=24)
    s.add_argument("--allow-future", action="store_true")
    s = sub.add_parser("backfill")
    s.add_argument("--days", type=int, default=23)
    sub.add_parser("status")
    args = p.parse_args(argv)

    settings = get_settings()
    with db.connect(settings.pg_dsn) as conn:
        if args.cmd == "init-db":
            db.init_schema(conn)
        elif args.cmd == "seed":
            cmd_seed(conn, args)
        elif args.cmd == "step":
            run_step(conn, get_store(settings), args.hours, args.allow_future)
        elif args.cmd == "backfill":
            store = get_store(settings)
            for _ in range(args.days):
                if not run_step(conn, store, 24, allow_future=False):
                    break
        elif args.cmd == "status":
            cmd_status(conn)
    return 0


if __name__ == "__main__":
    sys.exit(main())
