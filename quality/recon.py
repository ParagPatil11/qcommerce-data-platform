"""Silver -> Gold reconciliation: do the Gold tables still add up to Silver?

dbt tests check rules INSIDE a model; reconciliation checks that nothing was lost
or doubled BETWEEN layers. Each check writes one row to ctl.recon_log; any `fail`
fails the task (and alerts).

    python -m quality.recon --batch-id manual
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from dataclasses import dataclass

import duckdb

from common.settings import get_settings
from ingestion import control

log = logging.getLogger("recon")

DEFAULT_SILVER_LOCATION = "delta_scan('s3://silver/{name}')"


@dataclass
class Check:
    name: str
    silver_sql: str      # {orders}, {order_items} ... are replaced by Silver readers
    gold_sql: str
    threshold_pct: float = 0.0
    warn_only: bool = False


CHECKS = [
    Check("order_count_silver_vs_gold",
          "select count(*) from {orders}",
          "select count(*) from gold.fct_orders"),
    Check("order_line_count_silver_vs_gold",
          "select count(*) from {order_items}",
          "select count(*) from gold.fct_order_items"),
    Check("delivered_gmv_silver_vs_gold",
          "select coalesce(sum(o.order_amount), 0) from {orders} o join {order_status_current} s using (order_id) "
          "where s.current_status = 'DELIVERED'",
          "select coalesce(sum(gmv), 0) from gold.mart_store_daily_performance",
          threshold_pct=0.01),
    # every order line in Gold should find the product version valid at order time
    Check("order_lines_with_product_version",
          "select count(*) from {order_items}",
          "select count(product_sk) from gold.fct_order_items",
          threshold_pct=0.5, warn_only=True),
]


def connect(warehouse_path: str) -> duckdb.DuckDBPyConnection:
    s = get_settings()
    con = duckdb.connect(warehouse_path, read_only=True)
    con.execute("SET TimeZone = 'UTC'")
    con.execute(f"SET extension_directory = '{os.getenv('QC_DUCKDB_EXT_DIR', '/opt/project/data/duckdb_extensions')}'")
    if s.storage_mode != "local":
        con.execute("INSTALL httpfs; LOAD httpfs; INSTALL delta; LOAD delta;")
        endpoint = s.s3_endpoint.replace("http://", "").replace("https://", "")
        con.execute(f"""CREATE OR REPLACE SECRET silver_s3 (TYPE s3, KEY_ID '{s.s3_access_key}',
                        SECRET '{s.s3_secret_key}', ENDPOINT '{endpoint}', URL_STYLE 'path',
                        USE_SSL {str(s.s3_endpoint.startswith('https')).lower()}, REGION 'us-east-1')""")
    return con


def silver_readers(location: str) -> dict[str, str]:
    tables = ["orders", "order_items", "order_status_current"]
    return {t: location.format(name=t) for t in tables}


def run(batch_id: str, warehouse_path: str | None = None, location: str | None = None) -> list[dict]:
    s = get_settings()
    warehouse_path = warehouse_path or os.getenv("QC_DUCKDB_PATH", "/opt/project/data/warehouse/qcommerce.duckdb")
    readers = silver_readers(location or os.getenv("QC_SILVER_LOCATION", DEFAULT_SILVER_LOCATION))
    con = connect(warehouse_path)
    results = []
    with control.connect(s.pg_dsn) as pg:
        for chk in CHECKS:
            expected = float(con.execute(chk.silver_sql.format(**readers)).fetchone()[0])
            actual = float(con.execute(chk.gold_sql).fetchone()[0])
            diff_pct = 0.0 if expected == actual else 100.0 * abs(expected - actual) / max(abs(expected), 1e-9)
            status = "pass" if diff_pct <= chk.threshold_pct else ("warn" if chk.warn_only else "fail")
            pg.execute(
                """INSERT INTO ctl.recon_log (batch_id, check_name, layer_from, layer_to, expected, actual,
                                              diff_pct, threshold_pct, status)
                   VALUES (%s, %s, 'silver', 'gold', %s, %s, %s, %s, %s)""",
                (batch_id, chk.name, expected, actual, round(diff_pct, 4), chk.threshold_pct, status))
            results.append({"check": chk.name, "expected": expected, "actual": actual,
                            "diff_pct": round(diff_pct, 4), "status": status})
            log.info("recon %s", results[-1])
    con.close()
    failed = [r for r in results if r["status"] == "fail"]
    if failed:
        raise RuntimeError(f"Reconciliation failed: {failed}")
    return results


def main(argv: list[str]) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    p = argparse.ArgumentParser(prog="python -m quality.recon")
    p.add_argument("--batch-id", default=control.new_batch_id())
    a = p.parse_args(argv)
    run(a.batch_id)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
