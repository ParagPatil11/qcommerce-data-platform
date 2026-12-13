"""Reconciliation helpers (no database needed)."""

from quality import recon


def test_silver_readers_fill_table_names():
    r = recon.silver_readers("delta_scan('s3://silver/{name}')")
    assert r["orders"] == "delta_scan('s3://silver/orders')"
    assert set(r) == {"orders", "order_items", "order_status_current"}


def test_every_check_uses_known_silver_tables():
    readers = recon.silver_readers("x_{name}")
    for chk in recon.CHECKS:
        chk.silver_sql.format(**readers)    # raises KeyError on an unknown {table}
        assert chk.gold_sql.startswith("select")
