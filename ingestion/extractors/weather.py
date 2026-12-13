"""Open-Meteo weather extractor (free, no API key).

Used twice:
* by the ingest DAG (Day 2) to land hourly weather per city into Bronze;
* by the data generator, to make rainy days busier and slower.

Docs: https://open-meteo.com/en/docs
"""

from __future__ import annotations

import logging
import time
from datetime import UTC, date, datetime, timedelta

import requests

log = logging.getLogger(__name__)

FORECAST_URL = "https://api.open-meteo.com/v1/forecast"   # covers roughly the last 3 months + 16 days ahead
ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
HOURLY_VARS = ["temperature_2m", "precipitation", "rain", "relative_humidity_2m", "wind_speed_10m", "weather_code"]


def _endpoint(end: date) -> str:
    return ARCHIVE_URL if (date.today() - end).days > 80 else FORECAST_URL


def _get(url: str, params: dict, retries: int = 3, timeout: int = 30) -> dict:
    for attempt in range(1, retries + 1):
        try:
            resp = requests.get(url, params=params, timeout=timeout)
            resp.raise_for_status()
            return resp.json()
        except requests.RequestException as exc:
            if attempt == retries:
                raise
            wait = 2 ** attempt
            log.warning("Open-Meteo call failed (%s), retry %s in %ss", exc, attempt, wait)
            time.sleep(wait)
    raise RuntimeError("unreachable")


def fetch_hourly(city: str, lat: float, lon: float, start: date, end: date) -> list[dict]:
    """Hourly weather rows (UTC) for one city, start..end inclusive."""
    payload = _get(_endpoint(end), {
        "latitude": lat, "longitude": lon,
        "start_date": start.isoformat(), "end_date": end.isoformat(),
        "hourly": ",".join(HOURLY_VARS), "timezone": "GMT",
    })
    hourly = payload["hourly"]
    extracted_at = datetime.now(UTC).isoformat(timespec="seconds")
    rows = []
    for i, ts in enumerate(hourly["time"]):
        row = {"city": city, "latitude": lat, "longitude": lon, "observed_hour_utc": ts + ":00Z",
               "extracted_at": extracted_at}
        for var in HOURLY_VARS:
            row[var] = hourly[var][i]
        rows.append(row)
    return rows


def fetch_daily_precipitation(lat: float, lon: float, start: date, end: date,
                              retries: int = 3) -> dict[date, float]:
    """Daily rainfall in mm per IST calendar day."""
    payload = _get(_endpoint(end), retries=retries, params={
        "latitude": lat, "longitude": lon,
        "start_date": start.isoformat(), "end_date": end.isoformat(),
        "daily": "precipitation_sum", "timezone": "Asia/Kolkata",
    })
    daily = payload["daily"]
    return {date.fromisoformat(d): (v or 0.0) for d, v in zip(daily["time"], daily["precipitation_sum"], strict=False)}


def date_range(start: date, end: date) -> list[date]:
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]


# ---- metadata-driven entry point (used by the ingest DAG) -------------------
WEATHER_SCHEMA_FIELDS = [
    ("city", "string"), ("latitude", "float64"), ("longitude", "float64"), ("observed_hour_utc", "string"),
    ("extracted_at", "string"), ("temperature_2m", "float64"), ("precipitation", "float64"), ("rain", "float64"),
    ("relative_humidity_2m", "float64"), ("wind_speed_10m", "float64"), ("weather_code", "float64"),
]


def fetch_window(watermark: str | None, lookback_days: int, initial_days: int, today: date) -> tuple[date, date] | None:
    """Dates to (re)load. Re-reads `lookback_days` because recent hours get revised by the provider."""
    if watermark:
        start = date.fromisoformat(watermark) - timedelta(days=lookback_days)
    else:
        start = today - timedelta(days=initial_days)
    return (start, today) if start <= today else None


def extract(cities: dict[str, list[float]], watermark: str | None, lookback_days: int = 2,
            initial_days: int = 32, today: date | None = None):
    """Return (arrow_table, new_watermark) or None when there is nothing to fetch."""
    import pyarrow as pa

    window = fetch_window(watermark, lookback_days, initial_days, today or datetime.now(UTC).date())
    if window is None:
        return None
    rows: list[dict] = []
    for city, (lat, lon) in cities.items():
        rows += fetch_hourly(city, lat, lon, *window)
    schema = pa.schema([pa.field(n, getattr(pa, t)()) for n, t in WEATHER_SCHEMA_FIELDS])
    data = {n: [None if r.get(n) is None else (float(r[n]) if t == "float64" else str(r[n])) for r in rows]
            for n, t in WEATHER_SCHEMA_FIELDS}
    return pa.Table.from_pydict(data, schema=schema), window[1].isoformat()
