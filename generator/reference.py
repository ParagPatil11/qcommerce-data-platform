"""Reference (master) data: dark stores, products, customers, riders.

Pure functions: same seed in, same rows out. No database access here.
"""

from __future__ import annotations

import random
from datetime import UTC, date, datetime, timedelta

from faker import Faker

from generator import config


def build_stores(rng: random.Random, start: datetime) -> list[dict]:
    stores = []
    n = 0
    for city, (lat, lon, areas) in config.CITIES.items():
        for area in areas:
            n += 1
            stores.append(
                {
                    "store_id": f"DS{n:03d}",
                    "store_name": f"QuickBasket {area}",
                    "city": city,
                    "area": area,
                    "latitude": round(lat + rng.uniform(-0.08, 0.08), 5),
                    "longitude": round(lon + rng.uniform(-0.08, 0.08), 5),
                    "opened_date": (start.date() - timedelta(days=rng.randint(120, 900))),
                    "demand_factor": round(rng.uniform(0.7, 1.3), 2),
                    "status": "active",
                    "created_at": start,
                    "updated_at": start,
                }
            )
    return stores


def build_products(rng: random.Random, start: datetime) -> list[dict]:
    products = []
    seen: set[str] = set()
    categories = list(config.CATALOG.items())
    while len(products) < config.N_PRODUCTS:
        category, (items, (lo, hi)) = rng.choice(categories)
        name = f"{rng.choice(config.BRANDS)} {rng.choice(items)} {rng.choice(config.PACK_SIZES)}"
        if name in seen:
            continue
        seen.add(name)
        mrp = round(rng.uniform(lo, hi))
        price = round(mrp * rng.uniform(0.80, 1.0), 2)
        products.append(
            {
                "product_id": f"P{len(products) + 1:05d}",
                "product_name": name,
                "category": category,
                "brand": name.split(" ")[0],
                "mrp": float(mrp),
                "selling_price": price,
                "is_active": True,
                "created_at": start,
                "updated_at": start,
            }
        )
    return products


def _phone(rng: random.Random, bad_rate: float) -> str:
    if rng.random() < bad_rate:
        # broken formats the Silver contract should catch
        return rng.choice(["12345", "N/A", "+91-98XXXXXX10", ""])
    return f"+91{rng.choice('6789')}{rng.randint(100000000, 999999999)}"


def build_customers(rng: random.Random, fake: Faker, start: datetime) -> list[dict]:
    cities = list(config.CITIES)
    customers = []
    for i in range(1, config.N_CUSTOMERS + 1):
        signup = start - timedelta(days=rng.randint(1, 700), minutes=rng.randint(0, 1439))
        customers.append(
            {
                "customer_id": i,
                "full_name": fake.name(),
                "email": f"user{i}@{rng.choice(['gmail.com', 'yahoo.in', 'outlook.com'])}",
                "phone": _phone(rng, config.MESS.bad_phone_rate),
                "city": rng.choice(cities),
                "signup_ts": signup,
                "is_deleted": False,
                "created_at": signup,
                "updated_at": signup,
            }
        )
    return customers


def build_riders(rng: random.Random, fake: Faker, stores: list[dict], start: datetime) -> list[dict]:
    riders = []
    n = 0
    for store in stores:
        for _ in range(config.RIDERS_PER_STORE):
            n += 1
            riders.append(
                {
                    "rider_id": f"R{n:04d}",
                    "full_name": fake.name_male() if rng.random() < 0.85 else fake.name_female(),
                    "store_id": store["store_id"],
                    "vehicle_type": rng.choices(config.VEHICLES, weights=[6, 3, 1])[0],
                    "joined_date": start.date() - timedelta(days=rng.randint(10, 600)),
                    "is_active": True,
                    "created_at": start,
                    "updated_at": start,
                }
            )
    return riders


def build_initial_stock(rng: random.Random, stores: list[dict], products: list[dict]) -> list[dict]:
    lo, hi = config.PAR_LEVEL_RANGE
    rows = []
    for s in stores:
        for p in products:
            par = rng.randint(lo, hi)
            rows.append({"store_id": s["store_id"], "product_id": p["product_id"], "on_hand": par, "par_level": par})
    return rows


def build_all(start: datetime, seed: int = config.SEED) -> dict[str, list[dict]]:
    rng = random.Random(seed)
    fake = Faker("en_IN")
    Faker.seed(seed)
    stores = build_stores(rng, start)
    products = build_products(rng, start)
    return {
        "dark_stores": stores,
        "products": products,
        "customers": build_customers(rng, fake, start),
        "riders": build_riders(rng, fake, stores, start),
        "stock": build_initial_stock(rng, stores, products),
    }


def sim_start_for(today: date) -> datetime:
    """Seed moment = IST midnight (18:30 UTC the day before), BACKFILL_START_DAYS_AGO days ago."""
    d = today - timedelta(days=config.BACKFILL_START_DAYS_AGO)
    return datetime(d.year, d.month, d.day, tzinfo=UTC) - timedelta(hours=5, minutes=30)
