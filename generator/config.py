"""Static configuration for the QuickBasket data generator.

Everything that shapes the synthetic data lives here, so the "story" of the
dataset can be tuned without touching generation logic.
"""

from dataclasses import dataclass, field

SEED = 42

# city -> (latitude, longitude, dark-store areas)
CITIES: dict[str, tuple[float, float, list[str]]] = {
    "Mumbai": (19.0760, 72.8777, ["Andheri", "Bandra", "Powai"]),
    "Pune": (18.5204, 73.8567, ["Kothrud", "Baner", "Viman Nagar"]),
    "Bengaluru": (12.9716, 77.5946, ["Koramangala", "Indiranagar", "HSR Layout"]),
    "Delhi": (28.6139, 77.2090, ["Saket", "Dwarka", "Rohini"]),
}

# category -> (items, price range in INR)
CATALOG: dict[str, tuple[list[str], tuple[int, int]]] = {
    "Fruits & Vegetables": (["Banana", "Apple", "Onion", "Tomato", "Potato", "Spinach", "Coriander", "Mango"], (20, 180)),
    "Dairy & Bread": (["Milk", "Curd", "Paneer", "Butter", "Cheese Slices", "Brown Bread", "Eggs"], (25, 450)),
    "Snacks": (["Potato Chips", "Namkeen", "Cookies", "Chocolate", "Nachos", "Popcorn"], (10, 250)),
    "Beverages": (["Cola", "Orange Juice", "Green Tea", "Coffee", "Energy Drink", "Coconut Water"], (20, 550)),
    "Staples": (["Basmati Rice", "Atta", "Toor Dal", "Sugar", "Sunflower Oil", "Salt"], (25, 900)),
    "Personal Care": (["Shampoo", "Toothpaste", "Soap", "Face Wash", "Deodorant"], (40, 600)),
    "Household": (["Detergent", "Dishwash Gel", "Floor Cleaner", "Garbage Bags", "Tissue Roll"], (30, 500)),
    "Frozen": (["Ice Cream", "Frozen Peas", "Frozen Paratha", "Nuggets"], (60, 450)),
}
BRANDS = ["FreshCo", "DailyPure", "UrbanBite", "GreenLeaf", "HomeBasic", "Zesto", "Nutrify", "CleanPro"]
PACK_SIZES = ["Small", "Regular", "Family"]

N_PRODUCTS = 240
N_CUSTOMERS = 6000
RIDERS_PER_STORE = 10
VEHICLES = ["bike", "ev_scooter", "cycle"]

# ---- demand ----------------------------------------------------------------
BASE_ORDERS_PER_STORE_DAY = 180
WEEKEND_MULTIPLIER = 1.15
RAIN_MM_THRESHOLD = 5.0      # daily precipitation above this counts as a rainy day
RAIN_MULTIPLIER = 1.25        # rainy days get more orders ...
RAIN_DELAY_FACTOR = 1.35      # ... and slower travel
# relative weight of each hour of the day (index = hour 0-23, IST)
HOURLY_DEMAND = [
    0.2, 0.1, 0.05, 0.05, 0.05, 0.1, 0.4, 0.9, 1.3, 1.4, 1.1, 1.0,
    1.1, 1.0, 0.8, 0.8, 0.9, 1.1, 1.5, 1.8, 1.9, 1.6, 1.0, 0.5,
]
CANCEL_RATE = 0.05
SLA_MINUTES = 10

# ---- inventory -------------------------------------------------------------
PAR_LEVEL_RANGE = (12, 50)      # restock target per store x product (low enough that best-sellers run out)
RESTOCK_HOUR_IST = 6

# ---- simulation ------------------------------------------------------------
BACKFILL_START_DAYS_AGO = 30    # `seed` puts the sim clock this many days in the past
EVENT_FILE_MINUTES = 15         # one events file per 15-minute arrival bucket


@dataclass(frozen=True)
class MessConfig:
    """Rates of deliberately injected data problems (see docs/decisions.md)."""

    duplicate_event_rate: float = 0.02
    late_event_rate: float = 0.03
    late_event_max_hours: int = 24
    ist_timestamp_rate: float = 0.30          # events written with +05:30 instead of Z
    bad_status_rate: float = 0.003            # e.g. "DELIVERD"
    null_order_id_event_rate: float = 0.002
    negative_quantity_rate: float = 0.005
    duplicate_order_item_rate: float = 0.005
    bad_phone_rate: float = 0.02
    customer_update_rate: float = 0.005       # share of customers updated per sim day
    customer_soft_delete_rate: float = 0.001  # share of customers soft-deleted per sim day
    price_change_rate: float = 0.05           # share of products repriced per sim day
    promo_code_rate: float = 0.10
    # schema drift: from this sim day (0 = seed day) onwards
    drift_day: int = 3
    drifted_event_fields: dict[str, str] = field(
        default_factory=lambda: {"rider_id": "riderId"}
    )


MESS = MessConfig()
