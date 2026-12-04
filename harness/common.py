"""Shared bits for the harness scripts. Everything is seeded, so runs repeat."""

import os
import random

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql+asyncpg://inventory:inventory@localhost:55432/inventory"
)
API_URL = os.environ.get("API_URL", "http://localhost:8090")
PAYMENTS_URL = os.environ.get("PAYMENTS_URL", "http://localhost:8099")
INITIAL_SNAPSHOT = os.environ.get("INITIAL_SNAPSHOT", "harness/out/initial_stock.json")

CITIES = {
    "Mumbai": (19.076, 72.878),
    "Delhi": (28.614, 77.209),
    "Bengaluru": (12.972, 77.595),
    "Kolkata": (22.573, 88.364),
    "Hyderabad": (17.385, 78.487),
    "Chennai": (13.083, 80.271),
    "Pune": (18.520, 73.857),
    "Ahmedabad": (23.023, 72.571),
    "Jaipur": (26.912, 75.787),
    "Lucknow": (26.847, 80.947),
    "Kochi": (9.931, 76.267),
    "Indore": (22.720, 75.858),
    "Bhopal": (23.260, 77.413),
    "Nagpur": (21.146, 79.088),
    "Patna": (25.594, 85.137),
    "Chandigarh": (30.734, 76.779),
    "Guwahati": (26.144, 91.736),
    "Bhubaneswar": (20.296, 85.825),
    "Coimbatore": (11.017, 76.956),
    "Visakhapatnam": (17.687, 83.218),
}
WAREHOUSE_CITIES = ("Mumbai", "Delhi", "Bengaluru", "Kolkata", "Hyderabad")


def near(rng: random.Random, city: str, spread_deg: float = 0.25) -> tuple[float, float]:
    lat, lon = CITIES[city]
    return lat + rng.uniform(-spread_deg, spread_deg), lon + rng.uniform(-spread_deg, spread_deg)


def random_address(rng: random.Random) -> dict[str, float]:
    lat, lon = near(rng, rng.choice(list(CITIES)), 0.5)
    return {"lat": round(lat, 5), "lon": round(lon, 5)}
