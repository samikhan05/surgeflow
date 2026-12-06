"""
SurgeFlow - City configuration
Zones of Islamabad / Rawalpindi used by the simulator, the Spark job and the dashboard.
Coordinates are approximate zone centres (good enough for a city simulation).
"""

import os

# ---------------- Kafka ----------------
KAFKA_BOOTSTRAP = os.environ.get("SURGEFLOW_KAFKA", "localhost:9092")
# Tests set SURGEFLOW_TOPIC_PREFIX=test- so they use their own topics and never disturb the live demo
TOPIC_PREFIX = os.environ.get("SURGEFLOW_TOPIC_PREFIX", "")
TOPIC_REQUESTS = TOPIC_PREFIX + "ride-requests"
TOPIC_DRIVERS = TOPIC_PREFIX + "driver-locations"
TOPIC_PRICES = TOPIC_PREFIX + "surge-prices"
TOPIC_FORECAST = TOPIC_PREFIX + "surge-forecast"     # ML price forecast per zone (ml/forecast_service.py)

# File the dashboard writes to control the simulator (weather, events, rush hour...)
CONTROL_FILE = "runtime/control.json"
# File the simulator writes so the dashboard can show the city clock and status
STATUS_FILE = "runtime/sim_status.json"

# ---------------- Zones ----------------
# type        -> decides the daily demand pattern (see DEMAND_PROFILES)
# base_rate   -> ride requests per second at a "normal" moment (profile = 1.0)
# driver_share-> how many of the drivers start in this zone (relative weight)
# radius_km   -> max size of the zone area on the map (see geo.py; neighbouring zones never overlap)
ZONES = {
    "Blue Area":    {"lat": 33.7100, "lon": 73.0600, "type": "office",      "base_rate": 0.80, "driver_share": 1.3, "radius_km": 1.4},
    "F-6":          {"lat": 33.7294, "lon": 73.0758, "type": "commercial",  "base_rate": 0.64, "driver_share": 1.1, "radius_km": 1.6},
    "F-7":          {"lat": 33.7215, "lon": 73.0525, "type": "commercial",  "base_rate": 0.68, "driver_share": 1.1, "radius_km": 1.6},
    "F-10":         {"lat": 33.6950, "lon": 73.0130, "type": "residential", "base_rate": 0.48, "driver_share": 0.9, "radius_km": 1.6},
    "G-9":          {"lat": 33.6880, "lon": 73.0300, "type": "residential", "base_rate": 0.52, "driver_share": 0.9, "radius_km": 1.6},
    "G-11":         {"lat": 33.6680, "lon": 72.9990, "type": "residential", "base_rate": 0.40, "driver_share": 0.8, "radius_km": 1.6},
    "I-8":          {"lat": 33.6680, "lon": 73.0750, "type": "residential", "base_rate": 0.40, "driver_share": 0.8, "radius_km": 1.6},
    "Saddar":       {"lat": 33.5970, "lon": 73.0480, "type": "commercial",  "base_rate": 0.60, "driver_share": 1.0, "radius_km": 2.0},
    "DHA":          {"lat": 33.5300, "lon": 73.1600, "type": "residential", "base_rate": 0.36, "driver_share": 0.8, "radius_km": 3.0},
    "Bahria Town":  {"lat": 33.5250, "lon": 73.0950, "type": "residential", "base_rate": 0.36, "driver_share": 0.8, "radius_km": 3.0},
}
ZONE_NAMES = list(ZONES.keys())

# ---------------- Daily demand patterns ----------------
# Demand multiplier = night_level + sum of "bumps" (peak hour, height, width in hours)
DEMAND_PROFILES = {
    "office":      {"night": 0.15, "bumps": [(9.0, 1.6, 1.2), (17.5, 2.0, 1.3), (13.0, 0.6, 1.5)]},
    "residential": {"night": 0.25, "bumps": [(8.0, 1.7, 1.2), (20.0, 0.9, 2.0), (13.0, 0.4, 2.0)]},
    "commercial":  {"night": 0.20, "bumps": [(13.0, 0.6, 2.0), (19.5, 1.4, 2.0)]},
}

# ---------------- Driver supply ----------------
# Share of all drivers that are online (working) at a given hour. Same "night + bumps" idea as demand:
# few drivers at night, most of them during the morning and evening rush.
DRIVER_SUPPLY = {"night": 0.30, "bumps": [(8.5, 0.55, 2.0), (13.0, 0.35, 2.5), (19.0, 0.60, 3.0)]}

# Driver app sends location + status every HEARTBEAT_SEC real seconds.
# The engine uses this to turn "number of 'available' heartbeats" into "average free drivers".
HEARTBEAT_SEC = 5.0

# ---------------- Travel ----------------
CITY_SPEED_KMH = 30        # average speed in city traffic (clear weather)
ROAD_FACTOR = 1.35         # roads are longer than the straight line between two points
PICKUP_MIN = (3, 8)        # minutes for a driver to reach the rider inside the zone
SAME_ZONE_TRIP_KM = (2, 5) # trip length when pickup and drop-off are in the same zone

# ---------------- Rider behaviour ----------------
PRICE_ELASTICITY = 0.6     # chance a rider accepts the price = exp(-0.6 * (multiplier - 1))
RIDER_PATIENCE_MIN = (2, 8)  # minutes a rider waits for a driver before cancelling

# ---------------- Scenario effects ----------------
WEATHER = {
    # demand: more people want rides | trip_time: traffic is slower | supply: some drivers stay home
    # Rain only affects the zones where it rains (control key rain_zones; empty list = whole city).
    "clear":      {"demand": 1.0, "trip_time": 1.0,  "supply": 1.0},
    "rain":       {"demand": 1.8, "trip_time": 1.3,  "supply": 0.85},   # heavy rain (default)
    "light_rain": {"demand": 1.4, "trip_time": 1.15, "supply": 0.92},
}
EVENT_DEMAND_BOOST = 4.0   # e.g. cricket match / concert in one zone

# ---------------- Fares (dashboard: rider fare estimate, driver earnings) ----------------
# Simple ride-hailing style fare in Pakistani rupees: (base + per km) x surge, with a minimum fare.
FARE_BASE_PKR = 150
FARE_PER_KM_PKR = 55
FARE_MIN_PKR = 250
AVG_TRIP_KM = 7            # typical trip length, used to estimate what a driver earns per trip
FUEL_PKR_PER_KM = 25       # cost of driving one empty km (petrol ~ 270 PKR/litre, ~11 km/litre)

# Default simulator settings (the dashboard can change these at runtime)
DEFAULT_CONTROL = {
    "weather": "clear",        # "clear" or "rain"
    "rain_zones": [],          # zones where it rains; empty = whole city (only used when weather = "rain")
    "rain_intensity": "heavy", # "light" (demand x1.4) or "heavy" (demand x1.8)
    "event_zone": None,        # e.g. "Saddar" for a match at the stadium
    "fixed_hour": None,        # e.g. 17.5 to force rush hour; None = clock runs normally
    "rate_scale": 1.0,         # multiply all demand (used for load testing)
    "late_pct": 0.0,           # % of events sent with an old timestamp
    "dup_pct": 0.0,            # % of events sent twice
}