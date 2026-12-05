"""
SurgeFlow - City configuration
Zones of Islamabad / Rawalpindi used by the simulator, the Spark job and the dashboard.
Coordinates are approximate zone centres (good enough for a city simulation).
"""

# ---------------- Kafka ----------------
KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC_REQUESTS = "ride-requests"
TOPIC_DRIVERS = "driver-locations"
TOPIC_PRICES = "surge-prices"

# File the dashboard writes to control the simulator (weather, events, rush hour...)
CONTROL_FILE = "runtime/control.json"
# File the simulator writes so the dashboard can show the city clock and status
STATUS_FILE = "runtime/sim_status.json"

# ---------------- Zones ----------------
# type        -> decides the daily demand pattern (see DEMAND_PROFILES)
# base_rate   -> ride requests per second at a "normal" moment (profile = 1.0)
# driver_share-> how many of the drivers start in this zone (relative weight)
ZONES = {
    "Blue Area":    {"lat": 33.7100, "lon": 73.0600, "type": "office",      "base_rate": 0.80, "driver_share": 1.3},
    "F-6":          {"lat": 33.7294, "lon": 73.0758, "type": "commercial",  "base_rate": 0.64, "driver_share": 1.1},
    "F-7":          {"lat": 33.7215, "lon": 73.0525, "type": "commercial",  "base_rate": 0.68, "driver_share": 1.1},
    "F-10":         {"lat": 33.6950, "lon": 73.0130, "type": "residential", "base_rate": 0.48, "driver_share": 0.9},
    "G-9":          {"lat": 33.6880, "lon": 73.0300, "type": "residential", "base_rate": 0.52, "driver_share": 0.9},
    "G-11":         {"lat": 33.6680, "lon": 72.9990, "type": "residential", "base_rate": 0.40, "driver_share": 0.8},
    "I-8":          {"lat": 33.6680, "lon": 73.0750, "type": "residential", "base_rate": 0.40, "driver_share": 0.8},
    "Saddar":       {"lat": 33.5970, "lon": 73.0480, "type": "commercial",  "base_rate": 0.60, "driver_share": 1.0},
    "DHA":          {"lat": 33.5300, "lon": 73.1600, "type": "residential", "base_rate": 0.36, "driver_share": 0.8},
    "Bahria Town":  {"lat": 33.5250, "lon": 73.0950, "type": "residential", "base_rate": 0.36, "driver_share": 0.8},
}
ZONE_NAMES = list(ZONES.keys())

# ---------------- Daily demand patterns ----------------
# Demand multiplier = night_level + sum of "bumps" (peak hour, height, width in hours)
DEMAND_PROFILES = {
    "office":      {"night": 0.15, "bumps": [(9.0, 1.6, 1.2), (17.5, 2.0, 1.3), (13.0, 0.6, 1.5)]},
    "residential": {"night": 0.25, "bumps": [(8.0, 1.7, 1.2), (20.0, 0.9, 2.0), (13.0, 0.4, 2.0)]},
    "commercial":  {"night": 0.20, "bumps": [(13.0, 0.6, 2.0), (19.5, 1.4, 2.0)]},
}

# ---------------- Scenario effects ----------------
WEATHER = {
    "clear": {"demand": 1.0, "trip_time": 1.0},
    "rain":  {"demand": 1.8, "trip_time": 1.3},   # more people want rides, traffic is slower
}
EVENT_DEMAND_BOOST = 4.0   # e.g. cricket match / concert in one zone

# Default simulator settings (the dashboard can change these at runtime)
DEFAULT_CONTROL = {
    "weather": "clear",        # "clear" or "rain"
    "event_zone": None,        # e.g. "Saddar" for a match at the stadium
    "fixed_hour": None,        # e.g. 17.5 to force rush hour; None = clock runs normally
    "rate_scale": 1.0,         # multiply all demand (used for load testing)
    "late_pct": 0.0,           # % of events sent with an old timestamp
    "dup_pct": 0.0,            # % of events sent twice
}