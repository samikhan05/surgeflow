"""
SurgeFlow - advice for drivers and riders (pure Python, no Streamlit, so it can be unit-tested)

Driver advice ("where should I drive?") - ranks the NEARBY zones for one driver:
  1. ETA      = road distance from the driver to the zone / 30 km/h   (x1.3 if it rains there)
  2. price on arrival = current price moved towards the 1-city-hour forecast by ETA/60
                        (arrive in 20 min -> one third of the way to the forecast)
  3. chance of a ride = riders per free driver in that zone (capped at 1)
  4. expected fare    = chance x fare of a typical 7 km trip at the arrival price
  5. gain             = expected fare there - expected fare if the driver stays - fuel for the empty drive
  Only zones the driver can reach within max_eta city minutes are suggested.

City plan (Live City page): which zones have spare free drivers, which zones need drivers,
and the best nearby moves between them (arrows on the map).

Rider fare: (base + per km x road km) x surge price at the pickup zone, with a minimum fare.
"""

import math
import os
import sys

PROJECT_HOME = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(PROJECT_HOME, "simulator"))
from config import (AVG_TRIP_KM, CITY_SPEED_KMH, FARE_BASE_PKR, FARE_MIN_PKR, FARE_PER_KM_PKR,  # noqa: E402
                    FUEL_PKR_PER_KM, SAME_ZONE_TRIP_KM, WEATHER, ZONE_NAMES, ZONES)
from geo import road_km  # noqa: E402

TARGET_RATIO = 3.0      # a zone is "balanced" at 3 riders per free driver per city hour (surge starts at 4)
MAX_ETA_MIN = 25        # suggest only zones a driver can reach within 25 city minutes


def fare_pkr(km, multiplier):
    """Price of a trip in PKR: (base + per km) with a minimum fare, times the surge multiplier."""
    return max(FARE_MIN_PKR, FARE_BASE_PKR + FARE_PER_KM_PKR * km) * multiplier


def trip_km(pickup_zone, dropoff_zone):
    """Road km between two zones (a trip inside one zone is about 3.5 km)."""
    if pickup_zone == dropoff_zone:
        return sum(SAME_ZONE_TRIP_KM) / 2
    a, b = ZONES[pickup_zone], ZONES[dropoff_zone]
    return road_km(a["lat"], a["lon"], b["lat"], b["lon"])


def drive_min(km, rainy=False):
    """City minutes to drive km (traffic is slower in the rain)."""
    return km / CITY_SPEED_KMH * 60 * (WEATHER["rain"]["trip_time"] if rainy else 1.0)


def price_on_arrival(now, predicted, eta_min):
    """Expected price after eta_min city minutes: move from 'now' towards the 1-hour forecast."""
    if predicted is None or (isinstance(predicted, float) and math.isnan(predicted)):
        return now
    w = min(max(eta_min, 0) / 60.0, 1.0)
    return now + (predicted - now) * w


def ride_chance(requests, free_drivers):
    """Chance a free driver gets a rider soon: riders per free driver in the last city hour (max 1)."""
    return min(1.0, requests / max(free_drivers, 1.0))


def _zone_state(latest_rows, forecast):
    """zone -> dict(price, requests, free, predicted) from the latest prices."""
    state = {}
    for r in latest_rows:
        f = forecast.get(r["zone"])
        state[r["zone"]] = {"price": float(r["multiplier"]), "requests": float(r["requests"]),
                            "free": float(r["available_drivers"]),
                            "predicted": float(f["predicted_multiplier"]) if f else None}
    for z in ZONE_NAMES:
        state.setdefault(z, {"price": 1.0, "requests": 0.0, "free": 0.0, "predicted": None})
    return state


def driver_options(lat, lon, here, latest_rows, forecast, rain_zones=(), max_eta=MAX_ETA_MIN):
    """All zones the driver could go to, best first. latest_rows = list of price dicts (one per zone).
    The current zone is included as the 'stay' option (gain 0)."""
    state = _zone_state(latest_rows, forecast)
    rain_zones = set(rain_zones)
    h = state[here]
    stay_value = ride_chance(h["requests"], h["free"]) * fare_pkr(AVG_TRIP_KM, h["price"])
    options = []
    for z in ZONE_NAMES:
        s = state[z]
        km = 0.0 if z == here else road_km(lat, lon, ZONES[z]["lat"], ZONES[z]["lon"])
        eta = drive_min(km, rainy=(z in rain_zones or here in rain_zones))
        arrive = price_on_arrival(s["price"], s["predicted"], eta)
        # the driver becomes one more free car in that zone on arrival
        chance = ride_chance(s["requests"], s["free"] + (0 if z == here else 1))
        value = chance * fare_pkr(AVG_TRIP_KM, arrive)
        gain = 0.0 if z == here else value - stay_value - km * FUEL_PKR_PER_KM
        options.append({"zone": z, "stay": z == here, "km": round(km, 1), "eta_min": round(eta),
                        "price_now": s["price"], "price_arrival": round(arrive, 2),
                        "predicted": s["predicted"], "riders_per_driver": round(s["requests"] / max(s["free"], 1), 1),
                        "ride_chance": round(chance, 2), "trip_fare_pkr": round(fare_pkr(AVG_TRIP_KM, arrive)),
                        "fuel_pkr": round(km * FUEL_PKR_PER_KM), "gain_pkr": round(gain),
                        "reachable": z == here or eta <= max_eta})
    options.sort(key=lambda o: (not o["reachable"], -o["gain_pkr"]))
    return options


def best_moves(options, min_gain=50, top=3):
    """Nearby zones worth driving to (gain at least min_gain PKR on the next trip)."""
    return [o for o in options if o["reachable"] and not o["stay"] and o["gain_pkr"] >= min_gain][:top]


def city_plan(latest_rows, forecast, free_cars_per_zone, rain_zones=(), max_eta=MAX_ETA_MIN, min_gain=50):
    """Moves of free drivers from zones with spare drivers to nearby zones that need drivers.
    free_cars_per_zone: zone -> free cars there right now (from the live car positions).
    Returns [{from, to, drivers, eta_min, gain_pkr, price_arrival}], biggest first."""
    state = _zone_state(latest_rows, forecast)
    need, spare = {}, {}
    for z, s in state.items():
        # a zone expected to surge needs drivers already now
        demand = s["requests"] * (1.25 if (s["predicted"] or 0) >= 1.8 else 1.0)
        need[z] = max(0.0, demand / TARGET_RATIO - s["free"])
        spare[z] = max(0.0, free_cars_per_zone.get(z, 0) - s["requests"] / TARGET_RATIO)
    candidates = []
    for src in ZONE_NAMES:
        if spare[src] < 1:
            continue
        c = ZONES[src]
        for o in driver_options(c["lat"], c["lon"], src, latest_rows, forecast, rain_zones, max_eta):
            if o["reachable"] and not o["stay"] and need[o["zone"]] >= 1 and o["gain_pkr"] >= min_gain:
                candidates.append((o["gain_pkr"], src, o))
    moves = []
    for gain, src, o in sorted(candidates, key=lambda c: -c[0]):
        n = int(min(spare[src], need[o["zone"]]))
        if n < 1:
            continue
        spare[src] -= n
        need[o["zone"]] -= n
        moves.append({"from": src, "to": o["zone"], "drivers": n, "eta_min": o["eta_min"], "gain_pkr": gain,
                      "price_arrival": o["price_arrival"]})
    return moves


def wait_or_book(price_now, predicted, km):
    """Rider advice from the forecast: list of (city minutes from now, expected price, fare) + a tip."""
    steps = []
    for minutes in (0, 15, 30, 45, 60):
        m = price_on_arrival(price_now, predicted, minutes)
        steps.append((minutes, round(m, 2), round(fare_pkr(km, max(m, 1.0)))))
    if predicted is None:
        return steps, "No forecast yet - the price shown is the price now."
    best = min(steps, key=lambda s: (s[2], s[0]))
    if steps[0][2] - best[2] >= 0.05 * steps[0][2]:
        pct = (steps[0][2] - best[2]) / steps[0][2] * 100
        return steps, (f"💡 Not in a hurry? Wait about {best[0]} city minutes (≈ {best[0]} real seconds) "
                       f"and pay about **{pct:.0f}% less** (PKR {steps[0][2] - best[2]:,} saved).")
    if steps[-1][2] - steps[0][2] >= 0.05 * steps[0][2]:
        return steps, "⚡ Book now: the price is expected to **rise** in the next city hour."
    return steps, "✅ The price is expected to stay about the same - book whenever you like."
