"""
Unit tests for the zone map, car positions, rain per zone and driver/rider advice (no Kafka needed).

  python tests/test_city.py        (or: python -m pytest tests/)
"""

import math
import os
import random
import sys

PROJECT_HOME = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(PROJECT_HOME, "simulator"))
sys.path.insert(0, os.path.join(PROJECT_HOME, "dashboard"))
import geo  # noqa: E402
from advisor import best_moves, city_plan, driver_options, fare_pkr, price_on_arrival, wait_or_book  # noqa: E402
from city_simulator import City, ConsoleSink, parse_args  # noqa: E402
from config import FARE_MIN_PKR, ZONE_NAMES, ZONES  # noqa: E402


def prices(**override):
    """Latest price rows: every zone calm (1.0x, 6 riders, 6 free drivers) unless overridden."""
    rows = []
    for z in ZONE_NAMES:
        m, req, free = override.get(z, (1.0, 6, 6))
        rows.append({"zone": z, "multiplier": m, "requests": req, "available_drivers": free})
    return rows


def test_zones_do_not_overlap_and_points_stay_inside():
    rng = random.Random(1)
    for z in ZONE_NAMES:
        assert geo.point_in_zone(ZONES[z]["lat"], ZONES[z]["lon"], z)
        for _ in range(300):
            lat, lon = geo.random_point(z, rng)
            assert geo.point_in_zone(lat, lon, z), z
            assert not any(geo.point_in_zone(lat, lon, o) for o in ZONE_NAMES if o != z)
            assert geo.zone_at(lat, lon) == z


def test_road_distance():
    a, b = ZONES["F-10"], ZONES["Saddar"]
    km = geo.road_km(a["lat"], a["lon"], b["lat"], b["lon"])
    assert abs(km - geo.haversine_km(a["lat"], a["lon"], b["lat"], b["lon"]) * 1.35) < 1e-9
    assert 14 < km < 17                                     # F-10 -> Saddar is about 15 km by road


def make_city(control=None):
    args = parse_args(["--dry-run", "--fast", "--control-file", "none", "--status-file", "none", "--no-price-feed"])
    city = City(args, start_time=0)
    if control:
        city.control.update(control)
    return city


def test_cars_move_along_their_route_and_park_in_zone():
    city = make_city()
    sink, now = ConsoleSink(quiet=True), 0.0
    seen_moving = 0
    while now < 120:
        city.step(now, 0.5, sink, None)
        now += 0.5
        for d in city.drivers:
            if d["status"] == "available":
                assert geo.point_in_zone(*d["spot"], d["zone"])
            elif d["status"] in ("on_trip", "repositioning"):
                seen_moving += 1
                leg = city.current_leg(d, now)
                lat, lon = city.position(d, now)
                lo_lat, hi_lat = sorted((leg["from"][0], leg["to"][0]))
                assert lo_lat - 1e-9 <= lat <= hi_lat + 1e-9      # on the straight line of the current leg
                assert d["legs"][-1]["end"] <= d["busy_until"]
    assert seen_moving > 0


def test_rain_only_in_chosen_zones():
    city = make_city({"weather": "rain", "rain_zones": ["G-9"], "rain_intensity": "heavy"})
    assert city.rain_effect("G-9")["demand"] == 1.8 and city.rain_effect("F-6")["demand"] == 1.0
    assert city.expected_requests("G-9", 13, 1) > 1.7 * make_city().expected_requests("G-9", 13, 1)
    assert city.expected_requests("F-6", 13, 1) == make_city().expected_requests("F-6", 13, 1)
    assert city.slow_factor("F-6", "G-9") == 1.3 and city.slow_factor("F-6", "F-7") == 1.0
    light = make_city({"weather": "rain", "rain_zones": ["G-9"], "rain_intensity": "light"})
    assert light.rain_effect("G-9")["demand"] == 1.4
    whole = make_city({"weather": "rain"})                 # old control files: rain = whole city
    assert all(whole.rain_effect(z)["demand"] == 1.8 for z in ZONE_NAMES)
    assert whole.target_online(13) < make_city().target_online(13)


def test_fare():
    assert fare_pkr(0.5, 1.0) == FARE_MIN_PKR             # minimum fare
    assert fare_pkr(10, 2.0) == 2 * fare_pkr(10, 1.0)      # surge multiplies the fare
    assert price_on_arrival(1.0, 2.0, 30) == 1.5            # half way to the 1-hour forecast
    assert price_on_arrival(1.4, None, 30) == 1.4


def test_driver_goes_to_nearby_surge_not_far_one():
    z = ZONES["G-9"]
    # G-9's neighbour F-10 surges, and far away DHA surges even more
    rows = prices(**{"F-10": (2.2, 40, 4), "DHA": (2.5, 60, 2), "G-9": (1.0, 2, 8)})
    opts = driver_options(z["lat"], z["lon"], "G-9", rows, {})
    best = best_moves(opts)
    assert best and best[0]["zone"] == "F-10"
    dha = next(o for o in opts if o["zone"] == "DHA")
    assert not dha["reachable"]                              # > 25 city minutes away
    assert next(o for o in opts if o["stay"])["gain_pkr"] == 0


def test_no_move_when_city_is_calm():
    z = ZONES["F-7"]
    assert best_moves(driver_options(z["lat"], z["lon"], "F-7", prices(), {})) == []


def test_city_plan_moves_spare_drivers_to_nearby_need():
    rows = prices(**{"Blue Area": (2.2, 45, 3), "F-7": (1.0, 3, 9)})
    moves = city_plan(rows, {}, {"F-7": 9, "Blue Area": 3})
    assert moves and moves[0]["from"] == "F-7" and moves[0]["to"] == "Blue Area"
    assert sum(m["drivers"] for m in moves if m["from"] == "F-7") <= 9 - 1      # F-7 keeps drivers for its riders


def test_rider_wait_advice():
    steps, tip = wait_or_book(2.0, 1.2, 10)
    assert steps[0][1] == 2.0 and steps[-1][1] == 1.2 and "less" in tip
    _, tip = wait_or_book(1.0, 1.8, 10)
    assert "rise" in tip
    _, tip = wait_or_book(1.3, 1.3, 10)
    assert "same" in tip
    assert math.isclose(steps[2][1], 1.6)


if __name__ == "__main__":
    tests = [(n, f) for n, f in sorted(globals().items()) if n.startswith("test_")]
    failed = 0
    for name, fn in tests:
        try:
            fn()
            print(f"✅ {name}")
        except AssertionError as e:
            failed += 1
            print(f"❌ {name} {e}")
    print(f"\n{len(tests) - failed}/{len(tests)} tests passed")
    sys.exit(1 if failed else 0)
