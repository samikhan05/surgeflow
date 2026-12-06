"""
Unit tests for the pricing rule and the exact window counter (no Kafka or Spark needed).

  python tests/test_pricing.py        (or: python -m pytest tests/)
"""

import json
import os
import sys
import tempfile
import time

PROJECT_HOME = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(PROJECT_HOME, "streaming"))
sys.path.insert(0, os.path.join(PROJECT_HOME, "ml"))
from pricing import ExactWindowCounter, SurgePricer, status_of, window_ends  # noqa: E402


def test_no_surge_when_supply_is_enough():
    p = SurgePricer()
    r = p.price("F-6", requests=12, drivers=6)          # ratio 2 < threshold 4
    assert r["target_multiplier"] == 1.0 and r["multiplier"] == 1.0 and r["status"] == "normal"


def test_target_formula_and_cap():
    p = SurgePricer(threshold=4, sensitivity=0.25, cap=2.5)
    assert p.target(24, 4)[1] == 1.5                     # ratio 6 -> 1 + 0.25 * 2
    ratio, target, capped = p.target(500, 2)             # extreme demand
    assert target == 2.5 and capped
    assert p.target(0, 0) == (0.0, 1.0, False)           # empty zone
    assert p.target(10, 0)[0] == 10                      # no free driver: divide by 1, not by 0


def test_smoothing_moves_halfway():
    p = SurgePricer(alpha=0.5, deadband=0)
    p.price("G-9", 40, 4)                                # target 2.5 -> smoothed 1.75
    assert abs(p.current["G-9"] - 1.75) < 1e-9
    for _ in range(20):
        p.price("G-9", 40, 4)
    assert p.price("G-9", 40, 4)["multiplier"] == 2.5    # converges to the target, never above cap


def test_deadband_stops_flicker():
    p = SurgePricer(alpha=1.0, deadband=0.15)
    assert p.price("I-8", 24, 4)["multiplier"] == 1.5    # big move -> shown
    assert p.price("I-8", 25, 4)["multiplier"] == 1.5    # target 1.5625: too small a move -> unchanged
    assert p.price("I-8", 28, 4)["multiplier"] == 1.8    # target 1.75: moved >= 0.15 -> updated
    assert p.price("I-8", 0, 4)["multiplier"] == 1.0     # demand gone -> back to normal at once


def test_status_bands():
    assert [status_of(m) for m in (1.0, 1.1, 1.2, 1.7, 1.8, 2.5)] == \
        ["normal", "normal", "busy", "busy", "surge", "surge"]


def test_state_restore_only_if_recent():
    with tempfile.TemporaryDirectory() as d:
        path = os.path.join(d, "state.json")
        p = SurgePricer(state_file=path)
        p.price("Saddar", 60, 4)
        p.save_state()
        assert SurgePricer(state_file=path).current["Saddar"] > 1.0          # fresh state is restored
        with open(path) as f:
            saved = json.load(f)
        saved["saved_at"] = time.time() - 3600
        with open(path, "w") as f:
            json.dump(saved, f)
        assert SurgePricer(state_file=path).current["Saddar"] == 1.0         # 1 hour old -> ignored


def test_window_ends_match_spark_sliding_windows():
    # event at 15 s belongs to the six 60 s windows that end at 20, 30, ..., 70 s
    assert list(window_ends(15_000, 60_000, 10_000)) == [20_000, 30_000, 40_000, 50_000, 60_000, 70_000]
    # event exactly on a boundary belongs to the window that STARTS there: [start, end)
    assert list(window_ends(20_000, 60_000, 10_000))[0] == 30_000


def test_counter_ignores_duplicates_and_converts_heartbeats():
    c = ExactWindowCounter(window_sec=60, slide_sec=10, heartbeat_sec=5)
    req = {"event_id": "a", "event_type": "ride_request", "zone": "DHA", "event_time_ms": 1_000}
    c.add(req)
    c.add(dict(req))                                     # duplicate
    for i in range(12):                                  # one driver free for the whole minute (12 x 5 s)
        c.add({"event_id": f"h{i}", "event_type": "driver_location", "driver_id": "D1", "zone": "DHA",
               "status": "available", "event_time_ms": i * 5_000})
    w = c.counts("DHA", 60_000)
    assert w["requests"] == 1 and w["available_drivers"] == 1.0 and w["total_drivers"] == 1


def test_forecast_label_is_the_future():
    import pandas as pd
    from features import HORIZON_STEPS, SLIDE_MS, build_features
    rows = [{"zone": "F-7", "window_end_ms": i * SLIDE_MS, "city_hour": 8.0, "requests": i, "available_drivers": 5,
             "ratio": 1, "target_multiplier": 1, "smoothed_multiplier": 1, "multiplier": 1 + i / 100, "status": "normal"}
            for i in range(20)]
    f = build_features(pd.DataFrame(rows), with_label=True)
    r = f[f["window_end_ms"] == 5 * SLIDE_MS].iloc[0]
    assert abs(r["y"] - (1 + (5 + HORIZON_STEPS) / 100)) < 1e-9          # label = price 6 windows later
    assert abs(r["multiplier_lag1"] - 1.04) < 1e-9                       # lag = the past, never the future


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
