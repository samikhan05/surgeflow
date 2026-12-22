"""
Unit/integration tests for the FastAPI backend bridge (api/server.py).
Run: python tests/test_api.py
"""

import os
import sys

PROJECT_HOME = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_HOME)

from api.server import (  # noqa: E402
    get_driver_advice,
    get_history,
    get_results,
    get_rider_quote,
    get_state,
    get_zones,
)


def test_zones_endpoint():
    res = get_zones()
    assert len(res["zones"]) == 10
    for z in res["zones"]:
        assert "polygon" in z and len(z["polygon"]) > 3


def test_state_endpoint():
    res = get_state()
    assert "control" in res
    assert "zones" in res
    assert "cars" in res


def test_history_endpoint():
    res = get_history("Blue Area")
    assert res["zone"] == "Blue Area"
    assert isinstance(res["series"], list)


def test_driver_advice_endpoint():
    res = get_driver_advice(driver_id=None, zone="Blue Area")
    if "error" not in res:
        assert res["here"] == "Blue Area"
        assert len(res["all_options"]) == 10


def test_rider_quote_endpoint():
    res = get_rider_quote(pickup="Blue Area", dropoff="F-6")
    if "error" not in res:
        assert res["pickup"] == "Blue Area"
        assert res["dropoff"] == "F-6"
        assert res["fare_pkr"] >= res["min_pkr"]


def test_results_endpoint():
    res = get_results()
    assert "ml" in res


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
            print(f"  ✓ {name}")
    print("✅ All API tests passed")
