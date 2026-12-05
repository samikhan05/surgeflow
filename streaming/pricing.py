"""
SurgeFlow - pricing rule and an exact (non-Spark) window counter.

Both are plain Python so they can be shared by:
  - streaming/surge_engine.py   (the real Spark engine)
  - ml/generate_history.py      (fast offline city simulation for training data)
  - tests/                      (batch recount = "ground truth" for the correctness test)

Using the SAME code everywhere means the offline results and the live engine always agree.
"""

import json
import os
import sys
import time

PROJECT_HOME = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(PROJECT_HOME, "simulator"))
from config import HEARTBEAT_SEC, ZONE_NAMES  # noqa: E402


def status_of(multiplier):
    return "normal" if multiplier < 1.2 else ("busy" if multiplier < 1.8 else "surge")


class SurgePricer:
    """
    ratio  = ride requests in window / average free drivers in window
    target = 1 + sensitivity * (ratio - threshold)        (never below 1.0x, never above cap)
    price  = previous + alpha * (target - previous)       (smoothing -> no sudden jumps)
    shown  = price rounded to 0.1, but only changed when it moved at least `deadband`
             away from what riders see now               (no flickering between 1.3x and 1.4x)

    Why threshold = 4: one 60 s window = one city HOUR of requests (the city clock runs 60x faster).
    A driver finishes a trip in ~20-30 city minutes, so a free driver can easily serve 2-4 requests
    per city hour. Calibrated with ml/generate_history.py: below ~4 requests per free driver,
    riders are matched quickly and almost nobody cancels.
    """

    def __init__(self, threshold=4.0, sensitivity=0.25, alpha=0.5, cap=2.5, deadband=0.15,
                 state_file=None, max_state_age_sec=300):
        self.threshold, self.sensitivity, self.alpha, self.cap = threshold, sensitivity, alpha, cap
        self.deadband = deadband
        self.state_file = state_file
        self.max_state_age_sec = max_state_age_sec
        self.current = {z: 1.0 for z in ZONE_NAMES}     # smoothed price (exact)
        self.shown = {z: 1.0 for z in ZONE_NAMES}       # price riders see (rounded, dead-band)
        self._load_state()

    def _load_state(self):
        """After a crash, continue from the last smoothed prices - but only if they are recent.
        Prices from hours ago say nothing about the city now, so then we start fresh at 1.0x."""
        if not (self.state_file and os.path.exists(self.state_file)):
            return
        try:
            with open(self.state_file) as f:
                saved = json.load(f)
        except (OSError, json.JSONDecodeError):
            return
        age = time.time() - saved.get("saved_at", 0)
        if age > self.max_state_age_sec:
            print(f"ℹ️  Saved prices are {age / 60:.0f} min old - starting fresh at 1.0x")
            return
        self.current.update({z: float(v) for z, v in saved.get("prices", {}).items() if z in self.current})
        self.shown.update({z: float(v) for z, v in saved.get("shown", {}).items() if z in self.shown})
        print(f"♻️  Restored last prices from {self.state_file} ({age:.0f}s old)")

    def save_state(self):
        if self.state_file:
            tmp = self.state_file + ".tmp"
            with open(tmp, "w") as f:
                json.dump({"saved_at": time.time(), "prices": self.current, "shown": self.shown}, f)
            os.replace(tmp, self.state_file)

    def target(self, requests, drivers):
        """Price the window would get WITHOUT smoothing. Returns (ratio, target, was_capped)."""
        ratio = requests / max(drivers, 1.0) if requests else 0.0
        raw = max(1.0, 1.0 + self.sensitivity * (ratio - self.threshold))
        return ratio, min(raw, self.cap), raw > self.cap

    def price(self, zone, requests, drivers):
        ratio, target, capped = self.target(requests, drivers)
        prev = self.current.get(zone, 1.0)
        smoothed = min(max(prev + self.alpha * (target - prev), 1.0), self.cap)
        self.current[zone] = smoothed
        multiplier = self.shown.get(zone, 1.0)
        if abs(smoothed - multiplier) >= self.deadband or (target == 1.0 and smoothed < 1.05):
            multiplier = round(smoothed, 1)              # moved enough (or demand is gone) -> update
            self.shown[zone] = multiplier
        return {
            "ratio": round(ratio, 3),
            "target_multiplier": round(target, 2),   # price without smoothing (for the stability analysis)
            "smoothed_multiplier": round(smoothed, 3),  # after smoothing, before rounding / dead-band
            "multiplier": multiplier,                 # price shown to riders
            "capped": capped,
            "status": status_of(multiplier),
        }


def window_ends(event_time_ms, window_ms, slide_ms):
    """All sliding windows an event belongs to, given by their END time.
    Same rule as Spark's window(): windows are aligned to the epoch, [start, end)."""
    first = (event_time_ms // slide_ms + 1) * slide_ms
    return range(first, first + window_ms, slide_ms)


class ExactWindowCounter:
    """
    Exact version of what the Spark engine computes, for one machine and small data:
      requests          = number of ride_request events in (zone, window)
      available_drivers = average number of free drivers in the window
                        = (available heartbeats) * HEARTBEAT_SEC / window length
      total_drivers     = distinct drivers that reported from the zone
    Duplicates (same event_id) are counted once.
    """

    def __init__(self, window_sec=60, slide_sec=10, heartbeat_sec=HEARTBEAT_SEC):
        self.window_ms, self.slide_ms = window_sec * 1000, slide_sec * 1000
        self.hb_factor = heartbeat_sec / window_sec
        self.win = {}           # (zone, end_ms) -> counters
        self.seen_ids = set()

    def add(self, e):
        if e["event_id"] in self.seen_ids:
            return
        self.seen_ids.add(e["event_id"])
        for end in window_ends(e["event_time_ms"], self.window_ms, self.slide_ms):
            w = self.win.setdefault((e["zone"], end), {"requests": 0, "avail_hb": 0, "drivers": set(),
                                                         "city_hour": None, "hour_t": -1})
            if e["event_type"] == "ride_request":
                w["requests"] += 1
            else:
                w["drivers"].add(e["driver_id"])
                if e.get("status") == "available":
                    w["avail_hb"] += 1
            if e.get("city_hour") is not None and e["event_time_ms"] >= w["hour_t"]:
                w["city_hour"], w["hour_t"] = e["city_hour"], e["event_time_ms"]

    def counts(self, zone, end_ms, pop=False):
        w = self.win.pop((zone, end_ms), None) if pop else self.win.get((zone, end_ms))
        if not w:
            return {"requests": 0, "available_drivers": 0.0, "total_drivers": 0, "city_hour": None}
        return {"requests": w["requests"],
                "available_drivers": round(w["avail_hb"] * self.hb_factor, 1),
                "total_drivers": len(w["drivers"]),
                "city_hour": w["city_hour"]}

    def forget_before(self, end_ms):
        for key in [k for k in self.win if k[1] < end_ms]:
            del self.win[key]
        if len(self.seen_ids) > 2_000_000:      # keep memory bounded on very long runs
            self.seen_ids.clear()
