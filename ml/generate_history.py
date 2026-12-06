"""
SurgeFlow - generate price history quickly (for training the forecast model)

Runs the SAME city simulator and the SAME pricing rule as the live system, but in one process and
much faster than real time (no Kafka, no Spark, no sleeping). Every 10 s of city time the windows
are priced exactly like the engine does, and the prices are fed back into the city, so riders and
drivers react to surge just like in the live system.

Random scenarios (rain, special events) are switched on and off so the model sees many situations.
The output has the same columns as output/prices.csv (+ weather/event columns for analysis only;
the model never uses them because the live engine does not know the weather either).

  python ml/generate_history.py --days 6 --out data/history.csv
"""

import argparse
import csv
import os
import random
import sys
import time

PROJECT_HOME = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(PROJECT_HOME, "simulator"))
sys.path.insert(0, os.path.join(PROJECT_HOME, "streaming"))
from city_simulator import City, parse_args as sim_args  # noqa: E402
from config import ZONE_NAMES, ZONES  # noqa: E402
from pricing import ExactWindowCounter, SurgePricer  # noqa: E402

FIELDS = ["zone", "lat", "lon", "window_start_ms", "window_end_ms", "city_hour", "requests", "available_drivers",
          "total_drivers", "ratio", "target_multiplier", "smoothed_multiplier", "multiplier", "capped", "status",
          "weather", "event_zone", "drivers_online", "drivers_free", "drivers_moving", "cancelled_total",
          "declined_total"]


class CounterSink:
    """Instead of Kafka: events go straight into the exact window counter."""
    failed = 0

    def __init__(self, counter):
        self.counter = counter

    def send(self, topic, key, event):
        self.counter.add(dict(event))


class ScenarioScheduler:
    """Every city hour, maybe start/stop rain or a special event (like real life, but more often)."""

    def __init__(self, rng, rain_prob, event_prob):
        self.rng, self.rain_prob, self.event_prob = rng, rain_prob, event_prob
        self.rain_left = 0
        self.rain_zones, self.rain_intensity = [], "heavy"
        self.event_left = 0
        self.event_zone = None

    def next_hour(self, hour):
        if self.rain_left > 0:
            self.rain_left -= 1
        elif self.rng.random() < self.rain_prob:
            self.rain_left = self.rng.randint(1, 4)
            # half of the showers cover the whole city, the others only a few neighbouring zones
            self.rain_zones = [] if self.rng.random() < 0.5 else self.rng.sample(ZONE_NAMES, self.rng.randint(2, 5))
            self.rain_intensity = self.rng.choice(["light", "heavy"])
        if self.event_left > 0:
            self.event_left -= 1
            if self.event_left == 0:
                self.event_zone = None
        elif 10 <= hour <= 21 and self.rng.random() < self.event_prob:
            self.event_left = self.rng.randint(2, 3)
            self.event_zone = self.rng.choice(ZONE_NAMES)
        return {"weather": "rain" if self.rain_left > 0 else "clear", "rain_zones": self.rain_zones,
                "rain_intensity": self.rain_intensity, "event_zone": self.event_zone}


def run(days, seed, out, rain_prob=0.08, event_prob=0.06, scenarios=True, window_sec=60, slide_sec=10,
        verbose=True, extra_sim_args=(), pricer_kwargs=None):
    args = sim_args(["--dry-run", "--fast", "--control-file", "none", "--status-file", "none",
                     "--seed", str(seed), *extra_sim_args])
    start = (int(time.time()) // slide_sec) * slide_sec
    city = City(args, start_time=start)
    counter = ExactWindowCounter(window_sec, slide_sec, args.heartbeat_sec)
    sink = CounterSink(counter)
    pricer = SurgePricer(**(pricer_kwargs or {}))
    sched = ScenarioScheduler(random.Random(seed + 1), rain_prob, event_prob)

    sim_seconds = days * args.day_minutes * 60
    slide_ms, win_ms = slide_sec * 1000, window_sec * 1000
    next_end_ms = (start // slide_sec + 1) * slide_sec * 1000 + win_ms      # first full window
    next_hour_at = start
    os.makedirs(os.path.dirname(out) or ".", exist_ok=True)
    rows = 0
    t0 = time.time()
    with open(out, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS)
        w.writeheader()
        now = start
        while now - start < sim_seconds:
            if scenarios and now >= next_hour_at:
                city.base_control.update(sched.next_hour(city.sim_hour(now)))
                city.control.update(city.base_control)
                next_hour_at += city.real_sec_per_sim_hour
            city.step(now, args.tick, sink, None)
            now += args.tick

            # price every window that is complete (event clock passed window end)
            while next_end_ms <= now * 1000:
                dc = city.driver_counts()
                city_info = {"weather": city.control["weather"], "event_zone": city.control["event_zone"] or "",
                             "drivers_online": len(city.drivers) - dc["offline"], "drivers_free": dc["available"],
                             "drivers_moving": dc["repositioning"], "cancelled_total": city.stats["cancelled"],
                             "declined_total": city.stats["declined"]}
                for zone in ZONE_NAMES:
                    c = counter.counts(zone, next_end_ms, pop=True)
                    p = pricer.price(zone, c["requests"], c["available_drivers"])
                    w.writerow({"zone": zone, "lat": ZONES[zone]["lat"], "lon": ZONES[zone]["lon"],
                                "window_start_ms": next_end_ms - win_ms, "window_end_ms": next_end_ms,
                                "city_hour": c["city_hour"] if c["city_hour"] is not None
                                else round(city.sim_hour(next_end_ms / 1000), 3),
                                **{k: c[k] for k in ("requests", "available_drivers", "total_drivers")},
                                **p, **city_info})
                    city.set_price(zone, p["multiplier"], now)
                    rows += 1
                counter.forget_before(next_end_ms)
                next_end_ms += slide_ms
    if verbose:
        s = city.stats
        print(f"✅ {days} city days -> {rows} rows in {out} ({time.time() - t0:.0f}s) | requests={s['requests']} "
              f"declined={s['declined']} matched={s['matched']} cancelled={s['cancelled']}")
    return out


def main():
    p = argparse.ArgumentParser(description="Generate surge price history offline (fast)")
    p.add_argument("--days", type=float, default=6, help="city days to simulate")
    p.add_argument("--seed", type=int, default=7)
    p.add_argument("--out", default="data/history.csv")
    p.add_argument("--no-scenarios", action="store_true", help="no random rain / events")
    a = p.parse_args()
    os.chdir(PROJECT_HOME)
    run(a.days, a.seed, a.out, scenarios=not a.no_scenarios)


if __name__ == "__main__":
    main()
