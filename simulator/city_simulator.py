"""
SurgeFlow - City Simulator
Simulates riders and drivers in Islamabad and streams events into Kafka.

  ride-requests     : a rider asks for a ride in a zone (and sees the current price)
  driver-locations  : every online driver reports zone + status every few seconds

Realistic behaviour:
  - daily demand pattern per zone type (office / residential / commercial)
  - daily driver supply pattern: few drivers online at night, many in rush hours (driver shifts)
  - a city clock that runs faster than real time (default: 1 day = 24 real minutes)
  - trips and empty drives take time based on the real distance between zones
  - riders see the surge price: some decline when it is high; accepted riders wait for a driver
    and cancel if nobody comes in a few minutes
  - idle drivers look at the surge map and drive towards zones with higher prices
    (this closes the loop: surge pricing pulls supply to where demand is)
  - every car has a real position: it parks at a spot in its zone, drives to the rider's pickup point,
    then to the drop-off point (straight line). Heartbeats carry the current route leg, so the
    dashboard can move the cars smoothly on the map between heartbeats.
  - weather (rain in the whole city or only in some zones), special events, rush-hour override
    via runtime/control.json
  - test features: late events, duplicate events, adjustable event rate

Examples:
  python simulator/city_simulator.py                      # normal run, sends to Kafka
  python simulator/city_simulator.py --dry-run            # print events, no Kafka
  python simulator/city_simulator.py --rate-scale 10      # 10x more ride requests
  python simulator/city_simulator.py --late-pct 10 --dup-pct 5
  python simulator/city_simulator.py --record data/run1.jsonl   # also save every event
"""

import argparse
import json
import math
import os
import random
import sys
import threading
import time
import uuid
import warnings
from collections import deque

import numpy as np

from config import (CITY_SPEED_KMH, CONTROL_FILE, DEFAULT_CONTROL, DEMAND_PROFILES, DRIVER_SUPPLY,
                    EVENT_DEMAND_BOOST, HEARTBEAT_SEC, KAFKA_BOOTSTRAP, PICKUP_MIN, PRICE_ELASTICITY,
                    RIDER_PATIENCE_MIN, SAME_ZONE_TRIP_KM, STATUS_FILE, TOPIC_DRIVERS,
                    TOPIC_PRICES, TOPIC_REQUESTS, WEATHER, ZONE_NAMES, ZONES)
from geo import interpolate, random_point, road_km

PROJECT_HOME = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
warnings.filterwarnings("ignore", message=".*does not implement kafka.serializer.*")   # kafka-python 3 notice


# ----------------------------------------------------------------------------------
# Helpers
# ----------------------------------------------------------------------------------
def daily_curve(profile, hour):
    """Smooth daily pattern: night level + 'bumps' around peak hours (works for demand and supply)."""
    value = profile["night"]
    for peak, height, width in profile["bumps"]:
        diff = min(abs(hour - peak), 24 - abs(hour - peak))      # circular distance on the clock
        value += height * math.exp(-(diff ** 2) / (2 * width ** 2))
    return value


def demand_multiplier(zone_type, hour):
    """How busy a zone type is at a given hour (0-24)."""
    return daily_curve(DEMAND_PROFILES[zone_type], hour)


def supply_share(hour):
    """Share of all drivers that are online at a given hour (0-1)."""
    return min(1.0, daily_curve(DRIVER_SUPPLY, hour))


# Road distance between zone centres in km (straight line x ROAD_FACTOR, see geo.road_km)
ROAD_KM = {a: {b: road_km(ZONES[a]["lat"], ZONES[a]["lon"], ZONES[b]["lat"], ZONES[b]["lon"]) for b in ZONE_NAMES}
           for a in ZONE_NAMES}


def project_path(path):
    """Relative paths are relative to the project folder, so the simulator works from any directory."""
    if not path or path.lower() == "none":
        return None
    return path if os.path.isabs(path) else os.path.join(PROJECT_HOME, path)


def load_control(path, base, cached, cached_mtime):
    """Re-read the control file only when it changes.
    base = settings from the command line; the file only overrides the keys it contains."""
    if path is None:
        return cached, cached_mtime
    try:
        mtime = os.path.getmtime(path)
        if mtime == cached_mtime:
            return cached, cached_mtime
        with open(path) as f:
            data = json.load(f)
        merged = dict(base)
        merged.update({k: v for k, v in data.items() if k in base})
        return merged, mtime
    except FileNotFoundError:
        return dict(base), None          # no control file -> command-line settings
    except json.JSONDecodeError:
        return cached, cached_mtime      # file half-written -> keep last good settings


# ----------------------------------------------------------------------------------
# Output sinks: Kafka or console
# ----------------------------------------------------------------------------------
class KafkaSink:
    """Sends events to Kafka. If Kafka is down, events are kept in a local buffer (like a phone app
    that is offline) and sent later IN ORDER, so nothing is lost during a short broker outage."""

    def __init__(self, bootstrap, max_buffer=500_000):
        from kafka import KafkaProducer
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap,
            key_serializer=lambda k: k.encode("utf-8"),
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            linger_ms=20,          # small batching for throughput
            acks=1,
            retries=5,
            max_block_ms=3000,     # don't freeze for a minute if Kafka is down
        )
        self.buffer = deque(maxlen=max_buffer)   # (topic, key, value) waiting for Kafka
        self.lock = threading.Lock()
        self.offline = False
        self.failed = 0            # send attempts that failed (event was buffered, not lost)
        self.dropped = 0           # events lost because the buffer was full
        self.buffered_total = 0
        threading.Thread(target=self._drain_loop, daemon=True).start()

    def _go_offline(self, item):
        with self.lock:
            if not self.offline:
                print("⚠️  Kafka unreachable - buffering events locally")
            self.offline = True
            if len(self.buffer) == self.buffer.maxlen:
                self.dropped += 1
            self.buffer.append(item)
            self.buffered_total += 1
            self.failed += 1

    def send(self, topic, key, value):
        item = (topic, key, dict(value))
        with self.lock:
            if self.offline:                       # keep order: new events wait behind the buffer
                if len(self.buffer) == self.buffer.maxlen:
                    self.dropped += 1
                self.buffer.append(item)
                self.buffered_total += 1
                return
        try:
            self.producer.send(topic, key=key, value=value).add_errback(lambda _e: self._go_offline(item))
        except Exception:
            self._go_offline(item)

    def _drain_loop(self):
        """Background thread: when offline, test Kafka every 2 s and send the buffer when it is back."""
        while True:
            time.sleep(2)
            if not self.offline:
                continue
            with self.lock:
                first = self.buffer[0] if self.buffer else None
            if first is None:
                self.offline = False
                continue
            try:
                self.producer.send(first[0], key=first[1], value=first[2]).get(timeout=5)   # Kafka back?
            except Exception:
                continue
            sent = 1
            with self.lock:
                self.buffer.popleft()
                while self.buffer:
                    t, k, v = self.buffer.popleft()
                    try:
                        self.producer.send(t, key=k, value=v)
                        sent += 1
                    except Exception:
                        self.buffer.appendleft((t, k, v))
                        break
                if not self.buffer:
                    self.offline = False
            self.producer.flush(timeout=30)
            if not self.offline:
                print(f"✅ Kafka is back - {sent} buffered events delivered")

    def close(self):
        for _ in range(15):                          # give the buffer a chance to drain
            if not self.offline:
                break
            time.sleep(1)
        try:
            self.producer.flush(timeout=10)
            self.producer.close(timeout=10)
        except Exception:
            pass


class ConsoleSink:
    def __init__(self, quiet=False):
        self.quiet = quiet
        self.failed = 0

    def send(self, topic, key, value):
        if not self.quiet:
            print(f"[{topic}] {json.dumps(value)}")

    def close(self):
        pass


class LivePriceFeed:
    """Background thread that reads the surge-prices topic, like the rider/driver app showing prices."""

    def __init__(self, bootstrap, city):
        self.bootstrap, self.city = bootstrap, city
        self.latest_end = {}
        threading.Thread(target=self._run, daemon=True).start()

    def _run(self):
        while True:
            try:
                from kafka import KafkaConsumer
                consumer = KafkaConsumer(TOPIC_PRICES, bootstrap_servers=self.bootstrap,
                                         auto_offset_reset="latest", enable_auto_commit=False,
                                         value_deserializer=lambda v: json.loads(v.decode("utf-8")))
                for msg in consumer:
                    p = msg.value
                    if p.get("window_end_ms", 0) >= self.latest_end.get(p["zone"], 0):
                        self.latest_end[p["zone"]] = p["window_end_ms"]
                        self.city.set_price(p["zone"], float(p["multiplier"]), time.time())
            except Exception:
                time.sleep(5)     # Kafka down -> retry


# ----------------------------------------------------------------------------------
# The city
# ----------------------------------------------------------------------------------
class City:
    def __init__(self, args, start_time=None):
        self.args = args
        self.rng = np.random.default_rng(args.seed)
        random.seed(args.seed)

        # City clock: how many real seconds = 1 simulated hour / minute
        self.real_sec_per_sim_hour = args.day_minutes * 60 / 24
        self.real_sec_per_sim_min = self.real_sec_per_sim_hour / 60
        self.start_real = start_time if start_time is not None else time.time()
        now = self.start_real

        self.base_control = dict(DEFAULT_CONTROL)
        self.base_control.update({"rate_scale": args.rate_scale, "late_pct": args.late_pct, "dup_pct": args.dup_pct})
        self.control = dict(self.base_control)
        self.control_path = project_path(args.control_file)
        self._control_mtime = None
        self.control, self._control_mtime = load_control(self.control_path, self.base_control,
                                                         self.control, self._control_mtime)

        # Drivers: each has a home zone (spread by driver_share). Only part of them are online at the start.
        shares = np.array([ZONES[z]["driver_share"] for z in ZONE_NAMES], dtype=float)
        homes = self.rng.choice(ZONE_NAMES, size=args.drivers, p=shares / shares.sum())
        self.home_count = {z: int((homes == z).sum()) for z in ZONE_NAMES}
        n_online = self.target_online(self.sim_hour(now))
        online_ids = set(random.sample(range(args.drivers), n_online))
        self.drivers = []
        for i, home in enumerate(homes):
            self.drivers.append({
                "id": f"D{i:04d}",
                "home": str(home),
                "zone": str(home),
                "status": "available" if i in online_ids else "offline",
                "busy_until": 0.0,
                "dest": None,
                "spot": random_point(str(home)),   # where the car is parked while free
                "legs": [],                        # route while busy: [{from, to, start, end}, ...]
                # stagger heartbeats so drivers don't all report at the same second
                "next_hb": now + random.uniform(0, args.heartbeat_sec),
            })
        self._shift_budget = 0.0

        # Prices the riders/drivers currently see (updated from the surge-prices topic)
        self.prices = {z: 1.0 for z in ZONE_NAMES}
        self.prices_at = 0.0
        # Riders waiting for a driver: zone -> queue of (give-up time, pickup point)
        self.waiting = {z: deque() for z in ZONE_NAMES}
        self.stats = {"requests": 0, "accepted": 0, "declined": 0, "matched": 0, "cancelled": 0,
                      "driver_events": 0, "late": 0, "dups": 0, "sent": 0}

    # ---- clock ----
    def sim_hour(self, t):
        if self.control.get("fixed_hour") is not None:
            return float(self.control["fixed_hour"]) % 24
        elapsed_hours = (t - self.start_real) / self.real_sec_per_sim_hour
        return (self.args.start_hour + elapsed_hours) % 24

    # ---- prices seen by riders and drivers ----
    def set_price(self, zone, multiplier, at):
        self.prices[zone] = multiplier
        self.prices_at = at

    def price_of(self, zone, now):
        # if the pricing engine is silent for a minute, apps fall back to the normal fare
        return self.prices[zone] if now - self.prices_at < 60 else 1.0

    # ---- weather ----
    def rain_effect(self, zone):
        """Weather effects in one zone. Rain only counts where it rains (rain_zones empty = whole city)."""
        c = self.control
        if c.get("weather") != "rain":
            return WEATHER["clear"]
        zones = c.get("rain_zones") or []
        if zones and zones != "all" and zone not in zones:
            return WEATHER["clear"]
        return WEATHER["light_rain" if c.get("rain_intensity") == "light" else "rain"]

    def is_raining(self, zone):
        return self.rain_effect(zone) is not WEATHER["clear"]

    # ---- travel ----
    @staticmethod
    def drive_minutes(km, trip_time=1.0):
        return km / CITY_SPEED_KMH * 60 * trip_time

    def slow_factor(self, origin, dest):
        """Traffic is slower if it rains where the trip starts or ends."""
        return max(self.rain_effect(origin)["trip_time"], self.rain_effect(dest)["trip_time"])

    def trip_parts(self, origin, dest):
        """Real seconds for (driving to the rider, driving the trip, drop-off/payment)."""
        km = ROAD_KM[origin][dest] if origin != dest else random.uniform(*SAME_ZONE_TRIP_KM)
        slow = self.slow_factor(origin, dest)
        pickup = random.uniform(*PICKUP_MIN)
        drive = self.drive_minutes(km, slow) * random.uniform(0.9, 1.2)
        return pickup * self.real_sec_per_sim_min, drive * self.real_sec_per_sim_min, 2 * self.real_sec_per_sim_min

    def travel_seconds(self, origin, dest):
        return self.drive_minutes(ROAD_KM[origin][dest], self.slow_factor(origin, dest)) * self.real_sec_per_sim_min

    # ---- demand & supply ----
    def expected_requests(self, zone, hour, dt):
        z = ZONES[zone]
        rate = z["base_rate"] * demand_multiplier(z["type"], hour)
        rate *= self.rain_effect(zone)["demand"]
        if self.control.get("event_zone") == zone:
            rate *= EVENT_DEMAND_BOOST
        return rate * float(self.control["rate_scale"]) * dt

    def target_online(self, hour):
        """Drivers that want to work now. In rainy zones some drivers stay home."""
        share = supply_share(hour)
        total = sum(n * min(1.0, max(0.1, share * self.rain_effect(z)["supply"]))
                    for z, n in self.home_count.items())
        return int(round(total))

    def pick_destination(self, origin, hour):
        """Mornings -> offices/commercial, evenings -> residential. Closer zones are more likely."""
        weights = []
        for z in ZONE_NAMES:
            t = ZONES[z]["type"]
            if 6 <= hour < 11:
                w = 2.5 if t == "office" else (1.5 if t == "commercial" else 0.6)
            elif 16 <= hour < 22:
                w = 2.0 if t == "residential" else 0.8
            else:
                w = 1.0
            weights.append(w / (1 + ROAD_KM[origin][z] / 10))
        return random.choices(ZONE_NAMES, weights=weights)[0]

    # ---- events ----
    def make_event_time(self, now):
        """Most events are 'on time'. Some are made late on purpose for testing."""
        if random.random() * 100 < float(self.control["late_pct"]):
            self.stats["late"] += 1
            return now - random.uniform(self.args.late_min_sec, self.args.late_max_sec), True
        return now, False

    def emit(self, sink, recorder, topic, key, event):
        copies = 1
        if random.random() * 100 < float(self.control["dup_pct"]):
            copies = 2                  # same event_id sent twice = duplicate
            self.stats["dups"] += 1
        for _ in range(copies):
            event["produced_at_ms"] = int(time.time() * 1000)
            sink.send(topic, key, event)
            if recorder:
                recorder.write(json.dumps({"topic": topic, **event}) + "\n")
            self.stats["sent"] += 1

    # ---- car positions ----
    @staticmethod
    def current_leg(d, t):
        """The route leg the driver is on at time t (or the next one if waiting, e.g. at pickup)."""
        for leg in d["legs"]:
            if t <= leg["end"]:
                return leg
        return d["legs"][-1] if d["legs"] else None

    def position(self, d, t):
        leg = self.current_leg(d, t)
        if leg is None:
            return d["spot"]
        return interpolate(leg["from"], leg["to"], (t - leg["start"]) / max(leg["end"] - leg["start"], 1e-6))

    def heartbeat(self, d, now, sink, recorder):
        t, is_late = self.make_event_time(now)
        lat, lon = self.position(d, t)
        event = {
            "event_id": str(uuid.uuid4()),
            "event_type": "driver_location",
            "driver_id": d["id"],
            "zone": d["zone"],
            "status": d["status"],
            "lat": round(lat, 6), "lon": round(lon, 6),
            "event_time_ms": int(t * 1000),
            "city_hour": round(self.sim_hour(t), 3),
            "is_late": is_late,
        }
        leg = self.current_leg(d, t) if d["status"] in ("on_trip", "repositioning") else None
        if leg is not None:
            # extra fields for the live map (the pricing engine ignores them)
            event.update({"dest_zone": d["dest"],
                          "from_lat": leg["from"][0], "from_lon": leg["from"][1],
                          "to_lat": leg["to"][0], "to_lon": leg["to"][1],
                          "leg_start_ms": int(leg["start"] * 1000), "leg_end_ms": int(leg["end"] * 1000)})
        self.emit(sink, recorder, TOPIC_DRIVERS, d["zone"], event)
        self.stats["driver_events"] += 1

    # ---- one simulation step ----
    def step(self, now, dt, sink, recorder):
        self.control, self._control_mtime = load_control(self.control_path, self.base_control,
                                                         self.control, self._control_mtime)
        hour = self.sim_hour(now)

        # 1. Trips and empty drives that are finished -> driver is free in the destination zone
        for d in self.drivers:
            if d["status"] in ("on_trip", "repositioning") and d["busy_until"] <= now:
                d["status"], d["zone"], d["dest"] = "available", d["dest"], None
                d["spot"], d["legs"] = d["legs"][-1]["to"], []     # park at the drop-off point

        # 2. Driver shifts: drivers log in / out so the online count follows the daily supply curve
        self._shift_budget += self.args.drivers * 0.01 * dt          # at most 1% of drivers per second
        online = [d for d in self.drivers if d["status"] != "offline"]
        gap = self.target_online(hour) - len(online)
        changes = min(abs(gap), int(self._shift_budget))
        if changes:
            self._shift_budget -= changes
            if gap > 0:
                offline = [d for d in self.drivers if d["status"] == "offline"]
                random.shuffle(offline)
                offline.sort(key=lambda d: self.is_raining(d["home"]))     # dry homes log in first
                for d in offline[:changes]:
                    d["status"], d["zone"] = "available", d["home"]
                    d["spot"], d["legs"] = random_point(d["home"]), []
                    d["next_hb"] = now + random.uniform(0, self.args.heartbeat_sec)
            else:
                idle = [d for d in online if d["status"] == "available"]
                random.shuffle(idle)
                idle.sort(key=lambda d: not self.is_raining(d["zone"]))   # drivers in the rain log off first
                for d in idle[:changes]:
                    d["status"] = "offline"
                    self.heartbeat(d, now, sink, recorder)            # last message: "I'm offline"
        self._shift_budget = min(self._shift_budget, 5.0)

        # 3. Some idle drivers look at the surge map and drive (empty) to a better zone.
        #    attraction = price^2 (drivers like surge) x how busy the zone usually is at this hour
        demand = [self.expected_requests(z, hour, 1.0) for z in ZONE_NAMES]
        mean_demand = max(sum(demand) / len(demand), 1e-6)
        attract = {z: self.price_of(z, now) ** 2 * (0.5 + 0.5 * demand[i] / mean_demand)
                   for i, z in enumerate(ZONE_NAMES)}
        for d in self.drivers:
            if d["status"] == "available" and random.random() < self.args.reposition_prob * dt:
                here = d["zone"]
                weights = [attract[z] * 3 if z == here else attract[z] / (1 + ROAD_KM[here][z] / 5)
                           for z in ZONE_NAMES]
                target = random.choices(ZONE_NAMES, weights=weights)[0]
                if target != here:
                    d["status"], d["dest"] = "repositioning", target
                    d["busy_until"] = now + self.travel_seconds(here, target)
                    d["legs"] = [{"from": d["spot"], "to": random_point(target),
                                  "start": now, "end": d["busy_until"]}]

        # 4. Waiting riders who ran out of patience cancel
        for zone, queue in self.waiting.items():
            keep = deque(r for r in queue if r[0] > now)
            self.stats["cancelled"] += len(queue) - len(keep)
            self.waiting[zone] = keep

        # 5. New ride requests: rider sees the price and accepts or declines it
        for zone in ZONE_NAMES:
            n = self.rng.poisson(self.expected_requests(zone, hour, dt))
            price = self.price_of(zone, now)
            for _ in range(n):
                accepted = random.random() < math.exp(-self.args.elasticity * (price - 1))
                t, is_late = self.make_event_time(now)
                lat, lon = random_point(zone)
                self.emit(sink, recorder, TOPIC_REQUESTS, zone, {
                    "event_id": str(uuid.uuid4()),
                    "event_type": "ride_request",
                    "rider_id": f"R{random.randint(1, 50000):05d}",
                    "zone": zone,
                    "lat": lat, "lon": lon,
                    "quoted_multiplier": price,
                    "accepted": accepted,
                    "event_time_ms": int(t * 1000),
                    "city_hour": round(self.sim_hour(t), 3),
                    "is_late": is_late,
                })
                self.stats["requests"] += 1
                if accepted:
                    self.stats["accepted"] += 1
                    patience = random.uniform(*RIDER_PATIENCE_MIN) * self.real_sec_per_sim_min
                    self.waiting[zone].append((now + patience, (lat, lon)))
                else:
                    self.stats["declined"] += 1

        # 6. Match waiting riders with free drivers in the same zone (first come, first served)
        free = {z: [] for z in ZONE_NAMES}
        for d in self.drivers:
            if d["status"] == "available":
                free[d["zone"]].append(d)
        for zone, queue in self.waiting.items():
            random.shuffle(free[zone])
            while queue and free[zone]:
                _, pickup_point = queue.popleft()
                d = free[zone].pop()
                d["dest"] = self.pick_destination(zone, hour)
                to_rider, drive, drop_off = self.trip_parts(zone, d["dest"])
                d["status"], d["busy_until"] = "on_trip", now + to_rider + drive + drop_off
                # leg 1: drive to the rider | leg 2: drive the rider to a point in the destination zone
                d["legs"] = [{"from": d["spot"], "to": pickup_point, "start": now, "end": now + to_rider},
                             {"from": pickup_point, "to": random_point(d["dest"]),
                              "start": now + to_rider, "end": now + to_rider + drive}]
                self.stats["matched"] += 1

        # 7. Driver heartbeats (location + status) from every online driver
        for d in self.drivers:
            if d["status"] != "offline" and d["next_hb"] <= now:
                d["next_hb"] += self.args.heartbeat_sec
                if d["next_hb"] <= now:                      # fell behind (e.g. after going online)
                    d["next_hb"] = now + self.args.heartbeat_sec
                self.heartbeat(d, now, sink, recorder)
        return hour

    def driver_counts(self):
        counts = {"offline": 0, "available": 0, "on_trip": 0, "repositioning": 0}
        for d in self.drivers:
            counts[d["status"]] += 1
        return counts


def write_status(path, city, hour, events_per_sec, failures):
    """Small JSON file the dashboard reads to show the city clock and simulator health."""
    if path is None:
        return
    try:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        dc = city.driver_counts()
        s = city.stats
        status = {
            "updated_at": time.time(),
            "sim_hour": round(hour, 3),
            "weather": city.control["weather"],
            "rain_zones": city.control.get("rain_zones") or [],
            "rain_intensity": city.control.get("rain_intensity", "heavy"),
            "event_zone": city.control.get("event_zone"),
            "fixed_hour": city.control.get("fixed_hour"),
            "rate_scale": city.control["rate_scale"],
            "events_per_sec": round(events_per_sec, 1),
            "drivers_total": len(city.drivers),
            "drivers_online": len(city.drivers) - dc["offline"],
            "drivers_free": dc["available"],
            "drivers_on_trip": dc["on_trip"],
            "drivers_repositioning": dc["repositioning"],
            "riders_waiting": sum(len(q) for q in city.waiting.values()),
            "requests": s["requests"],
            "accepted": s["accepted"],
            "declined": s["declined"],
            "matched": s["matched"],
            "cancelled": s["cancelled"],
            "prices_live": time.time() - city.prices_at < 60,
            "send_failures": failures,
        }
        tmp = path + ".tmp"
        with open(tmp, "w") as f:
            json.dump(status, f)
        os.replace(tmp, path)
    except OSError:
        pass


# ----------------------------------------------------------------------------------
# Main loop
# ----------------------------------------------------------------------------------
def parse_args(argv=None):
    p = argparse.ArgumentParser(description="SurgeFlow city simulator")
    p.add_argument("--bootstrap", default=KAFKA_BOOTSTRAP, help="Kafka address")
    p.add_argument("--drivers", type=int, default=200, help="number of drivers in the city (not all online)")
    p.add_argument("--day-minutes", type=float, default=24, help="real minutes for one simulated day")
    p.add_argument("--start-hour", type=float, default=7.0, help="simulated hour to start at")
    p.add_argument("--tick", type=float, default=0.5, help="seconds between simulation steps")
    p.add_argument("--heartbeat-sec", type=float, default=HEARTBEAT_SEC, help="seconds between driver updates")
    p.add_argument("--reposition-prob", type=float, default=0.02, help="chance per second an idle driver rethinks its zone")
    p.add_argument("--elasticity", type=float, default=PRICE_ELASTICITY, help="how strongly riders react to surge")
    p.add_argument("--rate-scale", type=float, default=1.0, help="multiply ride demand (load testing)")
    p.add_argument("--late-pct", type=float, default=0.0, help="% of events sent late")
    p.add_argument("--late-min-sec", type=float, default=30, help="min delay of a late event")
    p.add_argument("--late-max-sec", type=float, default=300, help="max delay of a late event")
    p.add_argument("--dup-pct", type=float, default=0.0, help="% of events sent twice")
    p.add_argument("--control-file", default=CONTROL_FILE, help="control file written by the dashboard ('none' = ignore)")
    p.add_argument("--status-file", default=STATUS_FILE, help="status file for the dashboard ('none' = don't write)")
    p.add_argument("--no-price-feed", action="store_true", help="don't read surge-prices (riders/drivers ignore price)")
    p.add_argument("--duration", type=float, default=0, help="stop after N seconds (0 = run forever)")
    p.add_argument("--record", default=None, help="also save every event to this .jsonl file")
    p.add_argument("--dry-run", action="store_true", help="print events instead of sending to Kafka")
    p.add_argument("--quiet", action="store_true", help="with --dry-run: don't print each event")
    p.add_argument("--fast", action="store_true", help="don't sleep between ticks (offline testing only)")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--stats-every", type=float, default=5.0, help="seconds between status lines")
    return p.parse_args(argv)


def main():
    args = parse_args()
    if args.dry_run:
        sink = ConsoleSink(quiet=args.quiet)
    else:
        try:
            sink = KafkaSink(args.bootstrap)
        except Exception as e:
            print(f"❌ Cannot connect to Kafka at {args.bootstrap} ({type(e).__name__}).")
            print("   Start it first:  ./scripts/start_kafka.sh")
            return 1

    recorder = None
    if args.record:
        os.makedirs(os.path.dirname(args.record) or ".", exist_ok=True)
        recorder = open(args.record, "w")

    city = City(args)
    if not args.dry_run and not args.no_price_feed:
        LivePriceFeed(args.bootstrap, city)
    status_path = project_path(args.status_file)
    print(f"🚗 SurgeFlow simulator started | drivers={args.drivers} | 1 sim day = {args.day_minutes} real min | "
          f"{'DRY RUN' if args.dry_run else 'Kafka ' + args.bootstrap}")
    print("   Press Ctrl+C to stop.\n")

    now = city.start_real
    start = now
    last_stats, last_sent = now, 0
    last_status, last_rate, last_rate_sent, status_rate = 0.0, now, 0, 0.0
    try:
        while True:
            hour = city.step(now, args.tick, sink, recorder)

            if now - last_status >= 1.0:
                write_status(status_path, city, hour, status_rate, sink.failed)
                last_status = now
            if now - last_rate >= 2.0:
                status_rate = (city.stats["sent"] - last_rate_sent) / (now - last_rate)
                last_rate, last_rate_sent = now, city.stats["sent"]

            if now - last_stats >= args.stats_every:
                rate = (city.stats["sent"] - last_sent) / (now - last_stats)
                dc = city.driver_counts()
                s, c = city.stats, city.control
                waiting = sum(len(q) for q in city.waiting.values())
                weather = c["weather"] if c["weather"] != "rain" or not c.get("rain_zones") \
                    else f"rain in {len(c['rain_zones'])} zones"
                print(f"🕒 {int(hour):02d}:{int((hour % 1) * 60):02d} | {weather:<5} | "
                      f"event={c['event_zone'] or '-':<10} | {rate:6.1f} ev/s | "
                      f"drivers online {len(city.drivers) - dc['offline']:3d} free {dc['available']:3d} "
                      f"moving {dc['repositioning']:3d} | requests={s['requests']} declined={s['declined']} "
                      f"matched={s['matched']} cancelled={s['cancelled']} waiting={waiting} | "
                      f"late={s['late']} dups={s['dups']} send_failures={sink.failed}")
                last_stats, last_sent = now, city.stats["sent"]

            if args.duration and now - start >= args.duration:
                break

            if args.fast:
                now += args.tick
            else:
                next_tick = now + args.tick
                time.sleep(max(0.0, next_tick - time.time()))
                now = time.time()
    except KeyboardInterrupt:
        print("\nStopping...")
    finally:
        sink.close()
        if recorder:
            recorder.close()
        s = city.stats
        print(f"\n✅ Done. requests={s['requests']} accepted={s['accepted']} declined={s['declined']} "
              f"matched={s['matched']} cancelled={s['cancelled']} driver_events={s['driver_events']} "
              f"late={s['late']} dups={s['dups']} total_sent={s['sent']} send_failures={sink.failed} "
              f"lost={getattr(sink, 'dropped', 0) + len(getattr(sink, 'buffer', []))}")


if __name__ == "__main__":
    sys.exit(main())
