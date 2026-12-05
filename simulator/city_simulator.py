"""
SurgeFlow - City Simulator
Simulates riders and drivers in Islamabad and streams events into Kafka.

  ride-requests     : a rider asks for a ride in a zone
  driver-locations  : every driver reports zone + status every few seconds

Realistic behaviour:
  - daily demand pattern per zone type (office / residential / commercial)
  - a city clock that runs faster than real time (default: 1 day = 24 real minutes)
  - drivers get busy on trips and drop off riders in other zones
  - weather (rain), special events, rush-hour override via runtime/control.json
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
import time
import uuid

import numpy as np

from config import (CONTROL_FILE, STATUS_FILE, DEFAULT_CONTROL, DEMAND_PROFILES, EVENT_DEMAND_BOOST,
                    KAFKA_BOOTSTRAP, TOPIC_DRIVERS, TOPIC_REQUESTS, WEATHER, ZONE_NAMES, ZONES)


# ----------------------------------------------------------------------------------
# Helpers
# ----------------------------------------------------------------------------------
def demand_multiplier(zone_type, hour):
    """How busy a zone type is at a given hour (0-24). Uses smooth 'bumps' around peak hours."""
    profile = DEMAND_PROFILES[zone_type]
    value = profile["night"]
    for peak, height, width in profile["bumps"]:
        diff = min(abs(hour - peak), 24 - abs(hour - peak))      # circular distance on the clock
        value += height * math.exp(-(diff ** 2) / (2 * width ** 2))
    return value


def jitter_location(zone):
    """Random point near the zone centre (about +-700 m)."""
    z = ZONES[zone]
    return round(z["lat"] + random.uniform(-0.006, 0.006), 6), round(z["lon"] + random.uniform(-0.006, 0.006), 6)


def load_control(path, base, cached, cached_mtime):
    """Re-read the control file only when it changes.
    base = settings from the command line; the file only overrides the keys it contains."""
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


def write_status(city, hour, events_per_sec, failures):
    """Small JSON file the dashboard reads to show the city clock and simulator health."""
    try:
        os.makedirs(os.path.dirname(STATUS_FILE), exist_ok=True)
        status = {
            "updated_at": time.time(),
            "sim_hour": round(hour, 3),
            "weather": city.control["weather"],
            "event_zone": city.control.get("event_zone"),
            "fixed_hour": city.control.get("fixed_hour"),
            "rate_scale": city.control["rate_scale"],
            "events_per_sec": round(events_per_sec, 1),
            "drivers_total": len(city.drivers),
            "drivers_free": sum(1 for d in city.drivers if d["status"] == "available"),
            "requests": city.stats["requests"],
            "matched": city.stats["matched"],
            "send_failures": failures,
        }
        tmp = STATUS_FILE + ".tmp"
        with open(tmp, "w") as f:
            json.dump(status, f)
        os.replace(tmp, STATUS_FILE)
    except OSError:
        pass


# ----------------------------------------------------------------------------------
# Output sinks: Kafka or console
# ----------------------------------------------------------------------------------
class KafkaSink:
    def __init__(self, bootstrap):
        from kafka import KafkaProducer
        from kafka.errors import KafkaError, KafkaTimeoutError
        self._timeout_error = (KafkaError, KafkaTimeoutError)
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap,
            key_serializer=lambda k: k.encode("utf-8"),
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            linger_ms=20,          # small batching for throughput
            acks=1,
            retries=5,
            max_block_ms=3000,     # don't freeze for a minute if Kafka is down
        )
        self.failed = 0

    def _on_error(self, _exc):
        self.failed += 1

    def send(self, topic, key, value):
        try:
            self.producer.send(topic, key=key, value=value).add_errback(self._on_error)
        except self._timeout_error:
            self.failed += 1      # broker unreachable - count it and keep the city running

    def close(self):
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


# ----------------------------------------------------------------------------------
# The city
# ----------------------------------------------------------------------------------
class City:
    def __init__(self, args):
        self.args = args
        self.rng = np.random.default_rng(args.seed)
        random.seed(args.seed)

        # City clock: how many real seconds = 1 simulated hour
        self.real_sec_per_sim_hour = args.day_minutes * 60 / 24
        self.start_real = time.time()

        # Drivers, spread over zones by driver_share
        shares = np.array([ZONES[z]["driver_share"] for z in ZONE_NAMES], dtype=float)
        start_zones = self.rng.choice(ZONE_NAMES, size=args.drivers, p=shares / shares.sum())
        now = time.time()
        self.drivers = []
        for i, zone in enumerate(start_zones):
            self.drivers.append({
                "id": f"D{i:04d}",
                "zone": str(zone),
                "status": "available",
                "busy_until": 0.0,
                "dest": None,
                # stagger heartbeats so drivers don't all report at the same second
                "next_hb": now + random.uniform(0, args.heartbeat_sec),
            })

        self.base_control = dict(DEFAULT_CONTROL)
        self.base_control.update({"rate_scale": args.rate_scale, "late_pct": args.late_pct, "dup_pct": args.dup_pct})
        self.control = dict(self.base_control)
        self._control_mtime = None
        self.stats = {"requests": 0, "matched": 0, "driver_events": 0, "late": 0, "dups": 0, "sent": 0}

    # ---- clock ----
    def sim_hour(self, now):
        if self.control.get("fixed_hour") is not None:
            return float(self.control["fixed_hour"]) % 24
        elapsed_hours = (now - self.start_real) / self.real_sec_per_sim_hour
        return (self.args.start_hour + elapsed_hours) % 24

    def trip_seconds(self):
        sim_minutes = random.uniform(15, 40) * WEATHER[self.control["weather"]]["trip_time"]
        return sim_minutes * self.real_sec_per_sim_hour / 60

    # ---- demand ----
    def expected_requests(self, zone, hour, dt):
        z = ZONES[zone]
        rate = z["base_rate"] * demand_multiplier(z["type"], hour)
        rate *= WEATHER[self.control["weather"]]["demand"]
        if self.control.get("event_zone") == zone:
            rate *= EVENT_DEMAND_BOOST
        return rate * float(self.control["rate_scale"]) * dt

    def pick_destination(self, hour):
        """Mornings -> offices/commercial, evenings -> residential. Otherwise random."""
        weights = []
        for z in ZONE_NAMES:
            t = ZONES[z]["type"]
            if 6 <= hour < 11:
                w = 2.5 if t == "office" else (1.5 if t == "commercial" else 0.6)
            elif 16 <= hour < 22:
                w = 2.0 if t == "residential" else 0.8
            else:
                w = 1.0
            weights.append(w)
        return random.choices(ZONE_NAMES, weights=weights)[0]

    # ---- events ----
    def make_event_time(self, now):
        """Most events are 'on time'. Some are made late on purpose for testing."""
        if random.random() * 100 < float(self.control["late_pct"]):
            self.stats["late"] += 1
            return int((now - random.uniform(self.args.late_min_sec, self.args.late_max_sec)) * 1000), True
        return int(now * 1000), False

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

    def step(self, now, dt, sink, recorder):
        self.control, self._control_mtime = load_control(CONTROL_FILE, self.base_control, self.control, self._control_mtime)
        hour = self.sim_hour(now)

        # 1. Drivers who finished their trip become available in the destination zone
        for d in self.drivers:
            if d["status"] == "on_trip" and d["busy_until"] <= now:
                d["status"], d["zone"], d["dest"] = "available", d["dest"], None

        # 2. A few idle drivers move towards busy zones (like real drivers looking for work)
        busy_weights = [self.expected_requests(z, hour, 1.0) + 0.05 for z in ZONE_NAMES]
        for d in self.drivers:
            if d["status"] == "available" and random.random() < self.args.reposition_prob * dt:
                d["zone"] = random.choices(ZONE_NAMES, weights=busy_weights)[0]

        available = {z: [] for z in ZONE_NAMES}
        for d in self.drivers:
            if d["status"] == "available":
                available[d["zone"]].append(d)

        # 3. New ride requests in every zone
        for zone in ZONE_NAMES:
            n = self.rng.poisson(self.expected_requests(zone, hour, dt))
            for _ in range(n):
                lat, lon = jitter_location(zone)
                event_time_ms, is_late = self.make_event_time(now)
                event = {
                    "event_id": str(uuid.uuid4()),
                    "event_type": "ride_request",
                    "rider_id": f"R{random.randint(1, 50000):05d}",
                    "zone": zone,
                    "lat": lat, "lon": lon,
                    "event_time_ms": event_time_ms,
                    "is_late": is_late,
                }
                self.emit(sink, recorder, TOPIC_REQUESTS, zone, event)
                self.stats["requests"] += 1

                # match with a free driver in the same zone (if any)
                if available[zone]:
                    d = available[zone].pop(random.randrange(len(available[zone])))
                    d["status"] = "on_trip"
                    d["busy_until"] = now + self.trip_seconds()
                    d["dest"] = self.pick_destination(hour)
                    self.stats["matched"] += 1

        # 4. Driver heartbeats (location + status)
        for d in self.drivers:
            if d["next_hb"] <= now:
                d["next_hb"] += self.args.heartbeat_sec
                lat, lon = jitter_location(d["zone"])
                event_time_ms, is_late = self.make_event_time(now)
                event = {
                    "event_id": str(uuid.uuid4()),
                    "event_type": "driver_location",
                    "driver_id": d["id"],
                    "zone": d["zone"],
                    "status": d["status"],
                    "lat": lat, "lon": lon,
                    "event_time_ms": event_time_ms,
                    "is_late": is_late,
                }
                self.emit(sink, recorder, TOPIC_DRIVERS, d["zone"], event)
                self.stats["driver_events"] += 1
        return hour


# ----------------------------------------------------------------------------------
# Main loop
# ----------------------------------------------------------------------------------
def parse_args():
    p = argparse.ArgumentParser(description="SurgeFlow city simulator")
    p.add_argument("--bootstrap", default=KAFKA_BOOTSTRAP, help="Kafka address")
    p.add_argument("--drivers", type=int, default=200, help="number of drivers in the city")
    p.add_argument("--day-minutes", type=float, default=24, help="real minutes for one simulated day")
    p.add_argument("--start-hour", type=float, default=7.0, help="simulated hour to start at")
    p.add_argument("--tick", type=float, default=0.5, help="seconds between simulation steps")
    p.add_argument("--heartbeat-sec", type=float, default=5.0, help="seconds between driver location updates")
    p.add_argument("--reposition-prob", type=float, default=0.02, help="chance per second an idle driver moves zone")
    p.add_argument("--rate-scale", type=float, default=1.0, help="multiply ride demand (load testing)")
    p.add_argument("--late-pct", type=float, default=0.0, help="% of events sent late")
    p.add_argument("--late-min-sec", type=float, default=30, help="min delay of a late event")
    p.add_argument("--late-max-sec", type=float, default=300, help="max delay of a late event")
    p.add_argument("--dup-pct", type=float, default=0.0, help="% of events sent twice")
    p.add_argument("--duration", type=float, default=0, help="stop after N seconds (0 = run forever)")
    p.add_argument("--record", default=None, help="also save every event to this .jsonl file")
    p.add_argument("--dry-run", action="store_true", help="print events instead of sending to Kafka")
    p.add_argument("--quiet", action="store_true", help="with --dry-run: don't print each event")
    p.add_argument("--fast", action="store_true", help="don't sleep between ticks (offline testing only)")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--stats-every", type=float, default=5.0, help="seconds between status lines")
    return p.parse_args()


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
    print(f"🚗 SurgeFlow simulator started | drivers={args.drivers} | 1 sim day = {args.day_minutes} real min | "
          f"{'DRY RUN' if args.dry_run else 'Kafka ' + args.bootstrap}")
    print("   Press Ctrl+C to stop.\n")

    now = time.time()
    start = now
    last_stats, last_sent = now, 0
    last_status, last_rate, last_rate_sent, status_rate = 0.0, now, 0, 0.0
    try:
        while True:
            hour = city.step(now, args.tick, sink, recorder)

            if now - last_status >= 1.0:
                write_status(city, hour, status_rate, sink.failed)
                last_status = now
            if now - last_rate >= 2.0:
                status_rate = (city.stats["sent"] - last_rate_sent) / (now - last_rate)
                last_rate, last_rate_sent = now, city.stats["sent"]

            if now - last_stats >= args.stats_every:
                rate = (city.stats["sent"] - last_sent) / (now - last_stats)
                free = sum(1 for d in city.drivers if d["status"] == "available")
                c = city.control
                print(f"🕒 {int(hour):02d}:{int((hour % 1) * 60):02d} | {c['weather']:<5} | "
                      f"event={c['event_zone'] or '-':<10} | {rate:7.1f} events/s | "
                      f"free drivers {free:4d}/{len(city.drivers)} | requests={city.stats['requests']} "
                      f"matched={city.stats['matched']} | late={city.stats['late']} dups={city.stats['dups']} "
                      f"send_failures={sink.failed}")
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
        print(f"\n✅ Done. requests={s['requests']} matched={s['matched']} driver_events={s['driver_events']} "
              f"late={s['late']} dups={s['dups']} total_sent={s['sent']} send_failures={sink.failed}")


if __name__ == "__main__":
    sys.exit(main())