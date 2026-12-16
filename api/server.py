"""
SurgeFlow FastAPI Backend Bridge
Serves live Kafka state, CSV history, ML forecasts, driver/rider advice,
and runtime simulator controls for the React frontend.
"""

import asyncio
import json
import math
import os
import sys
import threading
import time
import warnings
from collections import deque
from typing import Any, Dict, List, Optional

import pandas as pd
from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

warnings.filterwarnings("ignore", message=".*does not implement kafka.serializer.*")

PROJECT_HOME = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(PROJECT_HOME, "simulator"))
sys.path.insert(0, os.path.join(PROJECT_HOME, "dashboard"))

from advisor import (  # noqa: E402
    MAX_ETA_MIN,
    best_moves,
    city_plan,
    drive_min,
    driver_options,
    fare_pkr,
    trip_km,
    wait_or_book,
)
from config import (  # noqa: E402
    CONTROL_FILE,
    DEFAULT_CONTROL,
    FARE_BASE_PKR,
    FARE_MIN_PKR,
    FARE_PER_KM_PKR,
    HEARTBEAT_SEC,
    KAFKA_BOOTSTRAP,
    PRICE_ELASTICITY,
    STATUS_FILE,
    TOPIC_DRIVERS,
    TOPIC_FORECAST,
    TOPIC_PRICES,
    TOPIC_REQUESTS,
    ZONE_NAMES,
    ZONES,
)
from geo import ZONE_POLYGONS, interpolate, road_km, zone_at  # noqa: E402

CONTROL_PATH = os.path.join(PROJECT_HOME, CONTROL_FILE)
STATUS_PATH = os.path.join(PROJECT_HOME, STATUS_FILE)
OUTPUT_DIR = os.path.join(PROJECT_HOME, "output")
PRICES_CSV = os.path.join(OUTPUT_DIR, "prices.csv")
METRICS_CSV = os.path.join(OUTPUT_DIR, "engine_metrics.csv")
FORECASTS_CSV = os.path.join(OUTPUT_DIR, "forecasts.csv")
FORECAST_EVAL_CSV = os.path.join(OUTPUT_DIR, "forecast_eval.csv")
RESULTS_DIR = os.path.join(PROJECT_HOME, "docs", "results")
PRICE_CAP = 2.5


class PriceFeed:
    def __init__(self):
        self.lock = threading.Lock()
        self.prices: Dict[tuple, dict] = {}
        self.forecasts: Dict[str, dict] = {}
        self.connected = False
        self.messages = 0
        threading.Thread(target=self._run, daemon=True).start()

    def _run(self):
        from kafka import KafkaConsumer

        while True:
            consumer = None
            try:
                consumer = KafkaConsumer(
                    TOPIC_PRICES,
                    TOPIC_FORECAST,
                    bootstrap_servers=KAFKA_BOOTSTRAP,
                    auto_offset_reset="earliest",
                    consumer_timeout_ms=2000,
                    value_deserializer=lambda b: json.loads(b.decode("utf-8")),
                )
                self.connected = True
                while True:
                    for msg in consumer:
                        r = msg.value
                        with self.lock:
                            if msg.topic == TOPIC_PRICES:
                                self.prices[(r["zone"], int(r["window_end_ms"]))] = r
                                self.messages += 1
                                if len(self.prices) > 6000:
                                    cutoff = max(k[1] for k in self.prices) - 600 * 1000
                                    self.prices = {k: v for k, v in self.prices.items() if k[1] >= cutoff}
                            elif msg.topic == TOPIC_FORECAST:
                                prev = self.forecasts.get(r["zone"])
                                if not prev or r["made_at_window_ms"] >= prev["made_at_window_ms"]:
                                    self.forecasts[r["zone"]] = r
            except Exception:
                self.connected = False
                time.sleep(3)
            finally:
                if consumer is not None:
                    try:
                        consumer.close()
                    except Exception:
                        pass

    def snapshot(self):
        with self.lock:
            return list(self.prices.values()), dict(self.forecasts)


class CityFeed:
    def __init__(self):
        self.lock = threading.Lock()
        self.drivers: Dict[str, dict] = {}
        self.requests: deque = deque(maxlen=600)
        self.connected = False
        threading.Thread(target=self._run, daemon=True).start()

    def _run(self):
        from kafka import KafkaConsumer

        while True:
            consumer = None
            try:
                consumer = KafkaConsumer(
                    TOPIC_DRIVERS,
                    TOPIC_REQUESTS,
                    bootstrap_servers=KAFKA_BOOTSTRAP,
                    auto_offset_reset="latest",
                    consumer_timeout_ms=2000,
                    value_deserializer=lambda b: json.loads(b.decode("utf-8")),
                )
                self.connected = True
                while True:
                    for msg in consumer:
                        e = msg.value
                        with self.lock:
                            if msg.topic == TOPIC_DRIVERS and e.get("driver_id"):
                                self.drivers[e["driver_id"]] = e
                            elif msg.topic == TOPIC_REQUESTS:
                                self.requests.append(e)
            except Exception:
                self.connected = False
                time.sleep(3)
            finally:
                if consumer is not None:
                    try:
                        consumer.close()
                    except Exception:
                        pass

    def snapshot(self, request_window_sec=15):
        now_ms = int(time.time() * 1000)
        with self.lock:
            drivers = [
                d for d in self.drivers.values() if now_ms - d.get("produced_at_ms", 0) < 30_000
            ]
            reqs = [
                r
                for r in self.requests
                if now_ms - r.get("produced_at_ms", 0) < request_window_sec * 1000
            ]
        return drivers, reqs


price_feed = PriceFeed()
city_feed = CityFeed()


def read_control() -> dict:
    ctrl = dict(DEFAULT_CONTROL)
    try:
        with open(CONTROL_PATH) as f:
            ctrl.update(json.load(f))
    except (FileNotFoundError, json.JSONDecodeError):
        pass
    return ctrl


def write_control(ctrl: dict):
    os.makedirs(os.path.dirname(CONTROL_PATH), exist_ok=True)
    tmp = CONTROL_PATH + ".tmp"
    with open(tmp, "w") as f:
        json.dump(ctrl, f, indent=2)
    os.replace(tmp, CONTROL_PATH)


def read_sim_status() -> Optional[dict]:
    try:
        if os.path.exists(STATUS_PATH) and time.time() - os.path.getmtime(STATUS_PATH) < 15:
            with open(STATUS_PATH) as f:
                return json.load(f)
    except (OSError, json.JSONDecodeError):
        pass
    return None


def rain_zones_of(ctrl: dict) -> List[str]:
    if ctrl.get("weather") != "rain":
        return []
    return list(ctrl.get("rain_zones") or ZONE_NAMES)


def load_prices_df():
    rows, forecast = price_feed.snapshot()
    if rows:
        df = pd.DataFrame(rows)
    elif os.path.exists(PRICES_CSV):
        try:
            df = pd.read_csv(PRICES_CSV).tail(3000)
        except Exception:
            return None
    else:
        return None

    if df.empty:
        return None

    if not forecast and os.path.exists(FORECASTS_CSV):
        try:
            fc = pd.read_csv(FORECASTS_CSV).tail(60)
            if not fc.empty:
                latest_fc = fc.sort_values("made_at_window_ms").drop_duplicates("zone", keep="last")
                forecast = {r["zone"]: r for r in latest_fc.to_dict("records")}
        except Exception:
            pass

    df = df.sort_values(["window_end_ms", "zone"]).drop_duplicates(["zone", "window_end_ms"], keep="last")
    ends = sorted(df["window_end_ms"].unique())
    latest = df[df["window_end_ms"] == ends[-1]].copy()
    prev = df[df["window_end_ms"] == ends[-2]].copy() if len(ends) >= 2 else pd.DataFrame()
    return df, latest, prev, forecast


def get_interpolated_cars(drivers_raw: List[dict]) -> List[dict]:
    now_ms = int(time.time() * 1000)
    cars = []
    for d in drivers_raw:
        if d.get("status") == "offline":
            continue
        from_lat, from_lon = d["lat"], d["lon"]
        lat, lon = from_lat, from_lon
        start_ms = d.get("leg_start_ms") or 0
        end_ms = d.get("leg_end_ms") or 0
        if end_ms > start_ms and d.get("to_lat") is not None:
            frac = min(1.0, max(0.0, (now_ms - start_ms) / (end_ms - start_ms)))
            lat, lon = interpolate((from_lat, from_lon), (d["to_lat"], d["to_lon"]), frac)
        cars.append(
            {
                "driver_id": d["driver_id"],
                "status": d["status"],
                "zone": d.get("zone"),
                "dest_zone": d.get("dest_zone"),
                "lat": round(lat, 6),
                "lon": round(lon, 6),
                "from_lat": round(from_lat, 6),
                "from_lon": round(from_lon, 6),
                "to_lat": d.get("to_lat"),
                "to_lon": d.get("to_lon"),
                "leg_start_ms": start_ms,
                "leg_end_ms": end_ms,
            }
        )
    return cars


def compute_alerts(latest: pd.DataFrame, forecast: dict) -> List[dict]:
    items = []
    for _, r in latest.iterrows():
        z = r["zone"]
        m = float(r["multiplier"])
        req = int(r["requests"])
        drv = float(r["available_drivers"])
        if m >= 1.8:
            items.append(
                {
                    "zone": z,
                    "severity": "surge",
                    "title": f"{z} surging at {m:.1f}x",
                    "detail": f"{req} req · {drv:.1f} free drivers",
                }
            )
        elif z in forecast:
            pred = float(forecast[z]["predicted_multiplier"])
            if pred >= 1.8 and pred - m >= 0.2:
                items.append(
                    {
                        "zone": z,
                        "severity": "forecast",
                        "title": f"{z} expected {pred:.1f}x in 1h",
                        "detail": f"currently {m:.1f}x",
                    }
                )
    return items[:8]


app = FastAPI(title="SurgeFlow API")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


class ControlUpdate(BaseModel):
    weather: Optional[str] = None
    rain_zones: Optional[List[str]] = None
    rain_intensity: Optional[str] = None
    event_zone: Optional[str] = None
    fixed_hour: Optional[float] = None
    rate_scale: Optional[float] = None
    late_pct: Optional[float] = None
    dup_pct: Optional[float] = None


@app.get("/api/zones")
def get_zones():
    return {
        "zones": [
            {
                "name": z,
                "lat": ZONES[z]["lat"],
                "lon": ZONES[z]["lon"],
                "type": ZONES[z]["type"],
                "polygon": [[p[1], p[0]] for p in ZONE_POLYGONS[z]],  # [lat, lon] for Leaflet
            }
            for z in ZONE_NAMES
        ]
    }


@app.get("/api/state")
def get_state():
    ctrl = read_control()
    rain_zones = rain_zones_of(ctrl)
    status = read_sim_status()
    drivers_raw, reqs_raw = city_feed.snapshot()
    cars = get_interpolated_cars(drivers_raw)
    data = load_prices_df()

    zones_data = []
    kpis = None
    sparklines = []
    alerts = []
    rebalance_moves = []
    forecast_map = {}

    if data is not None:
        df, latest, prev, forecast_map = data
        prev_map = dict(zip(prev["zone"], prev["multiplier"])) if not prev.empty else {}
        latest_records = latest.to_dict("records")

        for z in ZONE_NAMES:
            r_df = latest[latest["zone"] == z]
            if r_df.empty:
                continue
            r = r_df.iloc[0]
            m = float(r["multiplier"])
            p_prev = float(prev_map.get(z, m))
            fc = forecast_map.get(z)
            zones_data.append(
                {
                    "zone": z,
                    "type": ZONES[z]["type"],
                    "lat": ZONES[z]["lat"],
                    "lon": ZONES[z]["lon"],
                    "multiplier": round(m, 2),
                    "prev_multiplier": round(p_prev, 2),
                    "target_multiplier": round(float(r["target_multiplier"]), 2),
                    "status": r["status"],
                    "requests": int(r["requests"]),
                    "available_drivers": round(float(r["available_drivers"]), 1),
                    "total_drivers": int(r["total_drivers"]),
                    "ratio": round(float(r["ratio"]), 2),
                    "forecast": round(float(fc["predicted_multiplier"]), 2) if fc else None,
                    "forecast_trend": fc.get("trend") if fc else None,
                    "rainy": z in rain_zones,
                    "event": ctrl.get("event_zone") == z,
                }
            )

        g = (
            df.groupby("window_end_ms")
            .agg(
                avg_price=("multiplier", "mean"),
                surge_count=("status", lambda s: int((s == "surge").sum())),
                requests=("requests", "sum"),
                free=("available_drivers", "sum"),
                latency_s=("latency_ms", lambda s: round(float(s.max()) / 1000.0, 2)),
            )
            .tail(24)
            .reset_index()
        )
        sparklines = g.to_dict("records")

        avg_now = float(latest["multiplier"].mean())
        avg_prev = float(prev["multiplier"].mean()) if not prev.empty else avg_now
        cancel_pct = None
        declined_pct = None
        if status and status.get("accepted"):
            cancel_pct = round(status["cancelled"] / max(status["accepted"], 1) * 100, 1)
            declined_pct = round(status["declined"] / max(status["requests"], 1) * 100, 1)

        kpis = {
            "avg_price": round(avg_now, 2),
            "avg_delta": round(avg_now - avg_prev, 2),
            "surge_zones": int((latest["status"] == "surge").sum()),
            "total_zones": len(latest),
            "total_requests": int(latest["requests"].sum()),
            "free_drivers": int(round(latest["available_drivers"].sum())),
            "cancel_pct": cancel_pct,
            "declined_pct": declined_pct,
            "latency_s": round(float(latest["latency_ms"].max()) / 1000.0, 1),
        }
        alerts = compute_alerts(latest, forecast_map)

        free_per_zone = {z: 0 for z in ZONE_NAMES}
        for c in cars:
            if c["status"] == "available" and c.get("zone") in free_per_zone:
                free_per_zone[c["zone"]] += 1
        rebalance_moves = city_plan(latest_records, forecast_map, free_per_zone, rain_zones)

    # Spark metrics summary
    spark_health = {"running": False}
    if os.path.exists(METRICS_CSV):
        try:
            mdf = pd.read_csv(METRICS_CSV).tail(20)
            if not mdf.empty:
                spark_health = {
                    "running": time.time() - os.path.getmtime(METRICS_CSV) < 30,
                    "rows_per_sec": round(float(mdf["processed_rows_per_sec"].mean()), 1),
                    "batch_ms": round(float(mdf["batch_duration_ms"].mean()), 0),
                    "restarts": int(mdf["query_restarts"].max()),
                    "late_dropped": int(mdf["late_rows_dropped"].sum()),
                    "series": mdf.tail(15)[
                        ["batch_id", "input_rows_per_sec", "processed_rows_per_sec", "batch_duration_ms"]
                    ].to_dict("records"),
                }
        except Exception:
            pass

    forecast_health = {"running": False, "mae": None, "persistence_mae": None}
    if os.path.exists(FORECAST_EVAL_CSV):
        try:
            edf = pd.read_csv(FORECAST_EVAL_CSV).tail(300)
            forecast_health = {
                "running": time.time() - os.path.getmtime(FORECAST_EVAL_CSV) < 120,
                "mae": round(float(edf["abs_error"].mean()), 3) if not edf.empty else None,
                "persistence_mae": round(float(edf["persistence_abs_error"].mean()), 3)
                if not edf.empty
                else None,
            }
        except Exception:
            pass

    return {
        "timestamp_ms": int(time.time() * 1000),
        "control": ctrl,
        "rain_zones": rain_zones,
        "sim_status": status,
        "kafka_connected": price_feed.connected,
        "kafka_messages": price_feed.messages,
        "spark_health": spark_health,
        "forecast_health": forecast_health,
        "kpis": kpis,
        "zones": zones_data,
        "sparklines": sparklines,
        "alerts": alerts,
        "rebalance_moves": rebalance_moves,
        "cars": cars,
        "requests": [
            {
                "lat": r["lat"],
                "lon": r["lon"],
                "zone": r.get("zone"),
                "accepted": r.get("accepted", True),
            }
            for r in reqs_raw[-120:]
        ],
    }


@app.get("/api/history")
def get_history(zone: str = Query(default="Blue Area")):
    data = load_prices_df()
    if data is None:
        return {"zone": zone, "series": []}
    df, _, _, _ = data
    zdf = df[df["zone"] == zone].tail(36)
    return {
        "zone": zone,
        "series": [
            {
                "time": time.strftime("%H:%M:%S", time.localtime(int(r["window_end_ms"]) / 1000)),
                "multiplier": round(float(r["multiplier"]), 2),
                "target": round(float(r["target_multiplier"]), 2),
                "requests": int(r["requests"]),
                "drivers": round(float(r["available_drivers"]), 1),
            }
            for _, r in zdf.iterrows()
        ],
    }


@app.get("/api/driver-advice")
def get_driver_advice(
    driver_id: Optional[str] = Query(default=None),
    zone: Optional[str] = Query(default=None),
):
    data = load_prices_df()
    if data is None:
        return {"error": "No live price data yet"}
    _, latest, _, forecast = data
    ctrl = read_control()
    rain = rain_zones_of(ctrl)
    drivers_raw, _ = city_feed.snapshot()
    cars = get_interpolated_cars(drivers_raw)

    if zone and zone in ZONES:
        lat, lon, here = ZONES[zone]["lat"], ZONES[zone]["lon"], zone
        title = f"Zone {zone}"
        note = None
    elif cars:
        car = next((c for c in cars if c["driver_id"] == driver_id), None)
        if not car:
            free = [c for c in cars if c["status"] == "available"]
            car = free[0] if free else cars[0]
        driver_id = car["driver_id"]
        if car["status"] == "available":
            lat, lon, here = car["lat"], car["lon"], zone_at(car["lat"], car["lon"])
            note = None
        else:
            here = car["dest_zone"] or car["zone"] or ZONE_NAMES[0]
            lat = car["to_lat"] or ZONES[here]["lat"]
            lon = car["to_lon"] or ZONES[here]["lon"]
            note = f"Currently {car['status'].replace('_', ' ')} toward {here}"
        title = f"Driver {driver_id}"
    else:
        here = ZONE_NAMES[0]
        lat, lon = ZONES[here]["lat"], ZONES[here]["lon"]
        title = f"Zone {here}"
        note = "No live cars online"

    options = driver_options(lat, lon, here, latest.to_dict("records"), forecast, rain)
    best = best_moves(options)
    stay = next(o for o in options if o["stay"])
    return {
        "title": title,
        "driver_id": driver_id,
        "here": here,
        "lat": lat,
        "lon": lon,
        "note": note,
        "stay": stay,
        "best_moves": best,
        "all_options": options,
        "max_eta_min": MAX_ETA_MIN,
        "cars": cars,
    }


@app.get("/api/rider-quote")
def get_rider_quote(
    pickup: str = Query(default="Blue Area"),
    dropoff: str = Query(default="F-6"),
):
    if pickup not in ZONES:
        pickup = ZONE_NAMES[0]
    if dropoff not in ZONES:
        dropoff = ZONE_NAMES[1]
    data = load_prices_df()
    if data is None:
        return {"error": "No live price data yet"}
    _, latest, _, forecast = data
    ctrl = read_control()
    rain = rain_zones_of(ctrl)
    drivers_raw, _ = city_feed.snapshot()
    cars = get_interpolated_cars(drivers_raw)

    row = latest[latest["zone"] == pickup]
    m = float(row["multiplier"].iloc[0]) if not row.empty else 1.0
    status = row["status"].iloc[0] if not row.empty else "normal"
    km = trip_km(pickup, dropoff)
    rainy = pickup in rain or dropoff in rain
    trip_min = drive_min(km, rainy)
    normal_fare = fare_pkr(km, 1.0)
    fare = fare_pkr(km, m)

    free = [c for c in cars if c["status"] == "available"]
    nearest = None
    nearest_km = None
    eta = None
    if free:
        pz = ZONES[pickup]
        nearest = min(free, key=lambda c: road_km(c["lat"], c["lon"], pz["lat"], pz["lon"]))
        nearest_km = road_km(nearest["lat"], nearest["lon"], pz["lat"], pz["lon"])
        eta = round(drive_min(nearest_km, pickup in rain) + 1)

    predicted = forecast.get(pickup, {}).get("predicted_multiplier")
    steps, tip = wait_or_book(m, predicted, km)
    accept_pct = round(math.exp(-PRICE_ELASTICITY * (m - 1)) * 100)

    return {
        "pickup": pickup,
        "dropoff": dropoff,
        "multiplier": round(m, 2),
        "status": status,
        "km": round(km, 1),
        "trip_min": round(trip_min),
        "rainy": rainy,
        "base_pkr": FARE_BASE_PKR,
        "per_km_pkr": FARE_PER_KM_PKR,
        "min_pkr": FARE_MIN_PKR,
        "normal_fare_pkr": round(normal_fare),
        "fare_pkr": round(fare),
        "surge_extra_pkr": round(fare - normal_fare),
        "eta_min": eta,
        "nearest_car": nearest,
        "nearest_km": round(nearest_km, 1) if nearest_km is not None else None,
        "accept_pct": accept_pct,
        "tip": tip.replace("**", ""),
        "forecast_steps": [
            {"label": "Now" if t == 0 else f"+{t}m", "price": p, "fare_pkr": f}
            for t, p, f in steps
        ],
    }


@app.get("/api/results")
def get_results():
    def read_json_rel(*parts):
        p = os.path.join(RESULTS_DIR, *parts)
        if os.path.exists(p):
            with open(p) as f:
                return json.load(f)
        return None

    def read_csv_rel(*parts):
        p = os.path.join(RESULTS_DIR, *parts)
        if os.path.exists(p):
            return pd.read_csv(p).to_dict("records")
        return None

    return {
        "load": read_csv_rel("load", "load_results.csv"),
        "correctness": read_json_rel("correctness", "correctness_summary.json"),
        "broker": read_json_rel("broker_failure_45s", "broker_summary.json"),
        "ml": read_json_rel("ml", "metrics.json"),
    }


@app.post("/api/control")
def update_control(payload: ControlUpdate):
    ctrl = read_control()
    updates = payload.model_dump(exclude_unset=True)
    ctrl.update(updates)
    write_control(ctrl)
    return {"control": ctrl, "rain_zones": rain_zones_of(ctrl)}


@app.get("/api/stream")
async def stream_state():
    async def event_generator():
        while True:
            payload = json.dumps(get_state())
            yield f"data: {payload}\n\n"
            await asyncio.sleep(1.5)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )
