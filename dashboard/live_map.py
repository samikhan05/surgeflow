"""
SurgeFlow - live city map (used by dashboard/app.py)

CityFeed   : background thread that reads the Kafka topics 'driver-locations' and 'ride-requests'
             and keeps the latest heartbeat of every driver + the ride requests of the last seconds.
car_frame  : where every car is NOW. Moving cars are placed along their route leg
             (the simulator sends start/end point and start/end time), so they move smoothly
             between heartbeats instead of jumping every 5 s.
build_deck : the pydeck map - zone areas coloured by price, cars by status, ride requests,
             and lines that show drivers driving towards surge zones.
"""

import json
import os
import sys
import threading
import time
from collections import deque

import pandas as pd
import pydeck as pdk

PROJECT_HOME = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(PROJECT_HOME, "simulator"))
from config import HEARTBEAT_SEC, TOPIC_DRIVERS, TOPIC_REQUESTS, ZONE_NAMES, ZONES  # noqa: E402
from geo import ZONE_POLYGONS  # noqa: E402

REQUEST_SHOW_SEC = 15                    # a ride request stays on the map this long (15 s = 15 city minutes)
DRIVER_TIMEOUT_SEC = 3 * HEARTBEAT_SEC   # no heartbeat for this long -> car disappears from the map

CAR_STYLE = {
    "available":     {"label": "free",            "color": [34, 197, 94]},
    "on_trip":       {"label": "on a trip",       "color": [59, 130, 246]},
    "repositioning": {"label": "driving to surge", "color": [249, 115, 22]},
}
REQUEST_COLOR = {True: [235, 235, 245], False: [217, 70, 239]}     # accepted / declined (too expensive)


# ----------------------------------------------------------------------------------
# Kafka feed of cars and ride requests
# ----------------------------------------------------------------------------------
class CityFeed:
    def __init__(self, bootstrap):
        self.bootstrap = bootstrap
        self.drivers = {}                      # driver_id -> latest heartbeat
        self.requests = deque(maxlen=5000)     # newest ride requests
        self.lock = threading.Lock()
        self.connected = False
        threading.Thread(target=self._run, daemon=True).start()

    def _run(self):
        while True:
            try:
                from kafka import KafkaConsumer
                consumer = KafkaConsumer(
                    TOPIC_DRIVERS, TOPIC_REQUESTS,
                    bootstrap_servers=self.bootstrap,
                    auto_offset_reset="latest",          # only the live city, no history
                    enable_auto_commit=False,
                    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                )
                self.connected = True
                while True:
                    batches = consumer.poll(timeout_ms=500)
                    with self.lock:
                        for tp, msgs in batches.items():
                            for m in msgs:
                                e = m.value
                                if tp.topic == TOPIC_REQUESTS:
                                    self.requests.append(e)
                                    continue
                                old = self.drivers.get(e["driver_id"])
                                # late or duplicate heartbeats must not move a car back in time
                                if old is None or e["event_time_ms"] >= old["event_time_ms"]:
                                    self.drivers[e["driver_id"]] = e
            except Exception:
                self.connected = False
                time.sleep(5)          # Kafka down -> retry

    def snapshot(self):
        with self.lock:
            return list(self.drivers.values()), list(self.requests)


def car_frame(drivers, now_ms):
    """One row per online car with its position right now."""
    rows = []
    for e in drivers:
        if e["status"] == "offline" or now_ms - e["produced_at_ms"] > DRIVER_TIMEOUT_SEC * 1000:
            continue
        lat, lon = e["lat"], e["lon"]
        to_lat = to_lon = None
        if "to_lat" in e:
            span = max(e["leg_end_ms"] - e["leg_start_ms"], 1)
            frac = min(1.0, max(0.0, (now_ms - e["leg_start_ms"]) / span))
            lat = e["from_lat"] + (e["to_lat"] - e["from_lat"]) * frac
            lon = e["from_lon"] + (e["to_lon"] - e["from_lon"]) * frac
            to_lat, to_lon = e["to_lat"], e["to_lon"]
        style = CAR_STYLE[e["status"]]
        where = f"→ {e['dest_zone']}" if e.get("dest_zone") else f"in {e['zone']}"
        rows.append({"driver_id": e["driver_id"], "status": e["status"], "zone": e["zone"],
                     "dest_zone": e.get("dest_zone"), "lat": lat, "lon": lon, "to_lat": to_lat, "to_lon": to_lon,
                     "color": style["color"] + [255],
                     "tip": f"<b>🚗 {e['driver_id']}</b><br/>{style['label']} {where}"})
    return pd.DataFrame(rows, columns=["driver_id", "status", "zone", "dest_zone", "lat", "lon", "to_lat",
                                       "to_lon", "color", "tip"])


def request_frame(requests, now_ms):
    """Ride requests of the last REQUEST_SHOW_SEC seconds; older ones fade out."""
    rows = []
    for e in requests:
        age = (now_ms - e["produced_at_ms"]) / 1000
        if age > REQUEST_SHOW_SEC or age < -2:
            continue
        accepted = bool(e.get("accepted", True))
        alpha = int(230 * (1 - max(age, 0) / REQUEST_SHOW_SEC)) + 25
        verdict = "accepted" if accepted else "declined (too expensive)"
        rows.append({"lat": e["lat"], "lon": e["lon"], "accepted": accepted,
                     "color": REQUEST_COLOR[accepted] + [alpha],
                     "tip": f"<b>🙋 Ride request</b> in {e['zone']}<br/>price {e.get('quoted_multiplier', 1.0):.1f}x"
                            f" · {verdict}"})
    return pd.DataFrame(rows, columns=["lat", "lon", "accepted", "color", "tip"])


# ----------------------------------------------------------------------------------
# Map
# ----------------------------------------------------------------------------------
def price_color(m, alpha):
    """Smooth colour scale: 1.0x green -> 1.5x amber -> 2.2x+ red."""
    stops = [(1.0, (34, 197, 94)), (1.5, (245, 166, 35)), (2.2, (229, 72, 77))]
    if m <= stops[0][0]:
        rgb = stops[0][1]
    elif m >= stops[-1][0]:
        rgb = stops[-1][1]
    else:
        for (m0, c0), (m1, c1) in zip(stops, stops[1:]):
            if m0 <= m <= m1:
                f = (m - m0) / (m1 - m0)
                rgb = tuple(int(c0[i] + (c1[i] - c0[i]) * f) for i in range(3))
                break
    return list(rgb) + [alpha]


def zone_frame(latest, forecast, focus_zone, rain_zones=()):
    price = dict(zip(latest["zone"], latest["multiplier"]))
    row_of = {r["zone"]: r for _, r in latest.iterrows()}
    rows = []
    for z in ZONE_NAMES:
        m = float(price.get(z, 1.0))
        r = row_of.get(z)
        fc = forecast.get(z, {}).get("predicted_multiplier")
        tip = f"<b>{z}</b><br/>Price now: <b>{m:.1f}x</b>"
        if r is not None:
            tip += (f" ({r['status']})<br/>Riders (last city hour): {int(r['requests'])}"
                    f"<br/>Free drivers: {float(r['available_drivers']):.1f}")
        if fc is not None:
            tip += f"<br/>Forecast in 1 city hour: <b>{fc:.1f}x</b>"
        rain = z in rain_zones
        if rain:
            tip += "<br/>🌧️ raining here"
        tip += "<br/><i>click for details</i>"
        focus = z == focus_zone
        rows.append({"zone": z, "polygon": ZONE_POLYGONS[z], "multiplier": m,
                     "fill": price_color(m, 120 if focus else 85),
                     "line": [255, 255, 255, 230] if focus else price_color(m, 200),
                     "line_width": 3 if focus else 1,
                     "elevation": (m - 1) * 2500,
                     "lat": ZONES[z]["lat"], "lon": ZONES[z]["lon"],
                     "rain": rain, "label": f"{z}  {m:.1f}x" + ("  · rain" if rain else ""), "tip": tip})
    return pd.DataFrame(rows)


def view_state(show_3d=False, lat=33.625, lon=73.075, zoom=10.4):
    return pdk.ViewState(latitude=lat, longitude=lon, zoom=zoom,
                         pitch=45 if show_3d else 0, bearing=-15 if show_3d else 0)


def moves_layer(moves):
    """Arrows (arcs) for suggested driver moves between zones: thicker = more drivers."""
    rows = [{"from_lon": ZONES[m["from"]]["lon"], "from_lat": ZONES[m["from"]]["lat"],
             "to_lon": ZONES[m["to"]]["lon"], "to_lat": ZONES[m["to"]]["lat"],
             "width": 2 + 1.2 * min(m["drivers"], 8),
             "tip": f"<b>Suggested move</b><br/>{m['drivers']} free driver(s): {m['from']} → {m['to']}<br/>"
                    f"{m['eta_min']} city min · about +PKR {m['gain_pkr']:,} on the next trip"} for m in moves]
    return pdk.Layer("ArcLayer", pd.DataFrame(rows), id="moves", get_source_position=["from_lon", "from_lat"],
                     get_target_position=["to_lon", "to_lat"], get_source_color=[251, 146, 60, 230],
                     get_target_color=[229, 72, 77, 255], get_width="width", width_units="'pixels'",
                     get_height=0.6, pickable=True)


def build_deck(latest, forecast, cars, requests, focus_zone=None, show_3d=False, show_trip_lines=False,
               rain_zones=(), moves=(), extra_layers=(), view=None, show_cars=True, show_requests=True):
    zones = zone_frame(latest, forecast, focus_zone, rain_zones)
    layers = [
        pdk.Layer("PolygonLayer", zones, id="zones", get_polygon="polygon", get_fill_color="fill",
                  get_line_color="line", get_line_width="line_width", line_width_units="'pixels'",
                  stroked=True, filled=True, pickable=True, auto_highlight=True,
                  highlight_color=[255, 255, 255, 40],
                  extruded=show_3d, get_elevation="elevation", wireframe=show_3d),
    ]
    rainy = zones[zones["rain"]]
    if not rainy.empty:
        layers.append(pdk.Layer("PolygonLayer", rainy, id="rain", get_polygon="polygon",
                                get_fill_color=[96, 165, 250, 70], get_line_color=[147, 197, 253, 220],
                                get_line_width=2, line_width_units="'pixels'", stroked=True, filled=True))
    if not show_cars:
        cars = cars.iloc[0:0]
    if not show_requests:
        requests = requests.iloc[0:0]
    moving = cars[cars["to_lat"].notna()]
    if show_trip_lines:
        lines = moving
    else:
        lines = moving[moving["status"] == "repositioning"]
    if not lines.empty:
        layers.append(pdk.Layer("LineLayer", lines, id="routes", get_source_position=["lon", "lat"],
                                get_target_position=["to_lon", "to_lat"],
                                get_color="color", opacity=0.45, get_width=1.5, width_units="'pixels'"))
    layers += [
        pdk.Layer("ScatterplotLayer", requests, id="requests", get_position=["lon", "lat"],
                  get_fill_color="color", get_radius=70, radius_min_pixels=2, radius_max_pixels=5,
                  pickable=True),
        pdk.Layer("ScatterplotLayer", cars, id="cars", get_position=["lon", "lat"], get_fill_color="color",
                  get_radius=110, radius_min_pixels=3.5, radius_max_pixels=9, stroked=True,
                  get_line_color=[15, 23, 42, 255], line_width_min_pixels=1, pickable=True),
        pdk.Layer("TextLayer", zones, id="labels", get_position=["lon", "lat"], get_text="label",
                  get_size=12, get_color=[255, 255, 255, 255], font_weight=700,
                  font_family="'Helvetica Neue, Arial, sans-serif'",
                  get_alignment_baseline="'center'", background=True,
                  get_background_color=[15, 23, 42, 190], background_padding=[5, 2]),
    ]
    if moves:
        layers.insert(-1, moves_layer(moves))
    layers[-1:-1] = list(extra_layers)
    return pdk.Deck(layers=layers, initial_view_state=view or view_state(show_3d), map_provider="carto",
                    map_style=pdk.map_styles.CARTO_DARK,
                    tooltip={"html": "{tip}", "style": {"backgroundColor": "#0f172a", "color": "#e2e8f0",
                                                        "fontSize": "13px", "borderRadius": "6px"}})


def legend_html(cars, requests):
    counts = cars["status"].value_counts().to_dict() if not cars.empty else {}
    declined = int((~requests["accepted"]).sum()) if not requests.empty else 0

    def dot(color, text):
        rgb = ",".join(str(c) for c in color[:3])
        return (f"<span style='display:inline-flex;align-items:center;margin-right:14px'>"
                f"<span style='width:10px;height:10px;border-radius:50%;background:rgb({rgb});"
                f"display:inline-block;margin-right:5px'></span>{text}</span>")

    parts = [dot(s["color"], f"<b>{counts.get(k, 0)}</b>&nbsp;{s['label']}") for k, s in CAR_STYLE.items()]
    parts.append(dot(REQUEST_COLOR[True], f"<b>{len(requests) - declined}</b>&nbsp;ride requests"))
    parts.append(dot(REQUEST_COLOR[False], f"<b>{declined}</b>&nbsp;declined (price)"))
    bar = ("<span style='display:inline-flex;align-items:center'>price&nbsp;1.0x&nbsp;"
           "<span style='width:90px;height:8px;border-radius:4px;display:inline-block;"
           "background:linear-gradient(90deg,rgb(34,197,94),rgb(245,166,35),rgb(229,72,77))'></span>"
           "&nbsp;2.2x+</span>")
    return f"<div style='font-size:0.85rem;line-height:1.9'>{''.join(parts)}{bar}</div>"


def free_cars_per_zone(cars):
    free = cars[cars["status"] == "available"]
    return free["zone"].value_counts().to_dict() if not free.empty else {}


def live_cars(city_feed):
    """(cars, requests) DataFrames for the map, positions computed for this moment."""
    now_ms = time.time() * 1000
    drivers, requests = city_feed.snapshot()
    return car_frame(drivers, now_ms), request_frame(requests, now_ms)
