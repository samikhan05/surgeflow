"""
SurgeFlow - live city map (used by dashboard/app.py)

CityFeed   : background thread that reads the Kafka topics 'driver-locations' and 'ride-requests'
             and keeps the latest heartbeat of every driver + the ride requests of the last seconds.
car_frame  : where every car is NOW. Moving cars are placed along their route leg
             (the simulator sends start/end point and start/end time), so they move smoothly
             between heartbeats instead of jumping every 5 s.
show_map   : the city map - zone areas coloured by price, cars by status, ride requests,
             lines for drivers driving towards surge, arrows and pins. Two ways to draw it:
             - street map (Leaflet, assets/leaflet_map/): real map tiles like Google Maps
               (light / dark / satellite), works in every browser, cars glide between updates
             - 3D map (pydeck / deck.gl): price towers, needs WebGL in the browser
"""

import json
import math
import os
import sys
import threading
import time
from collections import deque

import pandas as pd
import pydeck as pdk
import streamlit as st
import streamlit.components.v1 as components

PROJECT_HOME = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(PROJECT_HOME, "simulator"))
from config import HEARTBEAT_SEC, TOPIC_DRIVERS, TOPIC_REQUESTS, ZONE_NAMES, ZONES  # noqa: E402
from geo import ZONE_POLYGONS  # noqa: E402

ASSETS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "assets")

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
        to_lat = to_lon = from_lat = from_lon = leg_start = leg_end = None
        if "to_lat" in e:
            from_lat, from_lon, leg_start, leg_end = e["from_lat"], e["from_lon"], e["leg_start_ms"], e["leg_end_ms"]
            span = max(e["leg_end_ms"] - e["leg_start_ms"], 1)
            frac = min(1.0, max(0.0, (now_ms - e["leg_start_ms"]) / span))
            lat = e["from_lat"] + (e["to_lat"] - e["from_lat"]) * frac
            lon = e["from_lon"] + (e["to_lon"] - e["from_lon"]) * frac
            to_lat, to_lon = e["to_lat"], e["to_lon"]
        style = CAR_STYLE[e["status"]]
        where = f"→ {e['dest_zone']}" if e.get("dest_zone") else f"in {e['zone']}"
        rows.append({"driver_id": e["driver_id"], "status": e["status"], "zone": e["zone"],
                     "dest_zone": e.get("dest_zone"), "lat": lat, "lon": lon, "to_lat": to_lat, "to_lon": to_lon,
                     "from_lat": from_lat, "from_lon": from_lon, "leg_start_ms": leg_start, "leg_end_ms": leg_end,
                     "color": style["color"] + [255],
                     "tip": f"<b>🚗 {e['driver_id']}</b><br/>{style['label']} {where}"})
    return pd.DataFrame(rows, columns=["driver_id", "status", "zone", "dest_zone", "lat", "lon", "to_lat",
                                       "to_lon", "from_lat", "from_lon", "leg_start_ms", "leg_end_ms", "color", "tip"])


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


DEFAULT_VIEW = (33.625, 73.075, 10.4)       # (lat, lon, zoom) that shows the whole city


def arrow(frm, to, color, width=3, tip="", arc=True, color_to=None):
    """An arrow for show_map: frm/to = (lat, lon), color = [r, g, b, a]."""
    return {"from": frm, "to": to, "color": color, "color_to": color_to or color, "width": width, "tip": tip,
            "arc": arc}


def pin(pos, color, size=9, ring=False, tip=""):
    """A marker for show_map: pos = (lat, lon); ring = big see-through circle with a white border."""
    return {"pos": pos, "color": color, "size": size, "ring": ring, "tip": tip}


def move_arrows(moves):
    """Arrows for suggested driver moves between zones: thicker = more drivers."""
    return [arrow((ZONES[m["from"]]["lat"], ZONES[m["from"]]["lon"]), (ZONES[m["to"]]["lat"], ZONES[m["to"]]["lon"]),
                  [251, 146, 60, 230], 2 + 1.2 * min(m["drivers"], 8),
                  f"<b>Suggested move</b><br/>{m['drivers']} free driver(s): {m['from']} → {m['to']}<br/>"
                  f"{m['eta_min']} city min · about +PKR {m['gain_pkr']:,} on the next trip",
                  color_to=[229, 72, 77, 255]) for m in moves]


def _lines(cars, show_trip_lines):
    moving = cars[cars["to_lat"].notna()]
    return moving if show_trip_lines else moving[moving["status"] == "repositioning"]


# ---------------- 3D street map (pydeck / deck.gl, needs WebGL in the browser) ----------------
def build_deck(latest, forecast, cars, requests, focus_zone=None, show_3d=False, show_trip_lines=False,
               rain_zones=(), arrows=(), pins=(), view=DEFAULT_VIEW):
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
    lines = _lines(cars, show_trip_lines)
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
    ]
    a = [{"from_lon": x["from"][1], "from_lat": x["from"][0], "to_lon": x["to"][1], "to_lat": x["to"][0],
          "color": x["color"], "color_to": x["color_to"], "width": x["width"], "tip": x["tip"], "arc": x["arc"]}
         for x in arrows]
    arcs, straight = [r for r in a if r["arc"]], [r for r in a if not r["arc"]]
    if arcs:
        layers.append(pdk.Layer("ArcLayer", pd.DataFrame(arcs), id="arrows", get_source_position=["from_lon", "from_lat"],
                                get_target_position=["to_lon", "to_lat"], get_source_color="color",
                                get_target_color="color_to", get_width="width", width_units="'pixels'",
                                get_height=0.6, pickable=True))
    if straight:
        layers.append(pdk.Layer("LineLayer", pd.DataFrame(straight), id="arrow_lines",
                                get_source_position=["from_lon", "from_lat"], get_target_position=["to_lon", "to_lat"],
                                get_color="color", get_width="width", width_units="'pixels'", pickable=True))
    if pins:
        p = pd.DataFrame([{"lat": x["pos"][0], "lon": x["pos"][1], "size": x["size"], "tip": x["tip"],
                           "fill": (x["color"][:3] + [60]) if x["ring"] else x["color"],
                           "line": [255, 255, 255, 255]} for x in pins])
        layers.append(pdk.Layer("ScatterplotLayer", p, id="pins", get_position=["lon", "lat"], get_fill_color="fill",
                                get_line_color="line", stroked=True, get_radius="size", radius_units="'pixels'",
                                line_width_min_pixels=2, pickable=True))
    layers.append(pdk.Layer("TextLayer", zones, id="labels", get_position=["lon", "lat"], get_text="label",
                            get_size=12, get_color=[255, 255, 255, 255], font_weight=700,
                            font_family="'Helvetica Neue, Arial, sans-serif'",
                            get_alignment_baseline="'center'", background=True,
                            get_background_color=[15, 23, 42, 190], background_padding=[5, 2]))
    lat, lon, zoom = view
    return pdk.Deck(layers=layers, map_provider="carto", map_style=pdk.map_styles.CARTO_DARK,
                    initial_view_state=pdk.ViewState(latitude=lat, longitude=lon, zoom=zoom,
                                                     pitch=45 if show_3d else 0, bearing=-15 if show_3d else 0),
                    tooltip={"html": "{tip}", "style": {"backgroundColor": "#0f172a", "color": "#e2e8f0",
                                                        "fontSize": "13px", "borderRadius": "6px"}})


# ---------------- Street map (Leaflet, real map tiles, works in every browser - no WebGL) ----------------
leaflet_map = components.declare_component("leaflet_map", path=os.path.join(ASSETS, "leaflet_map"))
MAP_LOOKS = {"Light (like Google Maps)": "light", "Dark": "dark", "Satellite": "satellite"}


def _clean(v):
    """JSON-safe value (no NaN, numpy numbers -> Python numbers)."""
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return None
    return v.item() if hasattr(v, "item") else v


def street_args(latest, forecast, cars, requests, focus_zone, show_trip_lines, rain_zones, arrows, pins, view,
                height, tiles, view_key):
    zones = zone_frame(latest, forecast, focus_zone, rain_zones)
    line_ids = set(_lines(cars, show_trip_lines)["driver_id"]) if not cars.empty else set()
    car_cols = ["driver_id", "zone", "lat", "lon", "to_lat", "to_lon", "from_lat", "from_lon",
                "leg_start_ms", "leg_end_ms", "color", "tip"]
    args = {
        "zones": [{"zone": r.zone, "polygon": [[p[1], p[0]] for p in r.polygon], "fill": r.fill, "line": r.line,
                   "lat": r.lat, "lon": r.lon, "label": r.label, "tip": r.tip, "rain": bool(r.rain)}
                  for r in zones.itertuples()],
        "cars": [dict({k: _clean(v) for k, v in zip(car_cols, row)}, line=row[0] in line_ids)
                 for row in cars[car_cols].itertuples(index=False)],
        "requests": [{"lat": _clean(r.lat), "lon": _clean(r.lon), "color": r.color, "tip": r.tip}
                     for r in requests.itertuples()],
        "arrows": [{"from": list(x["from"]), "to": list(x["to"]), "color_to": x["color_to"], "width": x["width"],
                    "tip": x["tip"], "arc": x["arc"]} for x in arrows],
        "pins": [{"pos": list(x["pos"]), "color": x["color"], "size": x["size"], "ring": x["ring"], "tip": x["tip"]}
                 for x in pins],
        "focus": focus_zone, "show_lines": True, "height": height, "tiles": tiles, "view_key": view_key,
        "view": [view[0], view[1], view[2] + 1],           # Leaflet zoom = deck.gl zoom + 1 (256 px tiles)
        "fit": None,
    }
    if view == DEFAULT_VIEW:          # whole city: fit all zone areas
        lats = [p[1] for poly in ZONE_POLYGONS.values() for p in poly]
        lons = [p[0] for poly in ZONE_POLYGONS.values() for p in poly]
        args["fit"] = [[min(lats), min(lons)], [max(lats), max(lons)]]
    else:                             # driver / rider: show every arrow and pin completely
        pts = [p for x in arrows for p in (x["from"], x["to"])] + [x["pos"] for x in pins]
        lats, lons = [p[0] for p in pts], [p[1] for p in pts]
        if pts and max(max(lats) - min(lats), max(lons) - min(lons)) > 0.01:
            pad = 0.012                                    # a little room around (about 1 km)
            args["fit"] = [[min(lats) - pad, min(lons) - pad], [max(lats) + pad, max(lons) + pad]]
    return args


def map_mode():
    """'street' (Leaflet, default) or '3d' (deck.gl, only if the browser has WebGL)."""
    if st.session_state.get("map_kind") == "3D map" and st.session_state.get("webgl_ok") is not False:
        return "3d"
    return "street"


def show_map(latest, forecast, cars, requests, *, key, focus_zone=None, rain_zones=(), arrows=(),
             pins=(), view=DEFAULT_VIEW, show_trip_lines=False, height=560, on_click=None, view_key=None):
    """Draw the city map: real street map (Leaflet) or the 3D map (deck.gl, needs WebGL)."""
    mode = map_mode()
    key = f"{key}_{mode}"
    if mode == "street":
        tiles = MAP_LOOKS.get(st.session_state.get("map_look"), "light")
        value = leaflet_map(**street_args(latest, forecast, cars, requests, focus_zone, show_trip_lines, rain_zones,
                                          arrows, pins, view, height, tiles, view_key or str(view)),
                            key=key, default=None)
        if on_click and value and value.get("t") != st.session_state.get(key + "_t"):
            st.session_state[key + "_t"] = value["t"]           # handle every click only once
            on_click(value["kind"], value["value"], value["zone"])
    else:
        deck = build_deck(latest, forecast, cars, requests, focus_zone, True, show_trip_lines, rain_zones,
                          arrows, pins, view)

        def handler():
            objs = ((st.session_state.get(key) or {}).get("selection") or {}).get("objects") or {}
            if objs.get("zones"):
                on_click("zone", objs["zones"][0]["zone"], objs["zones"][0]["zone"])
            elif objs.get("cars"):
                on_click("car", objs["cars"][0]["driver_id"], objs["cars"][0]["zone"])
        st.pydeck_chart(deck, height=height, key=key, on_select=handler if on_click else "ignore",
                        selection_mode="single-object")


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
