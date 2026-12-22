"""
SurgeFlow dashboard - shared parts used by every page:
  - PriceFeed : background thread reading the Kafka topics 'surge-prices' and 'surge-forecast'
  - the city control panel in the sidebar (writes runtime/control.json for the simulator)
  - the top bar (city clock, weather, live status), alerts, small helpers and the CSS look
"""

import json
import os
import sys
import threading
import time
import warnings
from collections import deque

import pandas as pd
import streamlit as st
import streamlit.components.v1 as components

PROJECT_HOME = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(PROJECT_HOME, "simulator"))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from config import (CONTROL_FILE, DEFAULT_CONTROL, KAFKA_BOOTSTRAP, STATUS_FILE,  # noqa: E402
                    TOPIC_FORECAST, TOPIC_PRICES, ZONE_NAMES)
from live_map import MAP_LOOKS, CityFeed  # noqa: E402

warnings.filterwarnings("ignore", message=".*does not implement kafka.serializer.*")   # kafka-python 3 notice

CONTROL_PATH = os.path.join(PROJECT_HOME, CONTROL_FILE)
STATUS_PATH = os.path.join(PROJECT_HOME, STATUS_FILE)
OUTPUT_DIR = os.environ.get("SURGEFLOW_OUTPUT_DIR", os.path.join(PROJECT_HOME, "output"))
PRICES_CSV = os.path.join(OUTPUT_DIR, "prices.csv")
METRICS_CSV = os.path.join(OUTPUT_DIR, "engine_metrics.csv")
FORECASTS_CSV = os.path.join(OUTPUT_DIR, "forecasts.csv")
FORECAST_EVAL_CSV = os.path.join(OUTPUT_DIR, "forecast_eval.csv")
RESULTS_DIR = os.path.join(PROJECT_HOME, "docs", "results")
ASSETS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "assets")
PRICE_CAP = 2.5
TZ = "Asia/Karachi"

STATUS_STYLE = {
    "normal": {"emoji": "🟢", "color": [34, 197, 94], "hex": "#22c55e"},
    "busy":   {"emoji": "🟡", "color": [245, 166, 35], "hex": "#f5a623"},
    "surge":  {"emoji": "🔴", "color": [229, 72, 77], "hex": "#e5484d"},
}


# ----------------------------------------------------------------------------------
# Live price feed: background thread that consumes 'surge-prices' and 'surge-forecast'
# (falls back to output/prices.csv and output/forecasts.csv if Kafka is not reachable)
# ----------------------------------------------------------------------------------
class PriceFeed:
    def __init__(self, bootstrap):
        self.bootstrap = bootstrap
        self.records = deque(maxlen=30000)
        self.forecasts = {}               # zone -> latest forecast record
        self.lock = threading.Lock()
        self.connected = False
        self.last_message_at = None
        self.messages = 0
        self._cache = (0.0, None)         # (time, DataFrame): pages ask several times per second
        self._seed_from_csv()
        threading.Thread(target=self._run, daemon=True).start()

    def _seed_from_csv(self):
        """Load recent history so charts are not empty when the dashboard starts."""
        if os.path.exists(PRICES_CSV):
            try:
                df = pd.read_csv(PRICES_CSV).tail(3000)
                with self.lock:
                    self.records.extend(df.to_dict("records"))
            except Exception:
                pass
        if os.path.exists(FORECASTS_CSV):
            try:
                for rec in pd.read_csv(FORECASTS_CSV).tail(50).to_dict("records"):
                    self._add_forecast(rec)
            except Exception:
                pass

    def _add_forecast(self, rec):
        old = self.forecasts.get(rec["zone"])
        if old is None or rec["made_at_window_ms"] >= old["made_at_window_ms"]:
            self.forecasts[rec["zone"]] = rec

    def _run(self):
        while True:
            try:
                from kafka import KafkaConsumer
                consumer = KafkaConsumer(
                    TOPIC_PRICES, TOPIC_FORECAST,
                    bootstrap_servers=self.bootstrap,
                    auto_offset_reset="latest",
                    enable_auto_commit=False,
                    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                )
                self.connected = True
                while True:
                    for tp, msgs in consumer.poll(timeout_ms=1000).items():
                        with self.lock:
                            for m in msgs:
                                if tp.topic == TOPIC_FORECAST:
                                    self._add_forecast(m.value)
                                    continue
                                self.records.append(m.value)
                                self.messages += 1
                        self.last_message_at = time.time()
            except Exception:
                self.connected = False
                time.sleep(5)     # Kafka down -> retry

    def frame(self):
        """All recent prices as a DataFrame (one row per zone and window)."""
        at, cached = self._cache
        if cached is not None and time.time() - at < 0.8:
            return cached
        if not self.connected:           # offline mode: read what the engine saved to CSV
            self.records.clear()
            self._seed_from_csv()
        with self.lock:
            df = pd.DataFrame(list(self.records))
        if not df.empty:
            df = df.drop_duplicates(subset=["zone", "window_end_ms"], keep="last")
            if "smoothed_multiplier" not in df:                  # CSV from an older engine version
                df["smoothed_multiplier"] = df["multiplier"]
            df["time"] = pd.to_datetime(df["window_end_ms"], unit="ms", utc=True).dt.tz_convert(TZ)
            df = df.sort_values("window_end_ms")
        self._cache = (time.time(), df)
        return df

    def forecast_for(self, latest):
        """Forecast per zone, only if it was made for (about) the window that is shown now."""
        newest = latest["window_end_ms"].max()
        return {zone: f for zone, f in list(self.forecasts.items()) if newest - f["made_at_window_ms"] <= 30_000}


@st.cache_resource
def get_feed():
    return PriceFeed(KAFKA_BOOTSTRAP)


@st.cache_resource
def get_city_feed():
    return CityFeed(KAFKA_BOOTSTRAP)


def latest_prices(df):
    """(latest window, previous window) of prices."""
    ends = sorted(df["window_end_ms"].unique())
    latest = df[df["window_end_ms"] == ends[-1]]
    prev = df[df["window_end_ms"] == ends[-2]] if len(ends) > 1 else latest.iloc[0:0]
    return latest, prev


def load_prices():
    """Everything a page needs about prices, or None if there are no prices yet."""
    feed = get_feed()
    df = feed.frame()
    if df.empty:
        st.info("⏳ Waiting for prices... Start Kafka, the simulator and the pricing engine "
                "(see **How it Works → Run it**).")
        return None
    latest, prev = latest_prices(df)
    return df, latest, prev, feed.forecast_for(latest)


# ----------------------------------------------------------------------------------
# Simulator control + status files
# ----------------------------------------------------------------------------------
def read_json(path, default):
    try:
        with open(path) as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return default


def read_control():
    ctrl = dict(DEFAULT_CONTROL)
    ctrl.update(read_json(CONTROL_PATH, {}))
    return ctrl


def write_control(ctrl):
    os.makedirs(os.path.dirname(CONTROL_PATH), exist_ok=True)
    tmp = CONTROL_PATH + ".tmp"
    with open(tmp, "w") as f:
        json.dump(ctrl, f, indent=2)
    os.replace(tmp, CONTROL_PATH)


def sim_status():
    """Simulator status, or None if the simulator is not running (file older than 5 s)."""
    s = read_json(STATUS_PATH, None)
    return s if s and time.time() - s.get("updated_at", 0) < 5 else None


def rain_zones_of(ctrl_or_status):
    """Set of zones where it rains right now."""
    if not ctrl_or_status or ctrl_or_status.get("weather") != "rain":
        return set()
    zones = ctrl_or_status.get("rain_zones") or []
    return set(ZONE_NAMES) if not zones or zones == "all" else set(zones)


CLOCK_MODES = {
    "⏱️ Live city clock": None,
    "🌅 Morning rush (08:30)": 8.5,
    "☀️ Quiet midday (13:00)": 13.0,
    "🌆 Evening rush (17:30)": 17.5,
    "🌙 Night (03:00)": 3.0,
}
EVENT_NONE = "No event"
WEATHER_OPTIONS = ["☀️ Clear", "🌧️ Rain"]


def clock_label(hour):
    for label, h in CLOCK_MODES.items():
        if h == hour:
            return label
    return list(CLOCK_MODES)[0]


def init_widgets():
    if "ui_ready" in st.session_state:
        return
    c = read_control()
    st.session_state.weather = WEATHER_OPTIONS[1] if c["weather"] == "rain" else WEATHER_OPTIONS[0]
    st.session_state.rain_zones = [z for z in (c.get("rain_zones") or []) if z in ZONE_NAMES]
    st.session_state.rain_intensity = "Light" if c.get("rain_intensity") == "light" else "Heavy"
    st.session_state.event = c["event_zone"] or EVENT_NONE
    st.session_state.clock = clock_label(c["fixed_hour"])
    st.session_state.rate_scale = float(c["rate_scale"])
    st.session_state.late_pct = float(c["late_pct"])
    st.session_state.dup_pct = float(c["dup_pct"])
    st.session_state.ui_ready = True


def save_widgets():
    s = st.session_state
    write_control({
        "weather": "rain" if s.weather == WEATHER_OPTIONS[1] else "clear",
        "rain_zones": list(s.get("rain_zones", [])),
        "rain_intensity": "light" if s.get("rain_intensity") == "Light" else "heavy",
        "event_zone": None if s.event == EVENT_NONE else s.event,
        "fixed_hour": CLOCK_MODES[s.clock],
        "rate_scale": s.rate_scale,
        "late_pct": s.late_pct,
        "dup_pct": s.dup_pct,
    })


def scenario(weather, event, clock, rain_zones=(), intensity="Heavy"):
    s = st.session_state
    s.weather, s.event, s.clock = weather, event, clock
    s.rain_zones, s.rain_intensity = list(rain_zones), intensity
    save_widgets()


def sidebar():
    init_widgets()
    sb = st.sidebar
    sb.markdown("### 🎮 City control")
    sb.caption("Changes reach the simulator within a second.")

    sb.markdown("**Quick scenarios**")
    sb.button("🌧️ Rainy evening rush", width="stretch",
              on_click=scenario, args=(WEATHER_OPTIONS[1], EVENT_NONE, "🌆 Evening rush (17:30)"))
    sb.button("🌦️ Shower over F-10 & G-9", width="stretch",
              on_click=scenario, args=(WEATHER_OPTIONS[1], EVENT_NONE, "☀️ Quiet midday (13:00)", ["F-10", "G-9"]))
    sb.button("🏏 Cricket match at Saddar", width="stretch",
              on_click=scenario, args=(WEATHER_OPTIONS[0], "Saddar", "🌆 Evening rush (17:30)"))
    sb.button("↩️ Back to normal", width="stretch",
              on_click=scenario, args=(WEATHER_OPTIONS[0], EVENT_NONE, "⏱️ Live city clock"))

    sb.markdown("**Manual control**")
    sb.radio("Weather", WEATHER_OPTIONS, key="weather", horizontal=True, on_change=save_widgets)
    raining = st.session_state.weather == WEATHER_OPTIONS[1]
    sb.multiselect("Where does it rain?", ZONE_NAMES, key="rain_zones", on_change=save_widgets,
                   placeholder="Whole city", disabled=not raining,
                   help="Leave empty for rain over the whole city. Rain raises demand and slows traffic "
                        "only in these zones, and some drivers there stop working.")
    sb.radio("Rain", ["Light", "Heavy"], key="rain_intensity", horizontal=True, on_change=save_widgets,
             disabled=not raining, help="Light: demand x1.4 · Heavy: demand x1.8")
    sb.selectbox("Special event (concert, match...)", [EVENT_NONE] + ZONE_NAMES, key="event", on_change=save_widgets)
    sb.selectbox("City clock", list(CLOCK_MODES), key="clock", on_change=save_widgets)

    with sb.expander("🧪 Testing (load, late & duplicate events)"):
        st.slider("Demand multiplier (load test)", 0.5, 30.0, step=0.5, key="rate_scale", on_change=save_widgets)
        st.slider("Late events %", 0.0, 30.0, step=1.0, key="late_pct", on_change=save_widgets)
        st.slider("Duplicate events %", 0.0, 30.0, step=1.0, key="dup_pct", on_change=save_widgets)

    sb.markdown("**Map**")
    with sb:
        webgl_ok = webgl_check(key="webgl_ok", default=None)
    sb.radio("Map", ["Street map", "3D map"], key="map_kind", horizontal=True, disabled=webgl_ok is False,
             help="Street map: real map tiles, works in every browser. "
                  "3D map: price towers, needs WebGL in the browser.")
    sb.selectbox("Map look", list(MAP_LOOKS), key="map_look", disabled=st.session_state.get("map_kind") == "3D map")

    sb.divider()
    sb.caption(f"Price cap **{PRICE_CAP}x** · window 60 s, slide 10 s · watermark 60 s · "
               "**1 real minute = 1 city hour**")


# Small browser-side component (assets/webgl_check/index.html): can this browser draw the WebGL street map?
webgl_check = components.declare_component("webgl_check", path=os.path.join(ASSETS, "webgl_check"))


# ----------------------------------------------------------------------------------
# Look
# ----------------------------------------------------------------------------------
CSS = """
<style>
.block-container {padding-top: 4.2rem; padding-bottom: 2rem; max-width: 1500px;}
[data-testid="stMetric"] {background: #131c31; border: 1px solid #24304a; border-radius: 12px;
                          padding: 10px 14px;}
[data-testid="stMetricLabel"] p {color: #94a3b8; font-size: 0.82rem;}
[data-testid="stMetricValue"] {font-size: 1.6rem; font-weight: 700;}
.sf-pill {display:inline-block; padding:2px 10px; border-radius:999px; font-size:0.8rem; font-weight:600;
          margin-right:6px; border:1px solid #24304a; background:#131c31;}
.sf-card {background:#131c31; border:1px solid #24304a; border-radius:14px; padding:14px 16px; margin-bottom:10px;}
.sf-card h4 {margin:0 0 4px 0;}
.sf-big {font-size:2.4rem; font-weight:800; line-height:1.1;}
.sf-muted {color:#94a3b8; font-size:0.85rem;}
.sf-alert {border-left:3px solid #f97316; padding:6px 10px; margin-bottom:6px; background:#131c31;
           border-radius:6px; font-size:0.9rem;}
.sf-topbar {display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:8px;
            background:linear-gradient(90deg,#131c31,#0b1120); border:1px solid #24304a; border-radius:14px;
            padding:10px 16px; margin-bottom:12px;}
.sf-clock {font-size:1.35rem; font-weight:800; letter-spacing:0.5px;}
h1, h2, h3 {letter-spacing:-0.3px;}
</style>
"""


def apply_style():
    st.markdown(CSS, unsafe_allow_html=True)


def pill(text, color="#e2e8f0"):
    return f"<span class='sf-pill' style='color:{color}'>{text}</span>"


def fmt_hour(h):
    h = float(h) % 24
    return f"{int(h):02d}:{int(round((h % 1) * 60)) % 60:02d}"


def topbar():
    """City clock, weather, event and live status - shown on top of every page."""
    status = sim_status()
    feed, city = get_feed(), get_city_feed()
    left = "<span class='sf-muted'>Simulator stopped</span>"
    pills = []
    if status:
        left = f"<span class='sf-muted'>CITY TIME</span>&nbsp; <span class='sf-clock'>🕒 {fmt_hour(status['sim_hour'])}</span>"
        rain = rain_zones_of(status)
        if not rain:
            pills.append(pill("☀️ Clear"))
        else:
            heavy = status.get("rain_intensity", "heavy") != "light"
            where = "whole city" if len(rain) == len(ZONE_NAMES) else ", ".join(sorted(rain))
            pills.append(pill(f"🌧️ {'Heavy' if heavy else 'Light'} rain · {where}", "#93c5fd"))
        if status.get("event_zone"):
            pills.append(pill(f"🏏 Event in {status['event_zone']}", "#fbbf24"))
        if status.get("fixed_hour") is not None:
            pills.append(pill("⏸ clock fixed", "#94a3b8"))
    ok = "#22c55e"
    pills.append(pill("● Kafka live" if feed.connected else "● Kafka offline (CSV)", ok if feed.connected else "#e5484d"))
    pills.append(pill("● Simulator" if status else "○ Simulator", ok if status else "#94a3b8"))
    if feed.last_message_at and time.time() - feed.last_message_at < 30:
        pills.append(pill("● Pricing engine", ok))
    else:
        pills.append(pill("○ Pricing engine", "#94a3b8"))
    pills.append(pill("● Cars" if city.connected else "○ Cars", ok if city.connected else "#94a3b8"))
    st.markdown(f"<div class='sf-topbar'><div>{left}</div><div>{''.join(pills)}</div></div>",
                unsafe_allow_html=True)


# ----------------------------------------------------------------------------------
# Alerts: what changed in the city (from the price history and the forecast)
# ----------------------------------------------------------------------------------
def alerts(df, forecast, minutes=20, limit=8):
    end = df["window_end_ms"].max()
    recent = df[df["window_end_ms"] >= end - minutes * 60 * 1000]
    out = []
    for zone, g in recent.groupby("zone"):
        prev = None
        for r in g.sort_values("window_end_ms").itertuples():
            if prev is not None and r.status != prev:
                if r.status == "surge":
                    out.append((r.window_end_ms, r.city_hour, "#e5484d", f"🔴 <b>{zone}</b> entered surge "
                                f"(<b>{r.multiplier:.1f}x</b>, {int(r.requests)} riders / {r.available_drivers:.0f} free drivers)"))
                elif prev == "surge":
                    out.append((r.window_end_ms, r.city_hour, "#22c55e",
                                f"🟢 Surge over in <b>{zone}</b> (now {r.multiplier:.1f}x)"))
                elif r.status == "busy" and prev == "normal":
                    out.append((r.window_end_ms, r.city_hour, "#f5a623",
                                f"🟡 <b>{zone}</b> is getting busy ({r.multiplier:.1f}x)"))
            prev = r.status
    latest = df[df["window_end_ms"] == end]
    now_price = dict(zip(latest["zone"], latest["multiplier"]))
    hour_now = latest["city_hour"].iloc[0] if "city_hour" in latest and len(latest) else 0
    for zone, f in forecast.items():
        if f["predicted_multiplier"] >= 1.8 and now_price.get(zone, 1.0) < 1.8:
            out.append((end + 1, hour_now, "#a78bfa", f"🔮 <b>{zone}</b> is expected to surge in ~1 city hour "
                        f"({now_price.get(zone, 1.0):.1f}x → <b>{f['predicted_multiplier']:.1f}x</b>)"))
    out.sort(key=lambda a: a[0], reverse=True)
    return out[:limit]


def render_alerts(items):
    if not items:
        st.markdown("<div class='sf-alert' style='border-color:#22c55e'>✅ Calm city: no price changes "
                    "in the last 20 city hours.</div>", unsafe_allow_html=True)
        return
    html = "".join(f"<div class='sf-alert' style='border-color:{color}'>"
                   f"<span class='sf-muted'>{fmt_hour(hour) if hour == hour else ''}</span>&nbsp; {text}</div>"
                   for _, hour, color, text in items)
    st.markdown(html, unsafe_allow_html=True)
