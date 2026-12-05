"""
SurgeFlow - Live Dashboard (Streamlit)

Shows live surge prices from the Kafka topic 'surge-prices' on a map of Islamabad,
driver suggestions, price history, system health, and lets you control the city
(rain, special events, rush hour, load testing).

Run:
  streamlit run dashboard/app.py
"""

import json
import os
import sys
import threading
import time
import warnings
from collections import deque

import pandas as pd
import plotly.graph_objects as go
import pydeck as pdk
import streamlit as st

PROJECT_HOME = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(PROJECT_HOME, "simulator"))
from config import (CONTROL_FILE, DEFAULT_CONTROL, KAFKA_BOOTSTRAP, STATUS_FILE,  # noqa: E402
                    TOPIC_FORECAST, TOPIC_PRICES, ZONE_NAMES, ZONES)

warnings.filterwarnings("ignore", message=".*does not implement kafka.serializer.*")   # kafka-python 3 notice

CONTROL_PATH = os.path.join(PROJECT_HOME, CONTROL_FILE)
STATUS_PATH = os.path.join(PROJECT_HOME, STATUS_FILE)
OUTPUT_DIR = os.environ.get("SURGEFLOW_OUTPUT_DIR", os.path.join(PROJECT_HOME, "output"))
PRICES_CSV = os.path.join(OUTPUT_DIR, "prices.csv")
METRICS_CSV = os.path.join(OUTPUT_DIR, "engine_metrics.csv")
FORECASTS_CSV = os.path.join(OUTPUT_DIR, "forecasts.csv")
FORECAST_EVAL_CSV = os.path.join(OUTPUT_DIR, "forecast_eval.csv")
PRICE_CAP = 2.5
TZ = "Asia/Karachi"

STATUS_STYLE = {
    "normal": {"emoji": "🟢", "color": [46, 160, 67]},
    "busy":   {"emoji": "🟡", "color": [245, 166, 35]},
    "surge":  {"emoji": "🔴", "color": [220, 53, 69]},
}

st.set_page_config(page_title="SurgeFlow | Live Surge Pricing", page_icon="⚡", layout="wide")


# ----------------------------------------------------------------------------------
# Live feed: background thread that consumes the Kafka topics 'surge-prices' and 'surge-forecast'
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
        if not self.connected:           # offline mode: read what the engine saved to CSV
            self.records.clear()
            self._seed_from_csv()
        with self.lock:
            df = pd.DataFrame(list(self.records))
        if df.empty:
            return df
        df = df.drop_duplicates(subset=["zone", "window_end_ms"], keep="last")
        if "smoothed_multiplier" not in df:                  # CSV from an older engine version
            df["smoothed_multiplier"] = df["multiplier"]
        df["time"] = pd.to_datetime(df["window_end_ms"], unit="ms", utc=True).dt.tz_convert(TZ)
        return df.sort_values("window_end_ms")

    def forecast_for(self, latest):
        """Forecast per zone, only if it was made for (about) the window that is shown now."""
        newest = latest["window_end_ms"].max()
        out = {}
        for zone, f in list(self.forecasts.items()):
            if newest - f["made_at_window_ms"] <= 30_000:
                out[zone] = f
        return out


@st.cache_resource
def get_feed():
    return PriceFeed(KAFKA_BOOTSTRAP)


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


CLOCK_MODES = {
    "⏱️ Live city clock": None,
    "🌅 Morning rush (08:30)": 8.5,
    "☀️ Quiet midday (13:00)": 13.0,
    "🌆 Evening rush (17:30)": 17.5,
    "🌙 Night (03:00)": 3.0,
}
EVENT_NONE = "No event"


def clock_label(hour):
    for label, h in CLOCK_MODES.items():
        if h == hour:
            return label
    return list(CLOCK_MODES)[0]


def init_widgets():
    if "ui_ready" in st.session_state:
        return
    c = read_control()
    st.session_state.weather = "🌧️ Rain" if c["weather"] == "rain" else "☀️ Clear"
    st.session_state.event = c["event_zone"] or EVENT_NONE
    st.session_state.clock = clock_label(c["fixed_hour"])
    st.session_state.rate_scale = float(c["rate_scale"])
    st.session_state.late_pct = float(c["late_pct"])
    st.session_state.dup_pct = float(c["dup_pct"])
    st.session_state.ui_ready = True


def save_widgets():
    write_control({
        "weather": "rain" if st.session_state.weather == "🌧️ Rain" else "clear",
        "event_zone": None if st.session_state.event == EVENT_NONE else st.session_state.event,
        "fixed_hour": CLOCK_MODES[st.session_state.clock],
        "rate_scale": st.session_state.rate_scale,
        "late_pct": st.session_state.late_pct,
        "dup_pct": st.session_state.dup_pct,
    })


def scenario(weather, event, clock):
    st.session_state.weather, st.session_state.event, st.session_state.clock = weather, event, clock
    save_widgets()


# ----------------------------------------------------------------------------------
# Sidebar: city control panel
# ----------------------------------------------------------------------------------
def sidebar():
    init_widgets()
    sb = st.sidebar
    sb.title("🎮 City control")
    sb.caption("Changes reach the simulator within a second.")

    sb.subheader("Quick scenarios")
    sb.button("🌧️ Rainy evening rush", width="stretch",
              on_click=scenario, args=("🌧️ Rain", EVENT_NONE, "🌆 Evening rush (17:30)"))
    sb.button("🏏 Cricket match at Saddar", width="stretch",
              on_click=scenario, args=("☀️ Clear", "Saddar", "🌆 Evening rush (17:30)"))
    sb.button("↩️ Back to normal", width="stretch",
              on_click=scenario, args=("☀️ Clear", EVENT_NONE, "⏱️ Live city clock"))

    sb.subheader("Manual control")
    sb.radio("Weather", ["☀️ Clear", "🌧️ Rain"], key="weather", horizontal=True, on_change=save_widgets)
    sb.selectbox("Special event (concert, match...)", [EVENT_NONE] + ZONE_NAMES, key="event", on_change=save_widgets)
    sb.selectbox("City clock", list(CLOCK_MODES), key="clock", on_change=save_widgets)

    with sb.expander("🧪 Testing (load, late & duplicate events)"):
        st.slider("Demand multiplier (load test)", 0.5, 30.0, step=0.5, key="rate_scale", on_change=save_widgets)
        st.slider("Late events %", 0.0, 30.0, step=1.0, key="late_pct", on_change=save_widgets)
        st.slider("Duplicate events %", 0.0, 30.0, step=1.0, key="dup_pct", on_change=save_widgets)

    sb.divider()
    sb.caption(f"Fair price cap: **{PRICE_CAP}x** · Window 60 s, slide 10 s · Watermark 60 s · "
               "1 real minute = 1 city hour")


# ----------------------------------------------------------------------------------
# Main page pieces
# ----------------------------------------------------------------------------------
def header(status):
    left, right = st.columns([3, 2])
    left.markdown("## ⚡ SurgeFlow")
    left.caption("Real-time surge pricing for Islamabad · Kafka → Spark Structured Streaming → surge-prices → dashboard")
    if status:
        h = status["sim_hour"]
        weather = "🌧️ Rain" if status["weather"] == "rain" else "☀️ Clear"
        event = f" · 🏏 Event in **{status['event_zone']}**" if status.get("event_zone") else ""
        right.markdown(f"#### 🕒 City time {int(h):02d}:{int((h % 1) * 60):02d} &nbsp; {weather}{event}")


def kpis(latest, prev, status):
    c = st.columns(6)
    live_status = status if status and time.time() - status.get("updated_at", 0) < 5 else None
    avg_now = latest["multiplier"].mean()
    avg_prev = prev["multiplier"].mean() if not prev.empty else avg_now
    c[0].metric("Average price", f"{avg_now:.2f}x", f"{avg_now - avg_prev:+.2f}", delta_color="inverse")
    c[1].metric("Zones in surge", f"{(latest['status'] == 'surge').sum()} / {len(latest)}")
    c[2].metric("Ride requests (last 60 s)", int(latest["requests"].sum()),
                help="60 real seconds = 1 city hour")
    c[3].metric("Free drivers (avg)", int(round(latest["available_drivers"].sum())),
                help="Average number of free drivers during the window, from driver heartbeats")
    if live_status and live_status.get("accepted"):
        rate = live_status["cancelled"] / max(live_status["accepted"], 1) * 100
        c[4].metric("Riders cancelled", f"{rate:.1f}%", f"{live_status.get('riders_waiting', 0)} waiting now",
                    delta_color="off", help="Riders who accepted the price but no driver came in time")
    else:
        c[4].metric("Riders cancelled", "–")
    c[5].metric("Price latency", f"{latest['latency_ms'].max() / 1000:.1f} s",
                help="Time from a window closing to its price being published")


def city_map(latest):
    data = latest.copy()
    data["color"] = data["status"].map(lambda s: STATUS_STYLE[s]["color"] + [170])
    data["radius"] = 550 + 350 * (data["multiplier"] - 1)
    data["label"] = data.apply(lambda r: f"{r['zone']} {r['multiplier']:.1f}x", axis=1)
    circles = pdk.Layer("ScatterplotLayer", data, get_position=["lon", "lat"], get_fill_color="color",
                        get_radius="radius", pickable=True, stroked=True, get_line_color=[255, 255, 255],
                        line_width_min_pixels=1)
    labels = pdk.Layer("TextLayer", data, get_position=["lon", "lat"], get_text="label", get_size=12,
                       get_color=[20, 20, 20], get_alignment_baseline="'top'", get_pixel_offset=[0, 12],
                       font_weight=700)
    view = pdk.ViewState(latitude=33.625, longitude=73.075, zoom=10.0)
    tooltip = {"html": "<b>{zone}</b><br/>Price: <b>{multiplier}x</b> ({status})<br/>"
                       "Riders: {requests} · Free drivers: {available_drivers}<br/>Ratio: {ratio}"}
    st.pydeck_chart(pdk.Deck(layers=[circles, labels], initial_view_state=view, tooltip=tooltip,
                             map_provider="carto", map_style="light"), height=430)


def zone_table(latest, prev, forecast):
    prev_price = dict(zip(prev["zone"], prev["multiplier"])) if not prev.empty else {}
    rows = []
    for _, r in latest.sort_values("multiplier", ascending=False).iterrows():
        before = prev_price.get(r["zone"], r["multiplier"])
        trend = "▲" if r["multiplier"] > before else ("▼" if r["multiplier"] < before else "•")
        rows.append({
            "": STATUS_STYLE[r["status"]]["emoji"],
            "Zone": r["zone"],
            "Price": r["multiplier"],
            "Trend": trend,
            "In 1 h": forecast[r["zone"]]["predicted_multiplier"] if r["zone"] in forecast else None,
            "Riders": int(r["requests"]),
            "Drivers": round(float(r["available_drivers"]), 1),
            "Ratio": r["ratio"],
        })
    st.dataframe(pd.DataFrame(rows), hide_index=True, width="stretch", height=400,
                 column_config={
                     "Price": st.column_config.ProgressColumn("Price", format="%.1fx", min_value=1.0,
                                                              max_value=PRICE_CAP),
                     "In 1 h": st.column_config.NumberColumn(format="%.1fx",
                                                             help="ML forecast: price 1 city hour (60 s) from now"),
                     "Drivers": st.column_config.NumberColumn(format="%.1f", help="average free drivers"),
                     "Ratio": st.column_config.NumberColumn(format="%.2f", help="ride requests / free drivers"),
                 })


def driver_suggestions(latest, forecast):
    st.markdown("#### 🚗 Driver suggestions")
    data = latest.copy()
    expected = pd.to_numeric(data["zone"].map(lambda z: forecast[z]["predicted_multiplier"] if z in forecast else None))
    data["expected"] = expected.fillna(data["multiplier"])
    # a zone is worth driving to if it is expensive now AND still expected to be expensive when you arrive
    data["score"] = data[["multiplier", "expected"]].min(axis=1)
    hot = data[data["score"] >= 1.3].sort_values("score", ascending=False)
    calm = data[(data["ratio"] < 2.0) & (data["available_drivers"] >= 3)] \
        .sort_values("available_drivers", ascending=False)
    rising = data[(data["expected"] - data["multiplier"] >= 0.3)].sort_values("expected", ascending=False)
    if hot.empty and rising.empty:
        st.success("City is balanced. No repositioning needed right now.")
        return
    calm_list = list(calm.itertuples())
    for i, h in enumerate(hot.head(4).itertuples()):
        src = f"Drivers in **{calm_list[i].zone}** ({calm_list[i].available_drivers:.0f} free) → " \
            if i < len(calm_list) else ""
        st.markdown(f"{STATUS_STYLE[h.status]['emoji']} {src}go to **{h.zone}**: **{h.multiplier:.1f}x** now, "
                    f"expected **{h.expected:.1f}x** in 1 city hour")
    for r in rising.head(2).itertuples():
        if r.zone not in set(hot.head(4)["zone"]):
            st.markdown(f"🔮 **{r.zone}** is expected to rise from {r.multiplier:.1f}x to **{r.expected:.1f}x**")


def charts(df):
    end = df["window_end_ms"].max()
    recent = df[df["window_end_ms"] >= end - 15 * 60 * 1000]
    tab1, tab2, tab3 = st.tabs(["📈 Prices over time", "⚖️ Riders vs drivers", "🧮 Smoothing effect"])

    with tab1:
        fig = go.Figure()
        for zone in ZONE_NAMES:
            z = recent[recent["zone"] == zone]
            fig.add_trace(go.Scatter(x=z["time"], y=z["multiplier"], mode="lines", name=zone, line_shape="hv"))
        fig.add_hline(y=PRICE_CAP, line_dash="dash", line_color="gray", annotation_text="fair price cap")
        fig.update_layout(height=340, margin=dict(l=10, r=10, t=10, b=10), yaxis_title="price multiplier",
                          yaxis_range=[0.9, PRICE_CAP + 0.2], legend=dict(orientation="h", y=-0.2))
        st.plotly_chart(fig, width="stretch")

    zone = st.session_state.get("chart_zone", ZONE_NAMES[0])
    z = recent[recent["zone"] == zone]
    with tab2:
        fig = go.Figure()
        fig.add_trace(go.Scatter(x=z["time"], y=z["requests"], name="ride requests", fill="tozeroy"))
        fig.add_trace(go.Scatter(x=z["time"], y=z["available_drivers"], name="free drivers"))
        fig.update_layout(height=300, margin=dict(l=10, r=10, t=30, b=10), title=f"{zone}: last 15 minutes",
                          legend=dict(orientation="h", y=-0.2))
        st.plotly_chart(fig, width="stretch")
    with tab3:
        fig = go.Figure()
        fig.add_trace(go.Scatter(x=z["time"], y=z["target_multiplier"], name="raw price (no smoothing)",
                                 line=dict(dash="dot"), line_shape="hv"))
        fig.add_trace(go.Scatter(x=z["time"], y=z["multiplier"], name="published price (smoothed)",
                                 line=dict(width=3), line_shape="hv"))
        changes_raw = (z["target_multiplier"].round(1).diff().abs() > 0).sum()
        changes_pub = (z["multiplier"].diff().abs() > 0).sum()
        fig.update_layout(height=300, margin=dict(l=10, r=10, t=30, b=10),
                          title=f"{zone}: price changes, raw {changes_raw} vs smoothed {changes_pub}",
                          legend=dict(orientation="h", y=-0.2))
        st.plotly_chart(fig, width="stretch")


def system_health(feed, df, status):
    st.markdown("#### 🩺 System health")
    c = st.columns(6)
    if feed.connected:
        age = f"{time.time() - feed.last_message_at:.0f}s ago" if feed.last_message_at else "waiting..."
        c[0].metric("Kafka feed", "🟢 connected", age, delta_color="off")
    else:
        c[0].metric("Kafka feed", "🔴 offline", "showing saved CSV", delta_color="off")

    if status and time.time() - status["updated_at"] < 5:
        c[1].metric("Simulator", f"{status['events_per_sec']:.0f} ev/s",
                    f"{status['send_failures']} send failures", delta_color="off")
    else:
        c[1].metric("Simulator", "⚪ stopped")

    last5 = df[df["window_end_ms"] >= df["window_end_ms"].max() - 5 * 60 * 1000]
    lat = last5.groupby("window_end_ms")["latency_ms"].max() / 1000
    c[2].metric("Latency avg / p95", f"{lat.mean():.1f}s / {lat.quantile(0.95):.1f}s")

    if os.path.exists(METRICS_CSV):
        try:
            m = pd.read_csv(METRICS_CSV).tail(12)
            c[3].metric("Spark throughput", f"{m['processed_rows_per_sec'].mean():.0f} rows/s",
                        f"batch {m['batch_duration_ms'].mean() / 1000:.1f}s", delta_color="off")
            dropped = int(pd.read_csv(METRICS_CSV)["late_rows_dropped"].sum())
            c[4].metric("Late rows dropped", dropped, help="Events older than the 60 s watermark")
        except Exception:
            pass

    if os.path.exists(FORECAST_EVAL_CSV):
        try:
            ev = pd.read_csv(FORECAST_EVAL_CSV).tail(600)
            c[5].metric("Forecast error (MAE)", f"{ev['abs_error'].mean():.2f}x",
                        f"{ev['persistence_abs_error'].mean():.2f}x if we assume no change", delta_color="off",
                        help="Live check: forecast made 60 s ago vs the real price now")
        except Exception:
            pass
    else:
        c[5].metric("Forecast", "⚪ not running", help="Start it with: python ml/forecast_service.py")


# ----------------------------------------------------------------------------------
# Page
# ----------------------------------------------------------------------------------
sidebar()
feed = get_feed()


@st.fragment(run_every=2)
def live():
    status = read_json(STATUS_PATH, None)
    header(status)
    df = feed.frame()
    if df.empty:
        st.info("Waiting for prices... Start Kafka, the simulator and the pricing engine.")
        return
    ends = sorted(df["window_end_ms"].unique())
    latest = df[df["window_end_ms"] == ends[-1]]
    prev = df[df["window_end_ms"] == ends[-2]] if len(ends) > 1 else latest.iloc[0:0]

    forecast = feed.forecast_for(latest)
    kpis(latest, prev, status)
    left, right = st.columns([1.25, 1])
    with left:
        city_map(latest)
    with right:
        zone_table(latest, prev, forecast)
    a, b = st.columns([3, 2])
    with a:
        charts(df)
    with b:
        st.selectbox("Zone for detail charts", ZONE_NAMES, key="chart_zone")
        driver_suggestions(latest, forecast)
    system_health(feed, df, status)


live()