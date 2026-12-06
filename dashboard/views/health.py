"""System Health page: is every part of the pipeline running, and how fast?"""

import os
import time

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from common import FORECAST_EVAL_CSV, METRICS_CSV, get_city_feed, get_feed, load_prices, sim_status

MARGIN = dict(l=10, r=10, t=40, b=10)


@st.fragment(run_every=2)
def health():
    feed, city = get_feed(), get_city_feed()
    status = sim_status()
    data = load_prices()

    st.markdown("#### Pipeline")
    c = st.columns(5)
    c[0].metric("Simulator", f"{status['events_per_sec']:.0f} ev/s" if status else "⚪ stopped",
                f"{status['send_failures']} send failures" if status else None, delta_color="off", delta_arrow="off")
    c[1].metric("Kafka", "🟢 connected" if feed.connected else "🔴 offline",
                "dashboard is showing saved CSV" if not feed.connected else
                f"{feed.messages:,} prices received", delta_color="off", delta_arrow="off")
    if os.path.exists(METRICS_CSV):
        try:
            m = pd.read_csv(METRICS_CSV)
            last = m.tail(12)
            c[2].metric("Spark engine", f"{last['processed_rows_per_sec'].mean():.0f} rows/s",
                        f"batch {last['batch_duration_ms'].mean() / 1000:.1f} s · "
                        f"{int(m['query_restarts'].max())} restarts", delta_color="off", delta_arrow="off")
        except Exception:
            m = None
    else:
        m = None
        c[2].metric("Spark engine", "⚪ no metrics")
    if data is not None:
        df = data[0]
        age = time.time() - df["published_at_ms"].max() / 1000 if "published_at_ms" in df else None
        c[3].metric("Prices topic", f"{df['window_end_ms'].nunique()} windows",
                    f"last price {age:.0f} s ago" if age is not None else None, delta_color="off", delta_arrow="off")
    if os.path.exists(FORECAST_EVAL_CSV):
        c[4].metric("Forecast service", "🟢 running" if time.time() - os.path.getmtime(FORECAST_EVAL_CSV) < 120
                    else "⚪ stopped")
    else:
        c[4].metric("Forecast service", "⚪ not started")

    if status:
        st.markdown("#### City right now")
        c = st.columns(6)
        c[0].metric("Drivers online", f"{status['drivers_online']} / {status['drivers_total']}")
        c[1].metric("🟢 Free", status["drivers_free"])
        c[2].metric("🔵 On a trip", status["drivers_on_trip"])
        c[3].metric("🟠 Driving to surge", status["drivers_repositioning"])
        c[4].metric("Riders waiting", status["riders_waiting"])
        c[5].metric("Live cars on map", len([d for d in city.snapshot()[0] if d["status"] != "offline"]))

    left, right = st.columns(2)
    if data is not None:
        df = data[0]
        recent = df[df["window_end_ms"] >= df["window_end_ms"].max() - 15 * 60 * 1000]
        lat = recent.groupby("time")["latency_ms"].max() / 1000
        with left:
            fig = go.Figure(go.Scatter(x=lat.index, y=lat.values, mode="lines+markers", line=dict(color="#f97316")))
            fig.add_hline(y=lat.quantile(0.95), line_dash="dot", annotation_text=f"p95 {lat.quantile(0.95):.1f} s")
            fig.update_layout(height=300, margin=MARGIN, title="Price latency (window close → price published)",
                              yaxis_title="seconds")
            st.plotly_chart(fig, width="stretch")
    if m is not None and not m.empty:
        mm = m.tail(300).copy()
        mm["time"] = pd.to_datetime(mm["time"], utc=True).dt.tz_convert("Asia/Karachi")
        mm = mm[mm["time"] >= mm["time"].max() - pd.Timedelta(minutes=20)]      # this run only, not old runs
        with right:
            fig = go.Figure()
            fig.add_trace(go.Bar(x=mm["time"], y=mm["batch_duration_ms"] / 1000, name="batch time (s)",
                                 marker_color="#3b82f6"))
            fig.add_trace(go.Scatter(x=mm["time"], y=mm["processed_rows_per_sec"], name="rows/s", yaxis="y2",
                                     line=dict(color="#22c55e")))
            fig.update_layout(height=300, margin=MARGIN, title="Spark micro-batches",
                              yaxis=dict(title="seconds"), yaxis2=dict(overlaying="y", side="right", title="rows/s"),
                              legend=dict(orientation="h", y=-0.25))
            st.plotly_chart(fig, width="stretch")
        c = st.columns(4)
        c[0].metric("Late rows dropped (total)", int(m["late_rows_dropped"].sum()),
                    help="Events older than the 60 s watermark")
        c[1].metric("State rows", int(m["state_rows"].iloc[-1]), help="Spark state store size (open windows)")
        c[2].metric("Prices waiting to publish", int(m["prices_pending"].iloc[-1]),
                    help="Kept in a retry buffer if Kafka is down")
        c[3].metric("Publish failures", int(m["publish_failures"].sum()))


def page():
    st.markdown("## 🩺 System health")
    st.caption("Simulator → Kafka → Spark Structured Streaming → surge-prices → forecast + dashboard")
    health()
