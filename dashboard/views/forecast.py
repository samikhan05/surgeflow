"""Forecast page: ML price forecast 1 city hour ahead, live accuracy and offline test results."""

import json
import os

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from common import FORECAST_EVAL_CSV, PRICE_CAP, RESULTS_DIR, ZONE_NAMES, alerts, load_prices, render_alerts
from live_map import price_color

ML_DIR = os.path.join(RESULTS_DIR, "ml")


def rgb(m):
    return "rgb({},{},{})".format(*price_color(m, 255)[:3])


@st.fragment(run_every=3)
def live_forecast():
    data = load_prices()
    if data is None:
        return
    df, latest, _, forecast = data
    if not forecast:
        st.warning("No forecast yet. Start it with `python ml/forecast_service.py` (needs a few minutes "
                   "of prices to fill the lag features).")
    now = dict(zip(latest["zone"], latest["multiplier"]))
    zones = sorted(ZONE_NAMES, key=lambda z: -(forecast.get(z, {}).get("predicted_multiplier") or now.get(z, 1)))
    left, right = st.columns([1.6, 1])
    with left:
        fig = go.Figure()
        for z in zones:
            p_now = now.get(z, 1.0)
            p_fc = forecast.get(z, {}).get("predicted_multiplier")
            if p_fc is not None:
                fig.add_trace(go.Scatter(x=[p_now, p_fc], y=[z, z], mode="lines", showlegend=False,
                                         line=dict(color="#475569", width=3), hoverinfo="skip"))
        fig.add_trace(go.Scatter(x=[now.get(z, 1.0) for z in zones], y=zones, mode="markers", name="price now",
                                 marker=dict(size=13, color=[rgb(now.get(z, 1.0)) for z in zones],
                                             line=dict(color="white", width=1))))
        fz = [z for z in zones if z in forecast]
        fig.add_trace(go.Scatter(x=[forecast[z]["predicted_multiplier"] for z in fz], y=fz, mode="markers",
                                 name="forecast in 1 city hour",
                                 marker=dict(size=15, symbol="diamond", color="#a78bfa", line=dict(color="white", width=1))))
        for x, label in ((1.2, "busy"), (1.8, "surge")):
            fig.add_vline(x=x, line_dash="dot", line_color="#64748b", annotation_text=label)
        fig.update_layout(height=430, margin=dict(l=10, r=10, t=40, b=10), title="Price now → forecast (1 city hour ahead)",
                          xaxis=dict(range=[0.9, PRICE_CAP + 0.1], title="price multiplier"),
                          yaxis=dict(autorange="reversed"), legend=dict(orientation="h", y=-0.15))
        st.plotly_chart(fig, width="stretch")
    with right:
        st.markdown("#### 🔮 What the model expects")
        items = [a for a in alerts(df, forecast, limit=20) if "expected" in a[3]]
        if items:
            render_alerts(items)
        else:
            st.success("No new surge expected in the next city hour.")
        rising = sorted(((forecast[z]["predicted_multiplier"] - now.get(z, 1), z) for z in forecast), reverse=True)
        for diff, z in rising[:3]:
            if diff >= 0.2:
                st.markdown(f"📈 **{z}** rising {now.get(z, 1):.1f}x → **{forecast[z]['predicted_multiplier']:.1f}x**")
        for diff, z in rising[-3:]:
            if diff <= -0.2:
                st.markdown(f"📉 **{z}** falling {now.get(z, 1):.1f}x → **{forecast[z]['predicted_multiplier']:.1f}x**")
    live_accuracy()


def live_accuracy():
    st.markdown("#### 🎯 Live accuracy (forecast made 1 city hour ago vs the real price now)")
    if not os.path.exists(FORECAST_EVAL_CSV):
        st.caption("No live accuracy yet - the forecast service writes output/forecast_eval.csv.")
        return
    try:
        ev = pd.read_csv(FORECAST_EVAL_CSV).tail(3000)
    except Exception:
        return
    if ev.empty:
        return
    ev = ev[ev["target_window_ms"] >= ev["target_window_ms"].max() - 30 * 60 * 1000]   # last 30 min only
    g = ev.groupby("target_window_ms").agg(model=("abs_error", "mean"), same=("persistence_abs_error", "mean"))
    g = g.rolling(18, min_periods=1).mean().tail(240)     # ~3 city hours rolling average
    g.index = pd.to_datetime(g.index, unit="ms", utc=True).tz_convert("Asia/Karachi")
    c = st.columns(3)
    last = ev.tail(600)
    mae, base = last["abs_error"].mean(), last["persistence_abs_error"].mean()
    c[0].metric("Model error (MAE)", f"{mae:.2f}x", help="average |forecast - real price|, last 600 checks")
    c[1].metric("'Price stays the same' error", f"{base:.2f}x")
    c[2].metric("Model is better by", f"{(1 - mae / base) * 100:.0f}%" if base > 0 else "–")
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=g.index, y=g["model"], name="ML model", line=dict(color="#a78bfa", width=3)))
    fig.add_trace(go.Scatter(x=g.index, y=g["same"], name="baseline: price stays the same",
                             line=dict(color="#64748b", dash="dot")))
    fig.update_layout(height=280, margin=dict(l=10, r=10, t=10, b=10), yaxis_title="error (x)",
                      legend=dict(orientation="h", y=-0.25))
    st.plotly_chart(fig, width="stretch")


def offline_results():
    path = os.path.join(ML_DIR, "metrics.json")
    if not os.path.exists(path):
        return
    m = json.load(open(path))
    st.markdown("#### 🧪 Offline test (3 unseen simulated days)")
    c = st.columns(4)
    c[0].metric("Model MAE", f"{m['model']['mae']:.3f}x")
    c[1].metric("'Stays the same' MAE", f"{m['baseline_persistence']['mae']:.3f}x")
    c[2].metric("Improvement", f"{m['improvement_vs_persistence'] * 100:.0f}%")
    c[3].metric("Training rows", f"{m['train_rows']:,}")
    a, b = st.columns(2)
    for col, name, cap in ((a, "forecast_vs_actual.png", "Forecast vs actual price"),
                           (b, "feature_importance.png", "What the model looks at")):
        f = os.path.join(ML_DIR, name)
        if os.path.exists(f):
            col.image(f, caption=cap)


def page():
    st.markdown("## 🔮 Forecast")
    st.caption("A HistGradientBoosting model predicts every zone's price **1 city hour (60 s) ahead** from the "
               "current and recent prices, riders, drivers and the hour of the day. Drivers use it to move early, "
               "riders to decide whether to wait.")
    live_forecast()
    offline_results()
