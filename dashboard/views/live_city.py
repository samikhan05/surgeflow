"""Live City page: KPIs, the live map with moving cars, zone details, alerts, driver moves and charts."""

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from advisor import city_plan
from common import (PRICE_CAP, STATUS_STYLE, ZONE_NAMES, alerts, get_city_feed, load_prices, pill, rain_zones_of,
                    read_control, render_alerts, sim_status)
from live_map import build_deck, free_cars_per_zone, legend_html, live_cars, price_color

CHART_MARGIN = dict(l=10, r=10, t=30, b=10)


def on_map_select():
    """Click on the map: a zone -> zone details, a car -> remember it for the Driver page."""
    state = st.session_state.get("live_map") or {}
    objects = (state.get("selection") or {}).get("objects") or {}
    if objects.get("zones"):
        st.session_state.focus_zone = objects["zones"][0]["zone"]
    if objects.get("cars"):
        st.session_state.focus_driver = objects["cars"][0]["driver_id"]
        st.session_state.focus_zone = objects["cars"][0]["zone"]


def window_series(df, n=30):
    """City-wide numbers per price window (for the KPI sparklines)."""
    g = df.groupby("window_end_ms").agg(price=("multiplier", "mean"), surge=("status", lambda s: (s == "surge").sum()),
                                        requests=("requests", "sum"), free=("available_drivers", "sum"),
                                        latency=("latency_ms", "max"))
    return g.tail(n)


@st.fragment(run_every=2)
def kpis():
    data = load_prices()
    if data is None:
        return
    df, latest, prev, _ = data
    status = sim_status()
    ws = window_series(df)
    c = st.columns(6)
    avg_now = latest["multiplier"].mean()
    avg_prev = prev["multiplier"].mean() if not prev.empty else avg_now
    c[0].metric("Average price", f"{avg_now:.2f}x", f"{avg_now - avg_prev:+.2f}", delta_color="inverse",
                chart_data=ws["price"].round(2).tolist(), chart_type="area")
    c[1].metric("Zones in surge", f"{(latest['status'] == 'surge').sum()} / {len(latest)}",
                chart_data=ws["surge"].tolist(), chart_type="bar")
    c[2].metric("Riders (last city hour)", int(latest["requests"].sum()), chart_data=ws["requests"].tolist(),
                help="Ride requests in the last 60 s window. 60 real seconds = 1 city hour")
    c[3].metric("Free drivers (avg)", int(round(latest["available_drivers"].sum())),
                chart_data=ws["free"].round(1).tolist(),
                help="Average number of free drivers during the window, from driver heartbeats")
    if status and status.get("accepted"):
        rate = status["cancelled"] / max(status["accepted"], 1) * 100
        declined = status["declined"] / max(status["requests"], 1) * 100
        c[4].metric("Riders cancelled", f"{rate:.1f}%", f"{declined:.0f}% declined", delta_color="off", delta_arrow="off",
                    help="Cancelled: accepted the price but no driver came in time. "
                         "Declined: saw the surge price and did not book.")
    else:
        c[4].metric("Riders cancelled", "–")
    c[5].metric("Price latency", f"{latest['latency_ms'].max() / 1000:.1f} s",
                chart_data=(ws["latency"] / 1000).round(1).tolist(),
                help="Time from a window closing to its price being published")


def zone_detail(zone, latest, forecast, cars, df):
    row = latest[latest["zone"] == zone]
    if row.empty:
        st.caption("No price for this zone yet.")
        return
    r = row.iloc[0]
    style = STATUS_STYLE[r["status"]]
    f = forecast.get(zone)
    if f:
        arrow = "▲" if f["predicted_multiplier"] > r["multiplier"] else ("▼" if f["predicted_multiplier"] < r["multiplier"] else "•")
        fc = f"<b>{f['predicted_multiplier']:.1f}x</b> {arrow}"
    else:
        fc = "–"
    free_here = int(((cars["zone"] == zone) & (cars["status"] == "available")).sum()) if not cars.empty else 0
    coming = int(((cars["dest_zone"] == zone) & (cars["status"] == "repositioning")).sum()) if not cars.empty else 0
    rgb = ",".join(str(v) for v in price_color(r["multiplier"], 255)[:3])
    rain = zone in rain_zones_of(read_control())
    event = read_control().get("event_zone") == zone
    tags = (pill("🌧️ rain", "#93c5fd") if rain else "") + (pill("🏏 event", "#fbbf24") if event else "")
    st.markdown(f"""
<div class='sf-card'>
  <div style='display:flex;justify-content:space-between;align-items:center'>
    <h4>📍 {zone}</h4><span>{pill(style['emoji'] + ' ' + r['status'], style['hex'])}{tags}</span>
  </div>
  <div class='sf-big' style='color:rgb({rgb})'>{r['multiplier']:.1f}x</div>
  <div class='sf-muted'>surge price now · in 1 city hour: {fc}</div>
  <table style='width:100%;margin-top:10px;font-size:0.9rem'>
    <tr><td class='sf-muted'>Riders (last city hour)</td><td style='text-align:right'><b>{int(r['requests'])}</b></td></tr>
    <tr><td class='sf-muted'>Free drivers (avg)</td><td style='text-align:right'><b>{r['available_drivers']:.1f}</b></td></tr>
    <tr><td class='sf-muted'>Riders per free driver</td><td style='text-align:right'><b>{r['ratio']:.2f}</b></td></tr>
    <tr><td class='sf-muted'>Free cars here now</td><td style='text-align:right'><b>{free_here}</b></td></tr>
    <tr><td class='sf-muted'>Cars driving here (surge)</td><td style='text-align:right'><b>{coming}</b></td></tr>
  </table>
</div>""", unsafe_allow_html=True)
    hist = df[df["zone"] == zone].tail(40)
    fig = go.Figure(go.Scatter(x=hist["time"], y=hist["multiplier"], mode="lines", line_shape="hv",
                               line=dict(color=f"rgb({rgb})", width=2.5), fill="tozeroy",
                               fillcolor="rgba(249,115,22,0.08)", name="price"))
    if f:
        fig.add_trace(go.Scatter(x=[hist["time"].iloc[-1] + pd.Timedelta(seconds=60)],
                                 y=[f["predicted_multiplier"]], mode="markers", name="forecast",
                                 marker=dict(color="#a78bfa", size=10, symbol="diamond")))
    fig.update_layout(height=150, margin=dict(l=0, r=0, t=0, b=0), showlegend=False,
                      yaxis=dict(range=[0.9, PRICE_CAP + 0.1], tickformat=".1f"), xaxis=dict(showgrid=False))
    st.plotly_chart(fig, width="stretch", config={"displayModeBar": False})


@st.fragment(run_every=1)
def map_row():
    data = load_prices()
    if data is None:
        return
    df, latest, _, forecast = data
    cars, requests = live_cars(get_city_feed())
    ctrl = read_control()
    rain = rain_zones_of(ctrl)
    left, right = st.columns([2.3, 1])
    with left:
        t = st.columns(4)
        show_3d = t[0].toggle("3D price towers", key="map_3d")
        show_moves = t[1].toggle("Suggested moves", value=True, key="map_moves",
                                 help="Arrows: where free drivers should drive (nearby zones only)")
        show_trips = t[2].toggle("Trip routes", key="map_trips", help="Lines for cars carrying a rider")
        show_requests = t[3].toggle("Ride requests", value=True, key="map_requests")
        moves = city_plan(latest.to_dict("records"), forecast,
                          free_cars_per_zone(cars) if not cars.empty else
                          dict(zip(latest["zone"], latest["available_drivers"].round())), rain) if show_moves else []
        deck = build_deck(latest, forecast, cars, requests, focus_zone=st.session_state.get("focus_zone"),
                          show_3d=show_3d, show_trip_lines=show_trips, rain_zones=rain, moves=moves,
                          show_requests=show_requests)
        st.pydeck_chart(deck, height=560, key="live_map", on_select=on_map_select, selection_mode="single-object")
        st.markdown(legend_html(cars, requests), unsafe_allow_html=True)
        if cars.empty:
            st.caption("No live cars yet: the map shows cars once the simulator is running "
                       "(they appear within 5 seconds).")
    with right:
        st.selectbox("Zone details (or click a zone on the map)", ZONE_NAMES, key="focus_zone")
        zone_detail(st.session_state.focus_zone, latest, forecast, cars, df)


@st.fragment(run_every=3)
def bottom():
    data = load_prices()
    if data is None:
        return
    df, latest, prev, forecast = data
    cars, _ = live_cars(get_city_feed())
    rain = rain_zones_of(read_control())
    a, b = st.columns([1.5, 1])
    with a:
        st.markdown("#### 🗺️ All zones")
        zone_table(latest, prev, forecast)
    with b:
        st.markdown("#### 🔔 Alerts")
        render_alerts(alerts(df, forecast, limit=5))
        st.markdown("#### 🚗 Suggested driver moves")
        free = free_cars_per_zone(cars) if not cars.empty else dict(zip(latest["zone"], latest["available_drivers"].round()))
        moves = city_plan(latest.to_dict("records"), forecast, free, rain)
        if not moves and (latest["status"] == "surge").any():
            st.warning("Some zones need drivers, but the zones near them have no spare free drivers "
                       "(their own riders need them). Surge pricing is the only lever right now.")
        elif not moves:
            st.success("City is balanced: no nearby move pays off right now.")
        for m in moves[:5]:
            st.markdown(f"<div class='sf-alert' style='border-color:#fb923c'>🚗 <b>{m['drivers']}</b> free driver(s) "
                        f"<b>{m['from']}</b> → <b>{m['to']}</b> · {m['eta_min']} min · arrive at "
                        f"~{m['price_arrival']:.1f}x · <b>+PKR {m['gain_pkr']:,}</b>/trip</div>",
                        unsafe_allow_html=True)
        st.caption("Only zones a driver can reach within 25 city minutes. Personal advice: **Driver** page.")
    charts(df)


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
    st.dataframe(pd.DataFrame(rows), hide_index=True, width="stretch", height=390,
                 column_config={
                     "Price": st.column_config.ProgressColumn("Price", format="%.1fx", min_value=1.0,
                                                              max_value=PRICE_CAP),
                     "In 1 h": st.column_config.NumberColumn(format="%.1fx",
                                                             help="ML forecast: price 1 city hour (60 s) from now"),
                     "Drivers": st.column_config.NumberColumn(format="%.1f", help="average free drivers"),
                     "Ratio": st.column_config.NumberColumn(format="%.2f", help="ride requests / free drivers"),
                 })


def charts(df):
    end = df["window_end_ms"].max()
    recent = df[df["window_end_ms"] >= end - 15 * 60 * 1000]
    zone = st.session_state.get("focus_zone", ZONE_NAMES[0])
    tab1, tab2, tab3 = st.tabs(["📈 Prices over time", f"⚖️ Riders vs drivers · {zone}",
                                f"🧮 Smoothing effect · {zone}"])
    with tab1:
        fig = go.Figure()
        for zn in ZONE_NAMES:
            z = recent[recent["zone"] == zn]
            fig.add_trace(go.Scatter(x=z["time"], y=z["multiplier"], mode="lines", name=zn, line_shape="hv"))
        fig.add_hline(y=PRICE_CAP, line_dash="dash", line_color="gray", annotation_text="fair price cap")
        fig.update_layout(height=340, margin=CHART_MARGIN, yaxis_title="price multiplier",
                          yaxis_range=[0.9, PRICE_CAP + 0.2], legend=dict(orientation="h", y=-0.2))
        st.plotly_chart(fig, width="stretch")
    z = recent[recent["zone"] == zone]
    with tab2:
        fig = go.Figure()
        fig.add_trace(go.Scatter(x=z["time"], y=z["requests"], name="ride requests", fill="tozeroy"))
        fig.add_trace(go.Scatter(x=z["time"], y=z["available_drivers"], name="free drivers"))
        fig.update_layout(height=320, margin=CHART_MARGIN, title=f"{zone}: last 15 minutes",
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
        fig.update_layout(height=320, margin=CHART_MARGIN,
                          title=f"{zone}: price changes, raw {changes_raw} vs smoothed {changes_pub}",
                          legend=dict(orientation="h", y=-0.2))
        st.plotly_chart(fig, width="stretch")


def page():
    st.session_state.setdefault("focus_zone", ZONE_NAMES[0])
    kpis()
    map_row()
    bottom()
