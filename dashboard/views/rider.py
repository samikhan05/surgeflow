"""Rider page: fare estimate in PKR, driver ETA, and "wait or book now" advice from the forecast."""

import math
import re

import pandas as pd
import plotly.graph_objects as go
import pydeck as pdk
import streamlit as st

from advisor import drive_min, fare_pkr, trip_km, wait_or_book
from common import STATUS_STYLE, ZONE_NAMES, get_city_feed, load_prices, rain_zones_of, read_control
from config import FARE_BASE_PKR, FARE_MIN_PKR, FARE_PER_KM_PKR, PRICE_ELASTICITY, ZONES
from geo import road_km
from live_map import build_deck, live_cars, view_state


def swap():
    s = st.session_state
    s.pickup, s.dropoff = s.dropoff, s.pickup


def nearest_free_car(cars, zone):
    """(driver row, road km) of the closest free car to the pickup zone centre, or (None, None)."""
    free = cars[cars["status"] == "available"] if not cars.empty else cars
    if free.empty:
        return None, None
    z = ZONES[zone]
    km = free.apply(lambda r: road_km(r["lat"], r["lon"], z["lat"], z["lon"]), axis=1)
    i = km.idxmin()
    return free.loc[i], float(km[i])


@st.fragment(run_every=2)
def quote():
    data = load_prices()
    if data is None:
        return
    _, latest, _, forecast = data
    pickup, dropoff = st.session_state.pickup, st.session_state.dropoff
    cars, _ = live_cars(get_city_feed())
    rain = rain_zones_of(read_control())
    row = latest[latest["zone"] == pickup]
    m = float(row["multiplier"].iloc[0]) if not row.empty else 1.0
    status = row["status"].iloc[0] if not row.empty else "normal"
    km = trip_km(pickup, dropoff)
    rainy = pickup in rain or dropoff in rain
    trip_min = drive_min(km, rainy)
    normal_fare = fare_pkr(km, 1.0)
    fare = fare_pkr(km, m)
    car, car_km = nearest_free_car(cars, pickup)
    eta = drive_min(car_km, pickup in rain) + 1 if car is not None else None
    predicted = forecast.get(pickup, {}).get("predicted_multiplier")
    steps, tip = wait_or_book(m, predicted, km)
    accept = math.exp(-PRICE_ELASTICITY * (m - 1)) * 100

    c = st.columns(4)
    c[0].metric("Fare estimate", f"PKR {fare:,.0f}",
                f"+PKR {fare - normal_fare:,.0f} surge" if m > 1 else "no surge", delta_color="inverse" if m > 1 else "off")
    c[1].metric("Surge at pickup", f"{m:.1f}x", f"{STATUS_STYLE[status]['emoji']} {status}", delta_color="off", delta_arrow="off")
    c[2].metric("Driver arrives in", f"{eta:.0f} min" if eta is not None else "–",
                f"nearest free car {car_km:.1f} km away" if car is not None else "no free car online",
                delta_color="off", delta_arrow="off")
    c[3].metric("Trip time", f"{trip_min:.0f} min", f"{km:.1f} km by road" + (" · rain" if rainy else ""),
                delta_color="off", delta_arrow="off")

    left, right = st.columns([1, 1.5])
    with left:
        base = max(FARE_MIN_PKR, FARE_BASE_PKR + FARE_PER_KM_PKR * km)
        min_note = " (minimum fare)" if base == FARE_MIN_PKR else ""
        st.markdown(f"""
<div class='sf-card'>
  <h4>🧾 Fare breakdown</h4>
  <table style='width:100%;font-size:0.92rem'>
    <tr><td class='sf-muted'>Base fare</td><td style='text-align:right'>PKR {FARE_BASE_PKR}</td></tr>
    <tr><td class='sf-muted'>Distance {km:.1f} km × PKR {FARE_PER_KM_PKR}</td><td style='text-align:right'>PKR {FARE_PER_KM_PKR * km:,.0f}</td></tr>
    <tr><td class='sf-muted'>Normal fare{min_note}</td><td style='text-align:right'><b>PKR {base:,.0f}</b></td></tr>
    <tr><td class='sf-muted'>× surge in {pickup}</td><td style='text-align:right'><b>{m:.1f}x</b></td></tr>
    <tr><td><b>You pay</b></td><td style='text-align:right;font-size:1.3rem'><b>PKR {fare:,.0f}</b></td></tr>
  </table>
  <div class='sf-muted' style='margin-top:8px'>In the simulation, {accept:.0f}% of riders accept this price
  (p = e<sup>-0.6 × (price − 1)</sup>).</div>
</div>""", unsafe_allow_html=True)
        tip_html = re.sub(r"\*\*(.+?)\*\*", r"<b>\1</b>", tip)
        st.markdown(f"<div class='sf-alert' style='border-color:#a78bfa'>{tip_html}</div>",
                    unsafe_allow_html=True)
        fig = go.Figure(go.Bar(x=["now" if t == 0 else f"+{t} min" for t, _, _ in steps], y=[f for _, _, f in steps],
                               text=[f"PKR {f:,}<br>{p:.1f}x" for _, p, f in steps], textposition="outside",
                               marker_color=["#f97316"] + ["#a78bfa"] * (len(steps) - 1)))
        fig.update_layout(height=240, margin=dict(l=0, r=0, t=30, b=0), title="Fare if you book later (forecast)",
                          yaxis=dict(visible=False, range=[0, max(f for _, _, f in steps) * 1.3]))
        st.plotly_chart(fig, width="stretch", config={"displayModeBar": False})
    with right:
        a, b = ZONES[pickup], ZONES[dropoff]
        trip = pd.DataFrame([{"from_lon": a["lon"], "from_lat": a["lat"], "to_lon": b["lon"], "to_lat": b["lat"],
                              "tip": f"<b>{pickup} → {dropoff}</b><br/>{km:.1f} km · {trip_min:.0f} min"}])
        pins = pd.DataFrame([{"lon": a["lon"], "lat": a["lat"], "color": [34, 197, 94, 255], "tip": f"Pickup: {pickup}"},
                             {"lon": b["lon"], "lat": b["lat"], "color": [229, 72, 77, 255], "tip": f"Drop-off: {dropoff}"}])
        layers = [pdk.Layer("ArcLayer", trip, id="trip", get_source_position=["from_lon", "from_lat"],
                            get_target_position=["to_lon", "to_lat"], get_source_color=[34, 197, 94, 255],
                            get_target_color=[229, 72, 77, 255], get_width=5, width_units="'pixels'", pickable=True),
                  pdk.Layer("ScatterplotLayer", pins, id="pins", get_position=["lon", "lat"], get_fill_color="color",
                            get_line_color=[255, 255, 255, 255], stroked=True, get_radius=300,
                            radius_min_pixels=8, line_width_min_pixels=2, pickable=True)]
        if car is not None:
            line = pd.DataFrame([{"lon": car["lon"], "lat": car["lat"], "to_lon": a["lon"], "to_lat": a["lat"]}])
            layers.append(pdk.Layer("LineLayer", line, id="driver_line", get_source_position=["lon", "lat"],
                                    get_target_position=["to_lon", "to_lat"], get_color=[255, 255, 255, 200],
                                    get_width=2, width_units="'pixels'"))
            layers.append(pdk.Layer("ScatterplotLayer", line, id="driver", get_position=["lon", "lat"],
                                    get_fill_color=[34, 197, 94, 255], get_line_color=[255, 255, 255, 255],
                                    stroked=True, get_radius=200, radius_min_pixels=7, line_width_min_pixels=2))
        mid_lat, mid_lon = (a["lat"] + b["lat"]) / 2, (a["lon"] + b["lon"]) / 2
        zoom = 12.0 if km < 4 else (11.0 if km < 12 else 10.2)
        deck = build_deck(latest, forecast, cars, pd.DataFrame(columns=["lat", "lon", "accepted", "color", "tip"]),
                          focus_zone=pickup, rain_zones=rain, extra_layers=layers, show_requests=False,
                          view=view_state(lat=mid_lat, lon=mid_lon, zoom=zoom))
        st.pydeck_chart(deck, height=470, key="rider_map")
        st.caption("Green = pickup · red = drop-off · white line = nearest free driver coming to you")


def page():
    st.markdown("## 🙋 Rider view")
    st.caption("What will my ride cost, when will the driver come, and is it cheaper to wait a little?")
    st.session_state.setdefault("pickup", st.session_state.get("focus_zone", "F-7"))
    st.session_state.setdefault("dropoff", "Saddar" if st.session_state.pickup != "Saddar" else "Blue Area")
    c1, c2, c3 = st.columns([1, 0.15, 1])
    c1.selectbox("📍 Pickup", ZONE_NAMES, key="pickup")
    c2.markdown("<div style='height:28px'></div>", unsafe_allow_html=True)
    c2.button("⇄", on_click=swap, help="swap pickup and drop-off")
    c3.selectbox("🏁 Drop-off", ZONE_NAMES, key="dropoff")
    quote()
    st.caption(f"Fare model (for the demo): PKR {FARE_BASE_PKR} + PKR {FARE_PER_KM_PKR}/km, minimum "
               f"PKR {FARE_MIN_PKR}, multiplied by the surge price of the pickup zone. "
               "Times are city minutes (1 real second = 1 city minute).")
