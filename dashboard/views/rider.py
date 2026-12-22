"""Rider page: fare estimate in PKR, driver ETA, and "wait or book now" advice from the forecast."""

import math
import re

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from advisor import drive_min, fare_pkr, trip_km, wait_or_book
from common import STATUS_STYLE, ZONE_NAMES, get_city_feed, load_prices, rain_zones_of, read_control
from config import FARE_BASE_PKR, FARE_MIN_PKR, FARE_PER_KM_PKR, PRICE_ELASTICITY, ZONES
from geo import road_km
from live_map import arrow, live_cars, pin, show_map

NO_REQUESTS = pd.DataFrame(columns=["lat", "lon", "accepted", "color", "tip"])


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
        arrows = [arrow((a["lat"], a["lon"]), (b["lat"], b["lon"]), [34, 197, 94, 255], 5,
                        f"<b>{pickup} → {dropoff}</b><br/>{km:.1f} km · {trip_min:.0f} min", color_to=[229, 72, 77, 255])]
        pins = [pin((a["lat"], a["lon"]), [34, 197, 94, 255], 9, tip=f"Pickup: {pickup}"),
                pin((b["lat"], b["lon"]), [229, 72, 77, 255], 9, tip=f"Drop-off: {dropoff}")]
        if car is not None:
            arrows.append(arrow((car["lat"], car["lon"]), (a["lat"], a["lon"]), [255, 255, 255, 200], 2,
                                f"Nearest free driver {car['driver_id']}", arc=False))
            pins.append(pin((car["lat"], car["lon"]), [34, 197, 94, 255], 7, tip=f"Driver {car['driver_id']}"))
        mid_lat, mid_lon = (a["lat"] + b["lat"]) / 2, (a["lon"] + b["lon"]) / 2
        zoom = 12.0 if km < 4 else (11.0 if km < 12 else 10.2)
        show_map(latest, forecast, cars, NO_REQUESTS, key="rider_map", focus_zone=pickup, rain_zones=rain,
                 arrows=arrows, pins=pins, view=(mid_lat, mid_lon, zoom), height=470, view_key=f"{pickup}>{dropoff}")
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
