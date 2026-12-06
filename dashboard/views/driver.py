"""Driver page: personal advice for one driver - which NEARBY zone pays more, based on the driver's position."""

import pandas as pd
import pydeck as pdk
import streamlit as st

from advisor import MAX_ETA_MIN, best_moves, driver_options
from common import STATUS_STYLE, ZONE_NAMES, get_city_feed, load_prices, rain_zones_of, read_control
from config import AVG_TRIP_KM, FARE_BASE_PKR, FARE_PER_KM_PKR, FUEL_PKR_PER_KM, ZONES
from geo import zone_at
from live_map import CAR_STYLE, build_deck, live_cars, view_state

MODES = ["🚗 A driver in the city", "📍 A location (zone)"]


def pick_random_free():
    cars, _ = live_cars(get_city_feed())
    free = cars[cars["status"] == "available"]
    if not free.empty:
        st.session_state.focus_driver = free.sample(1)["driver_id"].iloc[0]


def who_and_where(cars):
    """(title, lat, lon, zone, note) of the driver/location we give advice for, or None."""
    if st.session_state.driver_mode == MODES[1]:
        z = st.session_state.driver_zone
        return f"A driver in {z}", ZONES[z]["lat"], ZONES[z]["lon"], z, None
    if cars.empty:
        st.info("No live cars yet - start the simulator, or switch to **A location (zone)**.")
        return None
    order = {"available": 0, "repositioning": 1, "on_trip": 2}
    cars = cars.assign(o=cars["status"].map(order)).sort_values(["o", "driver_id"])
    info = {r.driver_id: r for r in cars.itertuples()}
    ids = list(info)
    if st.session_state.get("focus_driver") not in info:
        st.session_state.focus_driver = ids[0]
    st.selectbox("Driver", ids, key="focus_driver",
                 format_func=lambda d: f"{d} · {CAR_STYLE[info[d].status]['label']} · "
                                       f"{info[d].dest_zone if info[d].dest_zone else info[d].zone}")
    car = info[st.session_state.focus_driver]
    if car.status == "available":
        return f"Driver {car.driver_id}", car.lat, car.lon, zone_at(car.lat, car.lon), None
    # busy driver: advice for the moment the driver is free again at the end of the current leg
    end_zone = car.dest_zone or car.zone
    note = (f"This driver is {CAR_STYLE[car.status]['label']} to **{end_zone}** - "
            f"advice is for when the drive ends there.")
    return f"Driver {car.driver_id}", car.to_lat, car.to_lon, end_zone, note


def suggestion_card(o, rank, here):
    color = "#22c55e" if rank == 0 else "#fb923c"
    st.markdown(f"""
<div class='sf-card' style='border-color:{color}'>
  <div class='sf-muted'>{"⭐ BEST MOVE" if rank == 0 else f"OPTION {rank + 1}"}</div>
  <h4>{here} → {o['zone']}</h4>
  <div class='sf-big' style='color:{color}'>+PKR {o['gain_pkr']:,}</div>
  <div class='sf-muted'>more on the next trip, after fuel</div>
  <table style='width:100%;margin-top:8px;font-size:0.9rem'>
    <tr><td class='sf-muted'>Drive there</td><td style='text-align:right'><b>{o['km']} km · {o['eta_min']} min</b></td></tr>
    <tr><td class='sf-muted'>Price now → on arrival</td><td style='text-align:right'><b>{o['price_now']:.1f}x → {o['price_arrival']:.1f}x</b></td></tr>
    <tr><td class='sf-muted'>Riders per free driver</td><td style='text-align:right'><b>{o['riders_per_driver']}</b></td></tr>
    <tr><td class='sf-muted'>Typical trip fare there</td><td style='text-align:right'><b>PKR {o['trip_fare_pkr']:,}</b></td></tr>
  </table>
</div>""", unsafe_allow_html=True)


@st.fragment(run_every=2)
def advice():
    data = load_prices()
    if data is None:
        return
    _, latest, _, forecast = data
    cars, _ = live_cars(get_city_feed())
    rain = rain_zones_of(read_control())
    target = who_and_where(cars)
    if target is None:
        return
    title, lat, lon, here, note = target
    options = driver_options(lat, lon, here, latest.to_dict("records"), forecast, rain)
    best = best_moves(options)
    stay = next(o for o in options if o["stay"])

    left, right = st.columns([1, 1.6])
    with left:
        st.markdown(f"### {title}")
        st.markdown(f"Now in **{here}** · price here **{stay['price_now']:.1f}x** · "
                    f"{stay['riders_per_driver']} riders per free driver")
        if note:
            st.info(note)
        if not best:
            st.markdown(f"""
<div class='sf-card' style='border-color:#22c55e'>
  <div class='sf-muted'>⭐ BEST MOVE</div><h4>Stay in {here}</h4>
  <div class='sf-muted'>No zone within {MAX_ETA_MIN} city minutes pays at least PKR 50 more on the next trip
  (after fuel). Driving around empty would only cost money.</div>
</div>""", unsafe_allow_html=True)
        for i, o in enumerate(best[:2]):
            suggestion_card(o, i, here)
    with right:
        layers = []
        targets = pd.DataFrame([{"from_lon": lon, "from_lat": lat, "to_lon": ZONES[o["zone"]]["lon"],
                                 "to_lat": ZONES[o["zone"]]["lat"], "best": i == 0,
                                 "color": [34, 197, 94, 255] if i == 0 else [251, 146, 60, 200],
                                 "width": 5 if i == 0 else 2.5,
                                 "tip": f"<b>{here} → {o['zone']}</b><br/>{o['eta_min']} min · "
                                        f"+PKR {o['gain_pkr']:,}"} for i, o in enumerate(best)])
        if not targets.empty:
            layers.append(pdk.Layer("ArcLayer", targets, id="advice", get_source_position=["from_lon", "from_lat"],
                                    get_target_position=["to_lon", "to_lat"], get_source_color="color",
                                    get_target_color="color", get_width="width", width_units="'pixels'",
                                    get_height=0.5, pickable=True))
        me = pd.DataFrame([{"lon": lon, "lat": lat, "tip": f"<b>{title}</b><br/>in {here}"}])
        layers.append(pdk.Layer("ScatterplotLayer", me, id="me", get_position=["lon", "lat"],
                                get_fill_color=[255, 255, 255, 60], get_line_color=[255, 255, 255, 255],
                                stroked=True, filled=True, get_radius=500, radius_min_pixels=12,
                                line_width_min_pixels=3, pickable=True))
        dim = cars.assign(color=[[148, 163, 184, 120]] * len(cars)) if not cars.empty else cars
        deck = build_deck(latest, forecast, dim, pd.DataFrame(columns=["lat", "lon", "accepted", "color", "tip"]),
                          focus_zone=here, rain_zones=rain, extra_layers=layers, show_requests=False,
                          view=view_state(lat=lat, lon=lon, zoom=11.2))
        st.pydeck_chart(deck, height=520, key="driver_map")
        st.caption("White ring = this driver · green arrow = best move · grey dots = other cars")

    st.markdown("#### All zones from here")
    table = pd.DataFrame([{
        "Zone": ("📍 " if o["stay"] else "") + o["zone"],
        "Reachable": "✅" if o["reachable"] else f"> {MAX_ETA_MIN} min",
        "km": o["km"], "ETA (city min)": o["eta_min"],
        "Price now": o["price_now"], "On arrival": o["price_arrival"],
        "Riders / free driver": o["riders_per_driver"], "Ride chance": o["ride_chance"],
        "Fuel (PKR)": o["fuel_pkr"], "Gain (PKR)": o["gain_pkr"]} for o in options])
    st.dataframe(table, hide_index=True, width="stretch",
                 column_config={"Price now": st.column_config.NumberColumn(format="%.1fx"),
                                "On arrival": st.column_config.NumberColumn(format="%.2fx"),
                                "Ride chance": st.column_config.ProgressColumn(min_value=0, max_value=1, format="%.2f"),
                                "Gain (PKR)": st.column_config.NumberColumn(format="%d")})


def page():
    st.markdown("## 🚗 Driver view")
    st.caption("Where should I drive to earn more? Suggestions only use zones **near the driver**, "
               "the travel time, and the price expected **when the driver arrives** (ML forecast).")
    c1, c2, c3 = st.columns([1.3, 1, 1])
    c1.radio("Advice for", MODES, key="driver_mode", horizontal=True)
    if st.session_state.get("driver_mode") == MODES[1]:
        c2.selectbox("Location", ZONE_NAMES, key="driver_zone")
    else:
        c2.button("🎲 Pick a random free driver", on_click=pick_random_free)
        c3.caption("Tip: click a car on the **Live City** map to pick it here.")
    advice()
    with st.expander("ℹ️ How are these suggestions computed?"):
        st.markdown(f"""
1. **Distance and time:** road distance from the driver to each zone = straight line × 1.35; speed 30 km/h
   (rain makes traffic 1.3× slower). Only zones reachable within **{MAX_ETA_MIN} city minutes** are suggested.
2. **Price on arrival:** the price now, moved towards the ML forecast for 1 city hour ahead in proportion to
   the travel time (arrive in 30 min → half way to the forecast).
3. **Chance of a ride:** riders per free driver in that zone over the last city hour (at most 1).
4. **Value of the zone:** chance × fare of a typical {AVG_TRIP_KM} km trip
   (PKR {FARE_BASE_PKR} + {FARE_PER_KM_PKR}/km, × price).
5. **Gain:** value there − value of staying − fuel for the empty drive (PKR {FUEL_PKR_PER_KM}/km).
   A move is suggested only if the gain is at least PKR 50.

Status colours: {", ".join(f"{s['emoji']} {k}" for k, s in STATUS_STYLE.items())}.
""")
