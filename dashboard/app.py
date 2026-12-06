"""
SurgeFlow - Live Dashboard (Streamlit)

Pages (menu at the top):
  Live City     - live map with moving cars, price per zone, alerts, suggested driver moves, charts
  Driver        - personal advice: which nearby zone pays more for one driver
  Rider         - fare estimate in PKR, driver ETA, "wait or book now" from the forecast
  Forecast      - ML price forecast 1 city hour ahead + live accuracy
  System Health - simulator, Kafka, Spark and forecast service status and speed
  Test Results  - load, correctness, broker failure, stability and ML results (docs/results/)
  How it Works  - architecture and the pricing rule (for the demo)
The sidebar is the city control panel (rain per zone, events, clock, load/late/duplicate tests).

Run (from the project folder, so .streamlit/config.toml with the dark theme is used):
  streamlit run dashboard/app.py
"""

import os
import sys

import streamlit as st

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import ASSETS, apply_style, sidebar, topbar  # noqa: E402
from views import driver, forecast, health, how, live_city, results, rider  # noqa: E402

st.set_page_config(page_title="SurgeFlow | Live Surge Pricing", page_icon=os.path.join(ASSETS, "icon.svg"),
                   layout="wide")
apply_style()
st.logo(os.path.join(ASSETS, "logo.svg"), size="large", icon_image=os.path.join(ASSETS, "icon.svg"))

# Keep choices when switching pages (Streamlit forgets widget values of pages that are not shown)
for key in ("focus_zone", "focus_driver", "pickup", "dropoff", "driver_mode", "driver_zone",
            "map_3d", "map_moves", "map_trips", "map_requests"):
    if key in st.session_state:
        st.session_state[key] = st.session_state[key]

sidebar()
pages = [
    st.Page(live_city.page, title="Live City", icon="🗺️", default=True),
    st.Page(driver.page, title="Driver", icon="🚗", url_path="driver"),
    st.Page(rider.page, title="Rider", icon="🙋", url_path="rider"),
    st.Page(forecast.page, title="Forecast", icon="🔮", url_path="forecast"),
    st.Page(health.page, title="System Health", icon="🩺", url_path="health"),
    st.Page(results.page, title="Test Results", icon="🧪", url_path="results"),
    st.Page(how.page, title="How it Works", icon="⚙️", url_path="how"),
]
nav = st.navigation(pages, position="top")
st.fragment(run_every=2)(topbar)()
nav.run()
