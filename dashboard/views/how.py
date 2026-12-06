"""How it Works page: architecture and the main ideas, for the demo and the viva."""

import streamlit as st

ARCH = """
digraph G {
  rankdir=TB; bgcolor="transparent"; pad=0.2; nodesep=0.6; ranksep=0.9;
  node [shape=box, style="rounded,filled", fontname="Helvetica", fontsize=15, color="#334155",
        fillcolor="#131c31", fontcolor="#e2e8f0", penwidth=1.4];
  edge [color="#64748b", fontname="Helvetica", fontsize=12, fontcolor="#94a3b8"];

  sim   [label="City simulator\\n200 drivers · 10 zones\\nriders react to price", fillcolor="#1e293b"];
  k_in  [label="Kafka\\nride-requests\\ndriver-locations", shape=cylinder, fillcolor="#3b1d0e", color="#f97316"];
  spark [label="Spark Structured Streaming\\nwatermark 60 s · dedup event_id\\n60 s windows every 10 s per zone",
         fillcolor="#0e2a47", color="#3b82f6"];
  rule  [label="Pricing rule\\nratio → target → smoothing\\ncap 2.5x · dead-band 0.15", fillcolor="#0e2a47", color="#3b82f6"];
  k_out [label="Kafka\\nsurge-prices", shape=cylinder, fillcolor="#3b1d0e", color="#f97316"];
  ml    [label="ML forecast service\\nprice 1 city hour ahead", fillcolor="#2e1065", color="#a78bfa"];
  k_fc  [label="Kafka\\nsurge-forecast", shape=cylinder, fillcolor="#3b1d0e", color="#f97316"];
  dash  [label="Dashboard (Streamlit)\\nlive map · driver · rider\\nforecast · health", fillcolor="#052e16", color="#22c55e"];

  {rank=same; sim; k_in; spark; rule;}
  {rank=same; dash; k_fc; ml; k_out;}
  sim -> k_in [label="events"];
  k_in -> spark;
  spark -> rule [label="counts"];
  rule -> k_out [label="prices"];
  dash -> k_fc [dir=back]; k_fc -> ml [dir=back]; ml -> k_out [dir=back];
  dash -> k_out [dir=back, constraint=false, label="prices"];
  k_in -> dash [label="cars on map", style=dashed, constraint=false];
  k_out -> sim [label="riders see price · drivers chase surge", style=dashed, color="#f97316", constraint=false];
  dash -> sim [label="control panel: rain · events · clock", style=dashed, constraint=false];
}
"""


def page():
    st.markdown("## ⚙️ How it works")
    st.caption("A Real-Time Surge Pricing Platform for Ride-Hailing with Kafka and Spark Streaming - Islamabad")
    st.graphviz_chart(ARCH, width="stretch")

    c = st.columns(4)
    c[0].markdown("""<div class='sf-card'><h4>1 · Simulate</h4><div class='sf-muted'>
10 real Islamabad zones with daily demand curves, 200 drivers with shifts, trips with real road distance.
Riders decline high prices, idle drivers drive towards surge (closed loop). 1 real minute = 1 city hour.
</div></div>""", unsafe_allow_html=True)
    c[1].markdown("""<div class='sf-card'><h4>2 · Stream</h4><div class='sf-muted'>
Events go through Kafka. Spark reads them with event time, a 60 s watermark for late events, exact
de-duplication on event_id, and 60 s sliding windows every 10 s per zone.
</div></div>""", unsafe_allow_html=True)
    c[2].markdown("""<div class='sf-card'><h4>3 · Price</h4><div class='sf-muted'>
For every zone: riders ÷ free drivers → target price → smoothing → cap 2.5x → only change when it moves
≥ 0.15. Published to <code>surge-prices</code> ~7 s after the window closes.
</div></div>""", unsafe_allow_html=True)
    c[3].markdown("""<div class='sf-card'><h4>4 · Predict & show</h4><div class='sf-muted'>
An ML model forecasts each zone's price 1 city hour ahead. The dashboard shows the live city, advice for
drivers and riders, system health and test results.
</div></div>""", unsafe_allow_html=True)

    left, right = st.columns(2)
    with left:
        st.markdown("#### 💰 The pricing rule")
        st.latex(r"\text{ratio} = \frac{\text{ride requests in window}}{\max(\text{avg free drivers}, 1)}")
        st.latex(r"\text{target} = \text{clip}\big(1 + 0.25\,(\text{ratio} - 4),\; 1.0,\; 2.5\big)")
        st.latex(r"\text{smoothed} = \text{prev} + 0.5\,(\text{target} - \text{prev})")
        st.markdown("""
- **Threshold 4:** a 60 s window holds one whole city hour of demand, and a free driver can do 2-4 trips
  per city hour. Calibrated by simulating whole days (normal day: 50% normal / 20% busy / 30% surge).
- **Free drivers are exact:** each free driver sends a heartbeat every 5 s, so
  free drivers = free heartbeats × 5 s ÷ 60 s.
- **Stable prices:** smoothing + dead-band → 5.6× fewer up-down flips.
- Status: 🟢 normal < 1.2x · 🟡 busy < 1.8x · 🔴 surge ≥ 1.8x.
- The engine is **weather-blind**, like real apps: rain only shows up through more riders and fewer drivers.
""")
    with right:
        st.markdown("#### 🛡️ Fault tolerance")
        st.markdown("""
- **Late events:** 60 s watermark; still counted in windows that are open, dropped (and logged) after that.
- **Duplicates:** `dropDuplicatesWithinWatermark(event_id)` → no window over-counted.
- **Broker failure:** the simulator buffers events and sends them in order; the engine keeps unsent prices
  in a retry buffer; a watchdog restarts the Spark query from its checkpoint when Kafka is back.
- **Restart:** pricing state is saved and restored only if it is less than 5 minutes old.
""")
        st.markdown("#### ▶️ Run it")
        st.code("""source scripts/env.sh
./scripts/start_kafka.sh && ./scripts/create_topics.sh
python simulator/city_simulator.py      # terminal 1
python streaming/surge_engine.py        # terminal 2
python ml/forecast_service.py           # terminal 3
streamlit run dashboard/app.py          # terminal 4""", language="bash")
    st.caption("Tech: Apache Kafka 3.9 (KRaft) · Spark 3.5 Structured Streaming · scikit-learn · Streamlit · pydeck · "
               "Plotly. Future work: a Next.js front-end, real map routing (OSRM), real trip data.")
