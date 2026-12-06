"""Test Results page: what we tested (instructor brief) and the measured results from docs/results/."""

import json
import os

import pandas as pd
import streamlit as st

from common import RESULTS_DIR


def _csv(*parts):
    p = os.path.join(RESULTS_DIR, *parts)
    return pd.read_csv(p) if os.path.exists(p) else None


def _json(*parts):
    p = os.path.join(RESULTS_DIR, *parts)
    return json.load(open(p)) if os.path.exists(p) else None


def _img(*parts, caption=None):
    p = os.path.join(RESULTS_DIR, *parts)
    if os.path.exists(p):
        st.image(p, caption=caption)


def load_tab():
    st.markdown("**Question:** does the price stay fast when the number of events grows?  \n"
                "**Test:** the simulator's demand was raised step by step (35 → 1,550 events/s, x44); we measured the time "
                "from a window closing to its price being published, and Spark's batch time.")
    d = _csv("load", "load_results.csv")
    if d is not None:
        c = st.columns(4)
        c[0].metric("Events/s tested", f"{d['events_per_sec'].min():.0f} → {d['events_per_sec'].max():,.0f}")
        c[1].metric("Latency p95 (worst step)", f"{d['latency_p95_s'].max():.1f} s")
        c[2].metric("Batch time (worst avg)", f"{d['batch_ms_avg'].max() / 1000:.1f} s", "trigger every 5 s",
                    delta_color="off", delta_arrow="off")
        c[3].metric("Load growth", f"x{d['events_per_sec'].max() / d['events_per_sec'].min():.0f}")
    _img("load", "load_latency.png")
    st.info("**Result:** latency stays ~6.5 s at every load. It is set by design (2 s grace + 5 s trigger), "
            "not by the load - Spark finishes each batch well inside the 5 s trigger.")
    if d is not None:
        st.dataframe(d, hide_index=True, width="stretch")


def correctness_tab():
    st.markdown("**Question:** are the counts right when events arrive **late** or **twice**?  \n"
                "**Test:** every sent event was recorded; then each window was recounted perfectly offline and "
                "compared with what Spark published.")
    s = _json("correctness", "correctness_summary.json")
    if s:
        c = st.columns(4)
        c[0].metric("Windows checked", s["zone_windows"])
        c[1].metric("Windows over-counted (duplicates)", s["windows_over_counted"])
        c[2].metric("Requests counted correctly", f"{s['requests_correct_pct']:.0f}%",
                    help="between the on-time recount and the full recount")
        c[3].metric("Average price error", f"{s['price_mean_abs_error']:.3f}x")
    _img("correctness", "correctness.png")
    st.info("**Result:** duplicates never inflate a count (exact dedup on event_id inside the watermark). "
            "Windows without late events get exactly the right price; when 20-30% of a window's events are late, "
            "the price is off by ~0.1x - the price of publishing it only ~7 s after the window closes.")
    a, b = st.columns(2)
    d = _csv("correctness", "correctness_results.csv")
    if d is not None:
        a.dataframe(d, hide_index=True, width="stretch")
    d = _csv("correctness", "late_events_effect.csv")
    if d is not None:
        b.dataframe(d, hide_index=True, width="stretch")


def broker_tab():
    st.markdown("**Question:** what happens when the Kafka broker goes down?  \n"
                "**Test:** Kafka was stopped while everything was running, then started again.")
    cols = st.columns(2)
    for col, name, title in ((cols[0], "broker_failure_45s", "45 s outage"), (cols[1], "broker_failure_120s", "120 s outage")):
        s = _json(name, "broker_failure_summary.json")
        with col:
            st.markdown(f"##### {title}")
            if s:
                c = st.columns(3)
                c[0].metric("Events lost", s["simulator_events_lost"])
                c[1].metric("Windows missing", s["windows_missing"])
                c[2].metric("First price after Kafka is back", f"{s['first_price_after_kafka_up_s']} s")
                c = st.columns(3)
                c[0].metric("Events buffered", s["simulator_events_buffered_during_outage"])
                c[1].metric("Engine restarts", s["engine_query_restarts"])
                c[2].metric("Outage requests counted", f"{s['requests_counted_pct_outage_windows']:.0f}%")
            _img(name, "broker_failure.png")
    st.info("**Result:** no event and no price window is lost. The simulator buffers events, the engine keeps "
            "unsent prices in a retry buffer and its watchdog restarts the query from the checkpoint. "
            "After 120 s, events older than the 60 s watermark are dropped by design (79% still counted).")


def stability_tab():
    st.markdown("**Question:** do prices jump up and down too much?  \n"
                "**Test:** the same recorded demand/supply was priced with and without smoothing + dead-band.")
    d = _csv("stability", "stability_results.csv")
    if d is not None:
        raw, ours = d.iloc[0], d.iloc[-1]
        c = st.columns(3)
        c[0].metric("Up-down flips / zone / city hour", f"{ours['up_down_flips_per_zone_per_city_hour']:.2f}",
                    f"raw {raw['up_down_flips_per_zone_per_city_hour']:.2f}", delta_color="off", delta_arrow="off")
        c[1].metric("Average jump", f"{ours['avg_change_size']:.2f}x", f"raw {raw['avg_change_size']:.2f}x",
                    delta_color="off", delta_arrow="off")
        c[2].metric("Lag behind raw price", f"{ours['tracking_error_vs_target']:.2f}x", "the cost of stability",
                    delta_color="off", delta_arrow="off")
    _img("stability", "stability.png")
    st.info("**Result:** smoothing (alpha 0.5) + a 0.15 dead-band give **5.6x fewer** up-down flips and smaller "
            "jumps; the price follows the raw value with ~0.12x lag.")
    if d is not None:
        st.dataframe(d, hide_index=True, width="stretch")


def ml_tab():
    m = _json("ml", "metrics.json")
    st.markdown("**Question:** can we predict the price 1 city hour ahead?  \n"
                "**Test:** trained on 30 simulated days, tested on 3 unseen days, compared with "
                "\"the price stays the same\".")
    if m:
        c = st.columns(4)
        c[0].metric("Model MAE", f"{m['model']['mae']:.3f}x")
        c[1].metric("Baseline MAE", f"{m['baseline_persistence']['mae']:.3f}x")
        c[2].metric("Better by", f"{m['improvement_vs_persistence'] * 100:.0f}%")
        c[3].metric("Status accuracy", f"{m['model']['status_accuracy'] * 100:.0f}%",
                    f"baseline {m['baseline_persistence']['status_accuracy'] * 100:.0f}%", delta_color="off", delta_arrow="off")
    a, b = st.columns(2)
    with a:
        _img("ml", "forecast_vs_actual.png", caption="Forecast vs actual")
    with b:
        _img("ml", "forecast_mae.png", caption="Error per zone")
    _img("ml", "feature_importance.png", caption="Feature importance")


def page():
    st.markdown("## 🧪 Test results")
    st.caption("Everything the brief asks to test: growing event rates, late and duplicate events, a broker failure, "
               "latency, correctness and price stability. Re-run with `./scripts/run_tests.sh all --quick`.")
    tabs = st.tabs(["⚡ Load & latency", "✅ Correctness (late + duplicates)", "💥 Broker failure",
                    "📉 Price stability", "🔮 ML forecast"])
    for tab, fn in zip(tabs, (load_tab, correctness_tab, broker_tab, stability_tab, ml_tab)):
        with tab:
            fn()
