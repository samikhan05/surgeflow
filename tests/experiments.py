"""
SurgeFlow - automated experiments for the report

Runs the REAL pipeline (simulator -> Kafka -> Spark engine) on separate test topics (test-*),
changes the conditions step by step, and saves CSV tables + graphs to docs/results/<experiment>/.

  load         growing event rates           -> latency and batch time vs events/s
  correctness  duplicates + late events      -> engine counts vs exact batch recount, price error
  broker       Kafka is stopped for 45 s     -> what breaks, how fast the system recovers, data loss
  stability    offline, no Kafka needed      -> raw vs smoothed vs dead-band prices

  python tests/experiments.py load
  python tests/experiments.py all            (about 25 minutes)
  python tests/experiments.py all --quick    (shorter phases, about 12 minutes)

Raw files (events, engine output, logs) go to data/test_runs/<experiment>/.
"""

import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import time

import matplotlib
import numpy as np
import pandas as pd

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

PROJECT_HOME = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(PROJECT_HOME, "streaming"))
sys.path.insert(0, os.path.join(PROJECT_HOME, "simulator"))
from config import DEFAULT_CONTROL, ZONE_NAMES  # noqa: E402
from pricing import ExactWindowCounter, SurgePricer  # noqa: E402

RUNS_DIR = os.path.join(PROJECT_HOME, "data", "test_runs")
RESULTS_DIR = os.path.join(PROJECT_HOME, "docs", "results")
TEST_PREFIX = "test-"
PY = sys.executable


# ----------------------------------------------------------------------------------
# Running the pipeline
# ----------------------------------------------------------------------------------
class Pipeline:
    """Starts the Spark engine and the simulator as separate processes, like in real life."""

    def __init__(self, name, fresh=True):
        self.name = name
        self.dir = os.path.join(RUNS_DIR, name)
        if not fresh:                                           # only analyse an earlier run
            self.out = os.path.join(self.dir, "out")
            self.events_path = os.path.join(self.dir, "events.jsonl")
            self.phases = pd.read_csv(os.path.join(self.dir, "phases.csv")).to_dict("records")
            return
        shutil.rmtree(self.dir, ignore_errors=True)
        os.makedirs(self.dir)
        self.out = os.path.join(self.dir, "out")
        self.control_path = os.path.join(self.dir, "control.json")
        self.events_path = os.path.join(self.dir, "events.jsonl")
        self.env = dict(os.environ, SURGEFLOW_TOPIC_PREFIX=TEST_PREFIX, PYTHONUNBUFFERED="1")
        self.engine = self.sim = None
        self.phases = []
        self.set_control()

    def set_control(self, **changes):
        ctrl = dict(DEFAULT_CONTROL, fixed_hour=13.0)      # fixed city hour = same conditions in every phase
        ctrl.update(changes)
        tmp = self.control_path + ".tmp"
        with open(tmp, "w") as f:
            json.dump(ctrl, f)
        os.replace(tmp, self.control_path)
        return ctrl

    def start_engine(self, *extra):
        log = open(os.path.join(self.dir, "engine.log"), "w")
        self.engine = subprocess.Popen(
            [PY, "streaming/surge_engine.py", "--checkpoint-dir", os.path.join(self.dir, "checkpoints"),
             "--output-dir", self.out, *extra],
            cwd=PROJECT_HOME, env=self.env, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        log_path = os.path.join(self.dir, "engine.log")
        print("   starting Spark engine", end="", flush=True)
        for _ in range(120):
            time.sleep(2)
            print(".", end="", flush=True)
            if self.engine.poll() is not None:
                raise RuntimeError(f"engine exited, see {log_path}")
            if "pricing engine running" in open(log_path, errors="ignore").read():
                time.sleep(15)                                  # let the query attach to Kafka
                print(" ready")
                return
        raise RuntimeError("engine did not start in 4 minutes")

    def start_sim(self, duration, *extra):
        log = open(os.path.join(self.dir, "simulator.log"), "w")
        self.sim = subprocess.Popen(
            [PY, "simulator/city_simulator.py", "--control-file", self.control_path, "--status-file", "none",
             "--record", self.events_path, "--duration", str(duration), "--stats-every", "30", *extra],
            cwd=PROJECT_HOME, env=self.env, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)

    def run_phases(self, phases):
        """phases: list of (label, seconds, control changes). Conditions change while everything runs."""
        for label, seconds, changes in phases:
            ctrl = self.set_control(**changes)
            start = time.time()
            print(f"   ▶ {label:<28} {seconds:4.0f}s  {changes}")
            time.sleep(seconds)
            self.phases.append({"phase": label, "start_ms": int(start * 1000), "end_ms": int(time.time() * 1000),
                                **{k: ctrl[k] for k in ("rate_scale", "late_pct", "dup_pct")}})
        pd.DataFrame(self.phases).to_csv(os.path.join(self.dir, "phases.csv"), index=False)

    def stop(self, wait_after=15):
        if self.sim and self.sim.poll() is None:
            self.sim.send_signal(signal.SIGINT)
            self.sim.wait(timeout=60)
        time.sleep(wait_after)                                   # let the engine price the last windows
        if self.engine and self.engine.poll() is None:
            self.engine.send_signal(signal.SIGINT)               # clean stop (Ctrl+C)
            try:
                self.engine.wait(timeout=60)
            except subprocess.TimeoutExpired:
                self.engine.kill()

    def kill(self):
        for p in (self.sim, self.engine):
            if p and p.poll() is None:
                p.kill()

    # ---- results ----
    def prices(self):
        return pd.read_csv(os.path.join(self.out, "prices.csv"))

    def metrics(self):
        m = pd.read_csv(os.path.join(self.out, "engine_metrics.csv"))
        m["t_ms"] = pd.to_datetime(m["time"]).astype("int64") // 10**6
        return m

    def events(self):
        return pd.read_json(self.events_path, lines=True)

    def sim_summary(self):
        lines = [ln for ln in open(os.path.join(self.dir, "simulator.log")) if ln.startswith("✅ Done")]
        if not lines:
            return {}
        return {kv.split("=")[0]: int(kv.split("=")[1]) for kv in lines[-1].split() if "=" in kv}


def phase_of(df, phases, start_col="window_start_ms", end_col="window_end_ms"):
    """Label each window with the phase it lies completely inside (windows across two phases are dropped)."""
    label = pd.Series(index=df.index, dtype=object)
    for p in phases:
        inside = (df[start_col] >= p["start_ms"]) & (df[end_col] <= p["end_ms"])
        label[inside] = p["phase"]
    return label


def exact_truth(events):
    """Exact recount of every recorded event (duplicates removed, late events included) = ground truth."""
    c = ExactWindowCounter()
    for e in events.to_dict("records"):
        c.add(e)
    return c


def save(fig, folder, name):
    os.makedirs(folder, exist_ok=True)
    fig.tight_layout()
    fig.savefig(os.path.join(folder, name), dpi=130)
    plt.close(fig)


def kafka_up():
    import socket
    try:
        with socket.create_connection(("localhost", 9092), timeout=2):
            return True
    except OSError:
        return False


def ensure_topics():
    subprocess.run(["bash", "scripts/create_topics.sh", TEST_PREFIX], cwd=PROJECT_HOME,
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


# ----------------------------------------------------------------------------------
# 1. Growing event rates
# ----------------------------------------------------------------------------------
def exp_load(phase_sec):
    print("\n🧪 LOAD TEST: growing event rates")
    out = os.path.join(RESULTS_DIR, "load")
    scales = [1, 10, 50, 100, 200, 400]
    pl = Pipeline("load")
    try:
        pl.start_engine()
        pl.start_sim(phase_sec * len(scales) + 60, "--no-price-feed")
        time.sleep(20)
        pl.run_phases([(f"rate x{s}", phase_sec, {"rate_scale": s}) for s in scales])
    finally:
        pl.stop()
        pl.kill()

    prices, metrics, phases = pl.prices(), pl.metrics(), pl.phases
    ev = pl.events()
    rows = []
    for p in phases:
        sent = ev[(ev["produced_at_ms"] >= p["start_ms"]) & (ev["produced_at_ms"] < p["end_ms"])]
        # windows that CLOSED in this phase (skip the first 20 s while the new rate builds up)
        w = prices[prices["window_end_ms"].between(p["start_ms"] + 20_000, p["end_ms"])]
        lat = w.groupby("window_end_ms")["latency_ms"].max() / 1000
        m = metrics[(metrics["t_ms"] >= p["start_ms"] + 30_000) & (metrics["t_ms"] < p["end_ms"])]
        rows.append({"phase": p["phase"], "rate_scale": p["rate_scale"],
                     "events_per_sec": round(len(sent) / ((p["end_ms"] - p["start_ms"]) / 1000), 1),
                     "spark_rows_per_sec": round(m["processed_rows_per_sec"].mean(), 1),
                     "batch_ms_avg": round(m["batch_duration_ms"].mean()), "batch_ms_max": m["batch_duration_ms"].max(),
                     "latency_p50_s": round(lat.median(), 2), "latency_p95_s": round(lat.quantile(0.95), 2),
                     "latency_max_s": round(lat.max(), 2), "windows": len(lat)})
    res = pd.DataFrame(rows)
    os.makedirs(out, exist_ok=True)
    res.to_csv(os.path.join(out, "load_results.csv"), index=False)
    print(res.to_string(index=False))

    fig, ax = plt.subplots(1, 2, figsize=(11, 4))
    ax[0].plot(res["events_per_sec"], res["latency_p50_s"], "o-", label="median")
    ax[0].plot(res["events_per_sec"], res["latency_p95_s"], "s--", label="95th percentile")
    ax[0].set(xlabel="events per second into Kafka", ylabel="seconds", title="Price latency (window close → price)")
    ax[0].legend()
    ax[0].grid(alpha=0.3)
    ax[1].bar(res["phase"], res["batch_ms_avg"] / 1000, label="average")
    ax[1].plot(res["phase"], res["batch_ms_max"] / 1000, "ko", label="max")
    ax[1].axhline(5, color="red", ls="--", label="trigger interval (5 s)")
    ax[1].set(ylabel="seconds", title="Spark micro-batch duration")
    ax[1].legend()
    save(fig, out, "load_latency.png")
    return res


# ----------------------------------------------------------------------------------
# 2. Duplicates + late events: engine vs exact recount
# ----------------------------------------------------------------------------------
def exp_correctness(phase_sec):
    print("\n🧪 CORRECTNESS: duplicates and late events vs exact batch recount")
    out = os.path.join(RESULTS_DIR, "correctness")
    plan = [("clean", {}), ("duplicates 20%", {"dup_pct": 20}), ("late 10%", {"late_pct": 10}),
            ("late 25%", {"late_pct": 25}), ("late 10% + dup 10%", {"late_pct": 10, "dup_pct": 10})]
    pl = Pipeline("correctness")
    try:
        pl.start_engine()
        pl.start_sim(phase_sec * len(plan) + 60)
        time.sleep(20)
        pl.run_phases([(label, phase_sec, ch) for label, ch in plan])
        time.sleep(10)
    finally:
        pl.stop(wait_after=20)
        pl.kill()

    return analyze_correctness(pl)


def analyze_correctness(pl):
    out = os.path.join(RESULTS_DIR, "correctness")
    prices, metrics, ev = pl.prices(), pl.metrics(), pl.events()
    truth_all = exact_truth(ev)                              # every event (late ones too), duplicates removed
    truth_on_time = exact_truth(ev[~ev["is_late"]])          # only events that were sent on time
    first_phase = pl.phases[0]["start_ms"]
    prices = prices[prices["window_start_ms"] >= first_phase].copy()     # simulator ran for the whole window
    for name, t in (("all", truth_all), ("on_time", truth_on_time)):
        c = pd.DataFrame([t.counts(z, e) for z, e in zip(prices["zone"], prices["window_end_ms"])])
        prices[f"req_{name}"], prices[f"drv_{name}"] = c["requests"].values, c["available_drivers"].values
    # phase = the conditions when the window CLOSED (late events land in earlier windows)
    prices["phase"] = None
    for p in pl.phases:
        prices.loc[prices["window_end_ms"].between(p["start_ms"], p["end_ms"]), "phase"] = p["phase"]

    # "perfect" price: the pricing rule's target (before smoothing) computed from the COMPLETE data.
    # Comparing targets isolates the effect of late data (smoothing history would otherwise blur it).
    rule = SurgePricer()
    prices["perfect_target"] = [round(rule.target(r, d)[1], 2) for r, d in zip(prices["req_all"], prices["drv_all"])]
    hb = 60 / 5                                             # free-driver average -> number of heartbeats
    on_time_events = prices["req_on_time"] + prices["drv_on_time"] * hb
    all_events = prices["req_all"] + prices["drv_all"] * hb
    prices["late_share"] = 1 - on_time_events / all_events.clip(lower=1)
    prices["price_error"] = (prices["target_multiplier"] - prices["perfect_target"]).abs().round(3)

    dup_ids = ev[ev.duplicated("event_id", keep="first")]
    rows = []
    for p in pl.phases:
        w = prices[prices["phase"] == p["phase"]]
        sent = ev[(ev["produced_at_ms"] >= p["start_ms"]) & (ev["produced_at_ms"] < p["end_ms"])]
        m = metrics[(metrics["t_ms"] >= p["start_ms"]) & (metrics["t_ms"] < p["end_ms"])]
        rows.append({
            "phase": p["phase"], "late_pct": p["late_pct"], "dup_pct": p["dup_pct"], "zone_windows": len(w),
            "events_sent": len(sent),
            "duplicates_sent": int(dup_ids["produced_at_ms"].between(p["start_ms"], p["end_ms"]).sum()),
            "late_sent": int(sent["is_late"].sum()),
            "late_rows_dropped_by_spark": int(m["late_rows_dropped"].sum()),
            "windows_over_counted": int((w["requests"] > w["req_all"]).sum()),
            # correct = at least every on-time event, never more than all events (late ones may still be
            # counted in windows that were still open when they arrived)
            "requests_correct_pct": round(((w["requests"] >= w["req_on_time"]) & (w["requests"] <= w["req_all"])).mean() * 100, 1),
            "drivers_correct_pct": round(((w["available_drivers"] >= w["drv_on_time"] - 0.05)
                                          & (w["available_drivers"] <= w["drv_all"] + 0.05)).mean() * 100, 1),
        })
    res = pd.DataFrame(rows)
    bins = pd.cut(prices["late_share"], [-0.01, 0.0001, 0.1, 0.2, 0.3, 1.0],
                  labels=["0%", "0-10%", "10-20%", "20-30%", ">30%"])
    by_late = prices.groupby(bins, observed=True).agg(
        zone_windows=("price_error", "size"),
        requests_counted_pct=("requests", lambda r: round(r.sum() / max(prices.loc[r.index, "req_all"].sum(), 1) * 100, 1)),
        price_equal_pct=("price_error", lambda e: round((e == 0).mean() * 100, 1)),
        price_mean_abs_error=("price_error", lambda e: round(e.mean(), 3))).reset_index(names="late_events_in_window")
    os.makedirs(out, exist_ok=True)
    res.to_csv(os.path.join(out, "correctness_results.csv"), index=False)
    by_late.to_csv(os.path.join(out, "late_events_effect.csv"), index=False)
    prices.to_csv(os.path.join(pl.dir, "prices_vs_truth.csv"), index=False)
    print(res.to_string(index=False))
    print()
    print(by_late.to_string(index=False))
    total = {"zone_windows": len(prices), "windows_over_counted": int((prices["requests"] > prices["req_all"]).sum()),
             "requests_correct_pct": round(((prices["requests"] >= prices["req_on_time"])
                                            & (prices["requests"] <= prices["req_all"])).mean() * 100, 2),
             "requests_counted_of_all_pct": round(prices["requests"].sum() / prices["req_all"].sum() * 100, 2),
             "target_price_equal_to_perfect_pct": round((prices["price_error"] == 0).mean() * 100, 1),
             "price_mean_abs_error": round(prices["price_error"].mean(), 3)}
    with open(os.path.join(out, "correctness_summary.json"), "w") as f:
        json.dump(total, f, indent=2)
    print("\n   overall:", total)

    fig, ax = plt.subplots(1, 2, figsize=(12, 4.2))
    x = np.arange(len(res))
    ax[0].bar(x - 0.2, res["requests_correct_pct"], 0.4, label="ride requests")
    ax[0].bar(x + 0.2, res["drivers_correct_pct"], 0.4, label="free drivers")
    for i, v in enumerate(res["windows_over_counted"]):
        ax[0].text(i, 5, f"over-counted: {v}", ha="center", rotation=90, color="white", fontsize=8)
    ax[0].set_xticks(x, res["phase"], rotation=15)
    ax[0].set(ylim=(0, 105), ylabel="% of windows counted correctly",
              title="Correct = all on-time events, no duplicates, never above full count")
    ax[0].legend(loc="lower right")
    xb = np.arange(len(by_late))
    ax[1].bar(xb, by_late["price_mean_abs_error"], color="tab:red")
    for i, r in by_late.iterrows():
        ax[1].text(i, r["price_mean_abs_error"], f"{r['price_equal_pct']:.0f}% same\n{r['requests_counted_pct']:.0f}% counted",
                   ha="center", va="bottom", fontsize=8)
    ax[1].set_xticks(xb, by_late["late_events_in_window"])
    ax[1].set(ylabel="mean |target price - target from complete data|",
              xlabel="share of a window's events (requests + driver updates) that arrived late",
              title="Effect of late events on the price")
    ax[1].set_ylim(0, max(by_late["price_mean_abs_error"].max() * 1.4, 0.05))
    save(fig, out, "correctness.png")
    return res


# ----------------------------------------------------------------------------------
# 3. Broker failure
# ----------------------------------------------------------------------------------
def exp_broker(down_sec, before_sec=60, after_sec=150):
    print(f"\n🧪 BROKER FAILURE: Kafka is stopped for {down_sec}s and started again")
    print("   ⚠️  This stops Kafka for everything on this machine (also a running live demo).")
    out = os.path.join(RESULTS_DIR, f"broker_failure_{down_sec}s")
    pl = Pipeline(f"broker_{down_sec}s")
    timeline = {}
    try:
        pl.start_engine()
        pl.start_sim(before_sec + down_sec + after_sec + 60)
        time.sleep(20)
        pl.run_phases([("before failure", before_sec, {})])
        print("   💥 stopping Kafka")
        timeline["kafka_stop_ms"] = int(time.time() * 1000)
        subprocess.run(["bash", "scripts/stop_kafka.sh"], cwd=PROJECT_HOME, stdout=subprocess.DEVNULL)
        if kafka_up():
            raise RuntimeError("Kafka did not stop")
        timeline["kafka_down_ms"] = int(time.time() * 1000)
        time.sleep(down_sec)
        print("   🔌 starting Kafka again")
        subprocess.run(["bash", "scripts/start_kafka.sh"], cwd=PROJECT_HOME, stdout=subprocess.DEVNULL)
        if not kafka_up():
            raise RuntimeError("Kafka did not start again - check ~/kafka/logs/server.log")
        timeline["kafka_up_ms"] = int(time.time() * 1000)
        pl.phases.append({"phase": "outage", "start_ms": timeline["kafka_stop_ms"], "end_ms": timeline["kafka_up_ms"],
                          "rate_scale": 1, "late_pct": 0, "dup_pct": 0})
        pl.run_phases([("after recovery", after_sec, {})])
    finally:
        if not kafka_up():
            subprocess.run(["bash", "scripts/start_kafka.sh"], cwd=PROJECT_HOME, stdout=subprocess.DEVNULL)
        pl.stop(wait_after=25)
        pl.kill()

    prices, metrics, ev = pl.prices(), pl.metrics(), pl.events()
    truth = exact_truth(ev)
    per_window = prices.groupby("window_end_ms").agg(published_at_ms=("published_at_ms", "max"),
                                                    requests=("requests", "sum"), latency_ms=("latency_ms", "max"))
    per_window["true_requests"] = [sum(truth.counts(z, e)["requests"] for z in ZONE_NAMES) for e in per_window.index]
    ends = per_window.index.to_numpy()
    after_up = per_window[per_window["published_at_ms"] > timeline["kafka_up_ms"]]
    during = per_window[(per_window.index > timeline["kafka_stop_ms"]) & (per_window.index <= timeline["kafka_up_ms"])]
    sim = pl.sim_summary()
    summary = {
        "outage_seconds": round((timeline["kafka_up_ms"] - timeline["kafka_stop_ms"]) / 1000, 1),
        "longest_gap_between_prices_s": round(np.diff(np.sort(per_window["published_at_ms"].to_numpy())).max() / 1000, 1),
        "first_price_after_kafka_up_s": round((after_up["published_at_ms"].min() - timeline["kafka_up_ms"]) / 1000, 1)
        if len(after_up) else None,
        "windows_missing": int(len(np.arange(ends.min(), ends.max() + 1, 10_000)) - len(ends)),
        "windows_during_outage_priced_later": len(during),
        "requests_counted_pct_outage_windows": round(during["requests"].sum() / max(during["true_requests"].sum(), 1) * 100, 1)
        if len(during) else None,
        "requests_counted_pct_all": round(per_window["requests"].sum() / max(per_window["true_requests"].sum(), 1) * 100, 1),
        "engine_query_restarts": int(metrics["query_restarts"].max()),
        "engine_publish_failures": int(metrics["publish_failures"].max()),
        "simulator_events_buffered_during_outage": sim.get("send_failures"),
        "simulator_events_lost": sim.get("lost"),
        "events_recorded": len(ev),
    }
    os.makedirs(out, exist_ok=True)
    with open(os.path.join(out, "broker_failure_summary.json"), "w") as f:
        json.dump({**summary, **timeline}, f, indent=2)
    per_window.to_csv(os.path.join(out, "broker_failure_windows.csv"))
    for k, v in summary.items():
        print(f"   {k:<40} {v}")

    t0 = timeline["kafka_stop_ms"]
    fig, ax = plt.subplots(2, 1, figsize=(11, 6), sharex=True)
    ax[0].plot((per_window.index - t0) / 1000, per_window["latency_ms"] / 1000, "o-", ms=3)
    ax[0].set(ylabel="price latency (s)", title="Kafka broker failure and recovery")
    ax[1].plot((per_window.index - t0) / 1000, per_window["true_requests"], label="true ride requests", lw=2)
    ax[1].plot((per_window.index - t0) / 1000, per_window["requests"], "--", label="counted by engine")
    ax[1].set(ylabel="requests / window (all zones)", xlabel="seconds since Kafka was stopped (window end time)")
    ax[1].legend()
    for a in ax:
        a.axvspan(0, (timeline["kafka_up_ms"] - t0) / 1000, color="red", alpha=0.12, label="Kafka down")
        a.grid(alpha=0.3)
    save(fig, out, "broker_failure.png")
    return summary


# ----------------------------------------------------------------------------------
# 4. Price stability (offline)
# ----------------------------------------------------------------------------------
def exp_stability():
    print("\n🧪 PRICE STABILITY: raw vs smoothed vs dead-band (same demand/supply data)")
    out = os.path.join(RESULTS_DIR, "stability")
    path = os.path.join(PROJECT_HOME, "data", "history_test.csv")
    if not os.path.exists(path):
        sys.path.insert(0, os.path.join(PROJECT_HOME, "ml"))
        import generate_history
        generate_history.run(3, 99, path)
    data = pd.read_csv(path).sort_values(["window_end_ms", "zone"])
    configs = {
        "raw (no smoothing)": dict(alpha=1.0, deadband=0.0),
        "smoothing a=0.5": dict(alpha=0.5, deadband=0.0),
        "smoothing a=0.5 + dead-band (used)": dict(alpha=0.5, deadband=0.15),
        "smoothing a=0.3 + dead-band": dict(alpha=0.3, deadband=0.15),
    }
    windows_per_city_hour = 6
    rows, series = [], {}
    for name, cfg in configs.items():
        pricer = SurgePricer(**cfg)
        shown = [pricer.price(z, r, d)["multiplier"] for z, r, d in
                 zip(data["zone"], data["requests"], data["available_drivers"])]
        df = data[["zone", "window_end_ms", "target_multiplier"]].assign(shown=shown)
        df["target"] = [SurgePricer().target(r, d)[1] for r, d in zip(data["requests"], data["available_drivers"])]
        d = df.groupby("zone")["shown"].diff()
        changes = d.fillna(0) != 0
        sign = np.sign(d.fillna(0))
        flips = (sign != 0) & (sign == -df.assign(s=sign).groupby("zone")["s"].shift(1).fillna(0))
        hours = len(df) / len(ZONE_NAMES) / windows_per_city_hour
        rows.append({"config": name, "alpha": cfg["alpha"], "deadband": cfg["deadband"],
                     "changes_per_zone_per_city_hour": round(changes.sum() / len(ZONE_NAMES) / hours, 2),
                     "avg_change_size": round(d[changes].abs().mean(), 3),
                     "up_down_flips_per_zone_per_city_hour": round(flips.sum() / len(ZONE_NAMES) / hours, 2),
                     "price_std": round(df["shown"].std(), 3),
                     "tracking_error_vs_target": round((df["shown"] - df["target"]).abs().mean(), 3)})
        series[name] = df
    res = pd.DataFrame(rows)
    os.makedirs(out, exist_ok=True)
    res.to_csv(os.path.join(out, "stability_results.csv"), index=False)
    print(res.to_string(index=False))

    fig, ax = plt.subplots(1, 2, figsize=(13, 4.2), gridspec_kw={"width_ratios": [1, 1.6]})
    x = np.arange(len(res))
    ax[0].bar(x - 0.2, res["up_down_flips_per_zone_per_city_hour"], 0.4, label="up-down flips / zone / city hour")
    ax[0].bar(x + 0.2, res["avg_change_size"], 0.4, label="average size of a price change")
    ax[0].plot(x, res["tracking_error_vs_target"], "kD-", label="lag behind raw price (cost of smoothing)")
    ax[0].set_xticks(x, [c.replace(" + ", "\n+ ") for c in res["config"]], fontsize=7)
    ax[0].set(title="Stability (lower = calmer) vs reaction speed")
    ax[0].legend(fontsize=7)
    ax[0].grid(alpha=0.3, axis="y")
    zone = "G-9"
    for name in ["raw (no smoothing)", "smoothing a=0.5 + dead-band (used)"]:
        z = series[name][series[name]["zone"] == zone].iloc[:6 * 12]
        ax[1].step((z["window_end_ms"] - z["window_end_ms"].min()) / 60000, z["shown"], where="post", label=name)
    ax[1].set(xlabel="real minutes (1 min = 1 city hour)", ylabel="price shown to riders",
              title=f"{zone}: 12 city hours")
    ax[1].legend()
    ax[1].grid(alpha=0.3)
    save(fig, out, "stability.png")
    return res


def main():
    p = argparse.ArgumentParser(description="SurgeFlow experiments")
    p.add_argument("experiment", choices=["load", "correctness", "broker", "stability", "all"])
    p.add_argument("--quick", action="store_true", help="shorter phases")
    p.add_argument("--down-sec", type=int, default=45, help="broker test: how long Kafka stays down")
    p.add_argument("--analyze-only", action="store_true", help="re-analyse the last correctness run (no new run)")
    a = p.parse_args()
    os.chdir(PROJECT_HOME)
    if a.analyze_only:
        analyze_correctness(Pipeline("correctness", fresh=False))
        return
    phase = 75 if a.quick else 120
    if a.experiment != "stability":
        ensure_topics()
    if a.experiment in ("stability", "all"):
        exp_stability()
    if a.experiment in ("load", "all"):
        exp_load(phase)
    if a.experiment in ("correctness", "all"):
        exp_correctness(phase)
    if a.experiment in ("broker", "all"):
        exp_broker(down_sec=a.down_sec)
    print(f"\n✅ done - tables and graphs in {RESULTS_DIR}/")


if __name__ == "__main__":
    main()
