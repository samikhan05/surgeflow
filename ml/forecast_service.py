"""
SurgeFlow - live surge forecast service

  Kafka surge-prices  ->  model (ml/models/surge_forecast.joblib)  ->  Kafka surge-forecast
                                                                     + output/forecasts.csv

For every priced window it predicts each zone's price 1 city hour (60 real seconds) ahead.
When that future window is priced, it compares forecast vs. reality and logs the error
(output/forecast_eval.csv) - so the model is evaluated on live data, not only offline.

Run (after the engine):
  python ml/forecast_service.py
Offline check on a saved price file (no Kafka):
  python ml/forecast_service.py --replay output/prices.csv
"""

import argparse
import csv
import json
import os
import sys
import time
import warnings

import joblib
import numpy as np
import pandas as pd

PROJECT_HOME = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(PROJECT_HOME, "ml"))
sys.path.insert(0, os.path.join(PROJECT_HOME, "simulator"))
from config import KAFKA_BOOTSTRAP, TOPIC_FORECAST, TOPIC_PRICES, ZONE_NAMES  # noqa: E402
from features import build_features, status_of  # noqa: E402

warnings.filterwarnings("ignore", message=".*does not implement kafka.serializer.*")   # kafka-python 3 notice
FORECAST_FIELDS = ["zone", "made_at_window_ms", "target_window_ms", "current_multiplier", "predicted_multiplier",
                   "predicted_raw", "predicted_status", "trend", "model_trained_at", "created_at_ms"]
EVAL_FIELDS = ["zone", "target_window_ms", "predicted", "actual", "persistence", "abs_error",
               "persistence_abs_error"]


class Forecaster:
    def __init__(self, model_path, out_dir, publish=None):
        bundle = joblib.load(model_path)
        self.model, self.features = bundle["model"], bundle["features"]
        self.horizon_ms = bundle["horizon_steps"] * bundle["slide_ms"]
        self.slide_ms = bundle["slide_ms"]
        self.version = bundle["trained_at"]
        self.publish = publish
        self.history = {}                   # (zone, window_end_ms) -> price record
        self.done = set()                   # windows already forecast
        self.waiting = {}                   # (zone, target_window_ms) -> (prediction, price at that time)
        self.err, self.base_err = [], []
        os.makedirs(out_dir, exist_ok=True)
        self.forecast_csv = os.path.join(out_dir, "forecasts.csv")
        self.eval_csv = os.path.join(out_dir, "forecast_eval.csv")
        print(f"🔮 model trained {self.version} | horizon {self.horizon_ms // 1000}s ahead")

    def add_price(self, rec):
        end = int(rec["window_end_ms"])
        self.history[(rec["zone"], end)] = rec
        if end in self.done:
            return
        if all((z, end) in self.history for z in ZONE_NAMES):        # every zone of this window is here
            self.done.add(end)
            self._evaluate(end)
            self._forecast(end)
            keep_from = end - 15 * self.slide_ms                       # features need the last 6 windows
            for key in [k for k in self.history if k[1] < keep_from]:
                del self.history[key]
            self.done = {e for e in self.done if e >= keep_from}

    def _forecast(self, end):
        feats = build_features(pd.DataFrame(list(self.history.values())))
        rows = feats[feats["window_end_ms"] == end]
        raw = np.clip(self.model.predict(rows[self.features]), 1.0, 2.5)
        now_ms = int(time.time() * 1000)
        out = []
        for zone, current, p in zip(rows["zone"], rows["multiplier"], raw):
            shown = round(float(p), 1)
            out.append({
                "zone": zone, "made_at_window_ms": end, "target_window_ms": end + self.horizon_ms,
                "current_multiplier": float(current), "predicted_multiplier": shown,
                "predicted_raw": round(float(p), 3), "predicted_status": str(status_of(np.array([shown]))[0]),
                "trend": "up" if shown - current >= 0.2 else ("down" if current - shown >= 0.2 else "flat"),
                "model_trained_at": self.version, "created_at_ms": now_ms,
            })
            self.waiting[(zone, end + self.horizon_ms)] = (float(p), float(current))
        if self.publish:
            self.publish(out)
        self._append(self.forecast_csv, FORECAST_FIELDS, out)
        rising = [f"{r['zone']} {r['current_multiplier']}→{r['predicted_multiplier']}x" for r in out if r["trend"] == "up"]
        print(f"🔮 {time.strftime('%H:%M:%S', time.localtime(end / 1000))} | rising: {', '.join(rising[:4]) or '-'}"
              + (f" | live MAE {np.mean(self.err[-600:]):.3f} vs stays-same {np.mean(self.base_err[-600:]):.3f}"
                 if self.err else ""))

    def _evaluate(self, end):
        rows = []
        for zone in ZONE_NAMES:
            if (zone, end) in self.waiting:
                pred, then = self.waiting.pop((zone, end))
                actual = float(self.history[(zone, end)]["multiplier"])
                rows.append({"zone": zone, "target_window_ms": end, "predicted": round(pred, 3), "actual": actual,
                             "persistence": then, "abs_error": round(abs(pred - actual), 3),
                             "persistence_abs_error": round(abs(then - actual), 3)})
                self.err.append(abs(pred - actual))
                self.base_err.append(abs(then - actual))
        self._append(self.eval_csv, EVAL_FIELDS, rows)
        for key in [k for k in self.waiting if k[1] < end]:               # target window never arrived
            del self.waiting[key]

    @staticmethod
    def _append(path, fields, rows):
        if not rows:
            return
        new = not os.path.exists(path)
        with open(path, "a", newline="") as f:
            w = csv.DictWriter(f, fieldnames=fields)
            if new:
                w.writeheader()
            w.writerows(rows)


def kafka_publisher(bootstrap):
    from kafka import KafkaProducer
    producer = KafkaProducer(bootstrap_servers=bootstrap, key_serializer=lambda k: k.encode("utf-8"),
                             value_serializer=lambda v: json.dumps(v).encode("utf-8"), max_block_ms=2000)

    def publish(records):
        try:
            for r in records:
                producer.send(TOPIC_FORECAST, key=r["zone"], value=r)
            producer.flush(timeout=5)
        except Exception as e:
            print(f"⚠️  could not publish forecast ({type(e).__name__})")
    return publish


def seed_history(fc, prices_csv, max_age_sec=180):
    """Start with the last minutes of prices so the first forecast already has its 60 s of history."""
    if not os.path.exists(prices_csv):
        return
    try:
        df = pd.read_csv(prices_csv).tail(300)
    except Exception:
        return
    df = df[df["window_end_ms"] >= (time.time() - max_age_sec) * 1000]
    for rec in df.to_dict("records"):
        fc.history[(rec["zone"], int(rec["window_end_ms"]))] = rec
    fc.done.update(int(e) for e in df["window_end_ms"].unique())
    if len(df):
        print(f"♻️  seeded with {len(df)} recent prices from {prices_csv}")


def main():
    p = argparse.ArgumentParser(description="SurgeFlow live price forecast")
    p.add_argument("--model", default="ml/models/surge_forecast.joblib")
    p.add_argument("--bootstrap", default=KAFKA_BOOTSTRAP)
    p.add_argument("--output-dir", default="output")
    p.add_argument("--replay", default=None, help="run on a saved prices CSV instead of Kafka")
    a = p.parse_args()
    os.chdir(PROJECT_HOME)
    if not os.path.exists(a.model):
        print(f"❌ No model at {a.model}. Train it first:  python ml/train.py")
        return 1

    if a.replay:
        fc = Forecaster(a.model, a.output_dir)
        for rec in pd.read_csv(a.replay).sort_values("window_end_ms").to_dict("records"):
            fc.add_price(rec)
        print(f"✅ replay done | MAE {np.mean(fc.err):.3f} vs 'price stays the same' {np.mean(fc.base_err):.3f} "
              f"over {len(fc.err)} forecasts")
        return 0

    fc = Forecaster(a.model, a.output_dir, publish=None)
    seed_history(fc, os.path.join(a.output_dir, "prices.csv"))
    print(f"   listening on {TOPIC_PRICES} -> publishing to {TOPIC_FORECAST}   (Ctrl+C to stop)")
    while True:
        try:
            from kafka import KafkaConsumer
            fc.publish = kafka_publisher(a.bootstrap)
            consumer = KafkaConsumer(TOPIC_PRICES, bootstrap_servers=a.bootstrap, auto_offset_reset="latest",
                                     enable_auto_commit=False,
                                     value_deserializer=lambda v: json.loads(v.decode("utf-8")))
            for msg in consumer:
                fc.add_price(msg.value)
        except KeyboardInterrupt:
            print("\n✅ forecast service stopped")
            return 0
        except Exception as e:
            print(f"⚠️  Kafka not reachable ({type(e).__name__}) - retrying in 5s")
            time.sleep(5)


if __name__ == "__main__":
    sys.exit(main())
