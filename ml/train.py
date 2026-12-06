"""
SurgeFlow - train the surge forecast model.

Predicts the price riders will see in each zone 1 city hour (60 real seconds) ahead.

Data:
  - training days and separate test days are generated with ml/generate_history.py
    (same simulator + same pricing rule as the live system, different random seeds)
  - optionally add real engine output with --extra output/prices.csv

Model: HistGradientBoostingRegressor (gradient-boosted decision trees, scikit-learn).
Baseline: "persistence" = the price stays what it is now. A forecast is only useful if it beats this.

  python ml/train.py                 # generate data if missing, train, evaluate, save
  python ml/train.py --regenerate    # make fresh data first
"""

import argparse
import json
import os
import sys
import time

import joblib
import matplotlib
import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.inspection import permutation_importance

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

PROJECT_HOME = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(PROJECT_HOME, "ml"))
import generate_history  # noqa: E402
from features import CATEGORICAL, FEATURES, HORIZON_STEPS, SLIDE_MS, build_features, status_of  # noqa: E402


def load_or_generate(path, days, seed, regenerate):
    if regenerate or not os.path.exists(path):
        print(f"🛠️  Generating {days} city days -> {path} (seed {seed})")
        generate_history.run(days, seed, path)
    return pd.read_csv(path)


def dataset(prices):
    df = build_features(prices, with_label=True)
    return df.dropna(subset=["y", "multiplier_lag6"])


def scores(y, pred, now):
    err = np.abs(y - pred)
    moving = y != now                                    # windows where the price really changed
    return {
        "mae": round(float(err.mean()), 4),
        "rmse": round(float(np.sqrt(((y - pred) ** 2).mean())), 4),
        "mae_when_price_changes": round(float(err[moving].mean()), 4),
        "status_accuracy": round(float((status_of(y) == status_of(np.round(pred, 1))).mean()), 4),
        "within_0_2": round(float((err <= 0.2).mean()), 4),
    }


def main():
    p = argparse.ArgumentParser(description="Train the SurgeFlow price forecast model")
    p.add_argument("--train-days", type=float, default=30)
    p.add_argument("--test-days", type=float, default=3)
    p.add_argument("--regenerate", action="store_true", help="generate fresh simulation data")
    p.add_argument("--extra", nargs="*", default=[], help="extra price CSVs from the live engine (training only)")
    p.add_argument("--model-out", default="ml/models/surge_forecast.joblib")
    p.add_argument("--results-dir", default="docs/results/ml")
    a = p.parse_args()
    os.chdir(PROJECT_HOME)
    os.makedirs(os.path.dirname(a.model_out), exist_ok=True)
    os.makedirs(a.results_dir, exist_ok=True)

    train_prices = load_or_generate("data/history_train.csv", a.train_days, 7, a.regenerate)
    test_prices = load_or_generate("data/history_test.csv", a.test_days, 99, a.regenerate)
    train = dataset(train_prices)
    for path in a.extra:
        extra = dataset(pd.read_csv(path))
        print(f"➕ {len(extra)} rows from {path}")
        train = pd.concat([train, extra], ignore_index=True)
    test = dataset(test_prices)
    print(f"📚 train rows {len(train)} | test rows {len(test)} | {len(FEATURES)} features | "
          f"horizon {HORIZON_STEPS * SLIDE_MS // 1000}s ahead")

    t0 = time.time()
    model = HistGradientBoostingRegressor(
        max_iter=400, learning_rate=0.05, max_leaf_nodes=31, min_samples_leaf=40, l2_regularization=1.0,
        categorical_features=[FEATURES.index(c) for c in CATEGORICAL], random_state=0)
    model.fit(train[FEATURES], train["y"])
    print(f"🧠 trained in {time.time() - t0:.1f}s")

    y, now = test["y"].to_numpy(), test["multiplier"].to_numpy()
    pred = np.clip(model.predict(test[FEATURES]), 1.0, 2.5)
    trend = np.clip(now + (now - test["multiplier_lag6"].to_numpy()), 1.0, 2.5)
    results = {
        "model": scores(y, pred, now),
        "baseline_persistence": scores(y, now, now),
        "baseline_trend": scores(y, trend, now),
    }
    imp = permutation_importance(model, test[FEATURES].iloc[:6000], test["y"].iloc[:6000],
                                 n_repeats=3, random_state=0, scoring="neg_mean_absolute_error")
    importance = sorted(zip(FEATURES, imp.importances_mean), key=lambda kv: -kv[1])

    print("\n               MAE    RMSE   MAE(when price changes)  status acc  |err|<=0.2")
    for name, s in results.items():
        print(f"  {name:<22} {s['mae']:.3f}  {s['rmse']:.3f}  {s['mae_when_price_changes']:.3f}"
              f"                    {s['status_accuracy']:.3f}       {s['within_0_2']:.3f}")
    gain = 1 - results["model"]["mae"] / results["baseline_persistence"]["mae"]
    print(f"\n✅ model error is {gain * 100:.0f}% lower than 'price stays the same'")
    print("   most useful features:", ", ".join(f for f, _ in importance[:6]))

    joblib.dump({"model": model, "features": FEATURES, "horizon_steps": HORIZON_STEPS, "slide_ms": SLIDE_MS,
                 "trained_at": time.strftime("%Y-%m-%d %H:%M"), "metrics": results}, a.model_out)
    with open(os.path.join(a.results_dir, "metrics.json"), "w") as f:
        json.dump({"train_rows": len(train), "test_rows": len(test), "horizon_sec": HORIZON_STEPS * SLIDE_MS // 1000,
                   "improvement_vs_persistence": round(gain, 4), **results,
                   "feature_importance": {k: round(float(v), 5) for k, v in importance}}, f, indent=2)

    # --- graphs for the report ---
    test = test.assign(pred=pred)
    fig, axes = plt.subplots(2, 1, figsize=(11, 6.5), sharex=True)
    for ax, zone in zip(axes, ["Blue Area", "G-9"]):
        z = test[test["zone"] == zone].iloc[: 6 * 24]                     # first 24 city hours (6 windows/hour)
        t = (z["window_end_ms"] - z["window_end_ms"].min()) / 60000 + HORIZON_STEPS * SLIDE_MS / 60000
        ax.step(t, z["y"], where="post", label="actual price", lw=2)
        ax.step(t, z["pred"], where="post", label="forecast (made 1 city hour earlier)", lw=1.5)
        ax.step(t, z["multiplier"], where="post", label="baseline: price stays the same", lw=1, ls=":")
        ax.set_title(zone)
        ax.set_ylabel("multiplier")
        ax.grid(alpha=0.3)
    axes[0].legend(loc="upper right", fontsize=8)
    axes[1].set_xlabel("real minutes (1 min = 1 city hour)")
    fig.tight_layout()
    fig.savefig(os.path.join(a.results_dir, "forecast_vs_actual.png"), dpi=130)

    fig, ax = plt.subplots(figsize=(7, 5))
    top = importance[:12][::-1]
    ax.barh([f for f, _ in top], [v for _, v in top])
    ax.set_xlabel("increase in MAE when the feature is shuffled")
    ax.set_title("What the forecast model relies on")
    fig.tight_layout()
    fig.savefig(os.path.join(a.results_dir, "feature_importance.png"), dpi=130)

    fig, ax = plt.subplots(figsize=(6, 4))
    names = ["model", "baseline_trend", "baseline_persistence"]
    ax.bar(["forecast model", "trend", "price stays\nthe same"], [results[n]["mae"] for n in names])
    ax.set_ylabel("mean absolute error (multiplier)")
    ax.set_title(f"Price forecast {HORIZON_STEPS * SLIDE_MS // 1000}s (1 city hour) ahead")
    fig.tight_layout()
    fig.savefig(os.path.join(a.results_dir, "forecast_mae.png"), dpi=130)
    print(f"💾 model -> {a.model_out} | graphs + metrics -> {a.results_dir}/")


if __name__ == "__main__":
    main()
