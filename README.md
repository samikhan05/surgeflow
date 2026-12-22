# SurgeFlow

**Real-time surge pricing for ride-hailing in Islamabad, built with Kafka and Spark Structured Streaming.**

SurgeFlow simulates a ride-hailing city with ride requests and moving drivers in 10 real Islamabad/Rawalpindi zones, and streams every event through Apache Kafka. Spark Structured Streaming counts riders and free drivers per zone in sliding windows. From those counts it computes a surge price, which it publishes to Kafka and to two live dashboards. An ML model predicts each zone's price one city hour ahead, and riders and drivers in the simulation react to the price, so demand and supply change with it.

*Big Data (CS323) semester project, Air University, Islamabad.*

![SurgeFlow live city view](docs/images/frontend-city.png)

---

## Contents
- [What it does](#what-it-does)
- [Architecture](#architecture)
- [Screenshots](#screenshots)
- [Results](#results)
- [How the price is computed](#how-the-price-is-computed)
- [Getting started](#getting-started)
- [Running the tests](#running-the-tests)
- [Project structure](#project-structure)
- [Limitations and future work](#limitations-and-future-work)
- [Team](#team)

---

## What it does

| Project brief | How SurgeFlow does it |
|---|---|
| Simulate ride requests and driver locations and send them through Kafka | `simulator/city_simulator.py`: 10 zones, 200 drivers with shifts, daily demand curves, real road distances, rain and events. Sends to the `ride-requests` and `driver-locations` topics. |
| Count requests and available drivers per zone in sliding windows | `streaming/surge_engine.py`: 60 s windows every 10 s, event time, 60 s watermark, exact de-duplication on `event_id` |
| Compute a surge multiplier with a rule you design | `streaming/pricing.py`: demand/supply ratio → target price → smoothing → 2.5x cap → dead-band (no flicker) |
| Publish prices to a topic and a dashboard | Kafka topic `surge-prices` + React frontend + Streamlit dashboard |
| Test growing event rates, late and duplicate events, broker failure | `tests/experiments.py`: load, correctness, broker-failure and stability experiments |
| Report latency, correctness and price stability | [Results](#results) below; raw CSV/JSON/PNG files in `docs/results/` |

**Extras beyond the brief**
- **Closed-loop city:** riders turn down high prices, and idle drivers drive towards surging zones. The price changes the city, just like in a real app.
- **ML forecast:** a gradient-boosting model predicts every zone's price 1 city hour ahead. Its accuracy is checked live against "the price stays the same".
- **Driver advice:** shows which *nearby* zone pays more after travel time and fuel, using the price expected *on arrival*.
- **Rider view:** fare estimate in PKR, driver ETA, and "wait N minutes and save X%".
- **Fault tolerance:**
  - the simulator buffers events while Kafka is down
  - the engine keeps unsent prices in a retry buffer
  - a watchdog restarts the Spark query from its checkpoint
- **City control panel:** rain (whole city or chosen zones, light/heavy), special events, a fixed clock, and load/late/duplicate sliders, all live.

**City clock:** 1 real minute = 1 city hour, so a whole day passes in 24 minutes.

---

## Architecture

```mermaid
flowchart LR
    SIM["City simulator<br/>200 drivers · 10 zones<br/>riders react to price"]
    K1[("Kafka<br/>ride-requests<br/>driver-locations")]
    SPARK["Spark Structured Streaming<br/>event time · 60 s watermark<br/>dedup on event_id<br/>60 s windows every 10 s"]
    PRICE["Pricing rule<br/>ratio → target → smoothing<br/>cap 2.5x · dead-band 0.15"]
    K2[("Kafka<br/>surge-prices")]
    ML["ML forecast service<br/>price 1 city hour ahead"]
    K3[("Kafka<br/>surge-forecast")]
    API["FastAPI bridge<br/>REST + live stream (SSE)"]
    FE["React frontend<br/>City · Driver · Rider<br/>Forecast · System"]
    ST["Streamlit dashboard<br/>live map · test results<br/>city control panel"]

    SIM -- events --> K1 --> SPARK --> PRICE --> K2
    K2 --> ML --> K3
    K2 -- "prices (closed loop)" --> SIM
    K2 & K3 & K1 --> API --> FE
    K2 & K3 & K1 --> ST
    FE -. "control: rain, events, clock" .-> SIM
    ST -. "control: rain, events, clock" .-> SIM
```

| Part | Technology |
|---|---|
| Messaging | Apache Kafka 3.9.1 (KRaft mode, no Zookeeper) |
| Stream processing | Apache Spark 3.5 / PySpark 3.5.9, Structured Streaming |
| ML | scikit-learn 1.6.1 (HistGradientBoostingRegressor), pandas, numpy 2.2.6 |
| API | FastAPI + Uvicorn (server-sent events) |
| Frontend | React 19, TypeScript, Vite, Leaflet (react-leaflet), Recharts |
| Dashboard | Streamlit, Plotly, Leaflet street map (no WebGL needed) |
| Map tiles | Esri World Street Map (free, no API key) |

---

## Screenshots

### React frontend

| Live city: map with moving cars, zone prices, alerts | Driver: best nearby zone to move to |
|---|---|
| ![City](docs/images/frontend-city.png) | ![Driver](docs/images/frontend-driver.png) |
| **Rider: fare, ETA, book now or wait** | **Forecast: price now vs. 1 city hour ahead** |
| ![Rider](docs/images/frontend-rider.png) | ![Forecast](docs/images/frontend-forecast.png) |
| **System: Kafka, Spark, simulator and ML health** | |
| ![System](docs/images/frontend-system.png) | |

### Scenarios: the price reacts to the city

| "Rainy evening rush" (heavy rain, 17:30): 8 of 10 zones surge | "Cricket match at Saddar": demand x4, Saddar hits the 2.5x cap |
|---|---|
| ![Rain](docs/images/frontend-city-rain.png) | ![Cricket match](docs/images/frontend-city-cricket-saddar.png) |

### Streamlit dashboard (with the city control panel)

| Live city during rain | Test results inside the dashboard |
|---|---|
| ![Streamlit live city](docs/images/streamlit-live-city-rain.png) | ![Streamlit test results](docs/images/streamlit-test-results.png) |
| **How it works** | **Live city (normal day)** |
| ![How it works](docs/images/streamlit-how-it-works.png) | ![Streamlit normal](docs/images/streamlit-live-city.png) |

---

## Results

All numbers were measured on one laptop VM (4 CPUs, 7.7 GB RAM). Experiments run on separate `test-` Kafka topics. The raw data and graphs are in [`docs/results/`](docs/results).

### Latency under growing load
Event rate raised step by step from **35 to 1,553 events/s (x44)**.

| Events/s | Spark batch avg | Price latency p50 | Price latency p95 |
|---:|---:|---:|---:|
| 35 | 1.6 s | 6.5 s | 6.6 s |
| 223 | 1.5 s | 6.5 s | 6.6 s |
| 794 | 1.2 s | 6.2 s | 6.2 s |
| 1,553 | 1.5 s | 6.4 s | 6.6 s |

Latency stays around **6.5 s at every load**. It is set by the design (2 s grace + 5 s trigger), not by the load. Spark finishes every batch well inside the 5 s trigger.

![Load test](docs/results/load/load_latency.png)

### Correctness with late and duplicate events

| Test | Windows over-counted | Requests correct | Free drivers correct |
|---|---:|---:|---:|
| Clean | 0 | 100% | 100% |
| 20% duplicates | **0** | 100% | 100% |
| 10% late events | 0 | 100% | 100% |
| 25% late events | 0 | 100% | 100% |

- Duplicates never inflate a count, because de-duplication on `event_id` is exact.
- Windows without late events get exactly the right price.
- When 20–30% of a window's events arrive late, the price error grows to about 0.1x. That is the cost of publishing a price ~7 s after the window closes instead of waiting.

![Correctness](docs/results/correctness/correctness.png)

### Broker failure (Kafka stopped and restarted)

| Outage | Events lost | Windows missing | First price after Kafka is back | Notes |
|---|---:|---:|---:|---|
| 49 s | **0** | **0** | 2.2 s | no restart needed |
| 124 s | **0** | **0** | 17.5 s | watchdog restarted the Spark query once. The simulator buffered 756 events and delivered all of them. 79% of outage-window requests were counted; the rest were older than the 60 s watermark (dropped by design). |

![Broker failure](docs/results/broker_failure_120s/broker_failure.png)

### Price stability

| Pricing rule | Up-down flips per zone per city hour | Average jump | Lag behind raw price |
|---|---:|---:|---:|
| Raw ratio (no smoothing) | 0.28 | 0.38x | 0.01x |
| Smoothing α = 0.5 | 0.19 | 0.22x | 0.10x |
| **Smoothing α = 0.5 + dead-band 0.15 (used)** | **0.05** | 0.30x | 0.12x |

Smoothing plus the dead-band gives **5.6x fewer up-down flips** than the raw price. The cost is a small lag (0.12x on average).

![Stability](docs/results/stability/stability.png)

### ML forecast (1 city hour ahead)
Trained on 30 simulated days and tested on unseen days.

| Model | MAE | RMSE | Status (normal/busy/surge) correct |
|---|---:|---:|---:|
| "Price stays the same" | 0.433 | 0.638 | 48% |
| "Trend continues" | 0.467 | 0.708 | 53% |
| **SurgeFlow model** | **0.273** | **0.377** | **58%** |

The model is **37% more accurate** than "price stays the same". Live in the dashboard it scores about 0.30 vs. 0.49. The most important features are requests, demand/supply ratio, zone, free drivers and hour of day.

| Forecast vs. actual | Feature importance |
|---|---|
| ![Forecast vs actual](docs/results/ml/forecast_vs_actual.png) | ![Feature importance](docs/results/ml/feature_importance.png) |

---

## How the price is computed

For every zone and every 60 s window, sliding every 10 s:

```
ratio     = ride requests in window / max(average free drivers, 1)
target    = clip(1 + 0.25 × (ratio − 4), 1.0, 2.5)
smoothed  = previous + 0.5 × (target − previous)
published = round(smoothed, 1), changed only if it moved ≥ 0.15
status    = normal < 1.2 ≤ busy < 1.8 ≤ surge
```

- **Why threshold 4:** a 60 s window holds one whole city hour of demand, and a free driver can serve 2–4 trips per city hour. Simulating whole days gave a normal day 50% normal / 20% busy / 30% surge (mostly rush hours).
- **Free drivers are exact:** drivers send a heartbeat every 5 s, so average free drivers = free heartbeats × 5 s / 60 s.
- **Weather-blind:** the engine never sees the weather, only demand and supply, like real ride-hailing apps.
- **When a window is priced:** once the event-time clock passes the window end plus 2 s of grace. This works the same live and when replaying recorded data.
- **Publishing:** at-least-once. A price can be sent twice after a failure; consumers keep one per (zone, window end).

---

## Getting started

### Requirements
- Ubuntu 22.04 (`scripts/env.sh` also supports macOS with Homebrew)
- Java 11 (Spark 3.5 does **not** work with Java 21)
- Python 3.10
- Node.js 22 (or 20.19+)
- About 4 GB of free RAM

### 1. Install
```bash
# Java 11 and Python venv
sudo apt install -y openjdk-11-jdk python3-venv

# Node.js 22 (Ubuntu's own nodejs package is too old)
curl -fsSL https://deb.nodesource.com/setup_22.x | sudo -E bash -
sudo apt install -y nodejs

# Project
git clone https://github.com/samikhan05/surgeflow.git ~/surgeflow
cd ~/surgeflow
python3 -m venv ~/pyspark-env
source scripts/env.sh                 # sets Java 11, activates ~/pyspark-env
pip install -r requirements.txt
(cd frontend && npm ci)

# Kafka 3.9.1 in KRaft mode, installed into ~/kafka
./scripts/install_kafka.sh
```

### 2. Run everything with one command
```bash
source scripts/env.sh
./scripts/dev.sh
```
This starts Kafka, creates the topics, then starts the Spark engine, the simulator, the ML forecast service, the API and the React frontend. Press **Ctrl+C** to stop everything.

| What | Where |
|---|---|
| React frontend | http://localhost:5173/city |
| API | http://127.0.0.1:8000/api/state |

### 3. Optional: Streamlit dashboard
In a second terminal:
```bash
source scripts/env.sh
streamlit run dashboard/app.py        # http://localhost:8501
```
Its sidebar has the quick scenarios: *Rainy evening rush*, *Shower over F-10 & G-9*, *Cricket match at Saddar*, *Back to normal*.

### Running the parts one by one
```bash
source scripts/env.sh
./scripts/start_kafka.sh
./scripts/create_topics.sh
python simulator/city_simulator.py    # terminal 1
python streaming/surge_engine.py      # terminal 2
python ml/forecast_service.py         # terminal 3
python -m uvicorn api.server:app --port 8000   # terminal 4
(cd frontend && npm run dev)          # terminal 5
./scripts/watch_topic.sh surge-prices # optional: raw prices from Kafka
```

### Useful scripts
| Script | Purpose |
|---|---|
| `scripts/reset_state.sh` | delete Spark checkpoints and outputs (after changing window settings or a bad crash) |
| `scripts/train_model.sh` | generate simulated history and retrain the forecast model |
| `scripts/stop_kafka.sh` | stop the Kafka broker |

**Map in a VM:** the street map needs no WebGL. The optional 3D map in the Streamlit dashboard does. In a VMware VM, enable it in Chrome via `chrome://flags/#ignore-gpu-blocklist`.

---

## Running the tests
```bash
source scripts/env.sh
./scripts/run_tests.sh                       # unit tests (pricing rule, city, advice) – seconds
python tests/test_api.py                     # API tests
./scripts/run_tests.sh load                  # one experiment: load | correctness | broker | stability
./scripts/run_tests.sh all --quick           # all experiments, ~25 min
```
- The experiments use their own `test-` topics, so they don't disturb a running demo.
- The **broker test stops and restarts Kafka** for the whole machine.
- Results are written to `docs/results/`.

---

## Project structure
```
surgeflow/
├── simulator/          city simulator, zones, road distances, demand/supply curves
├── streaming/          Spark Structured Streaming engine + shared pricing rule
├── ml/                 history generator, training, live forecast service, saved model
├── api/                FastAPI bridge for the React frontend (REST + server-sent events)
├── frontend/           React + TypeScript + Vite app (City, Driver, Rider, Forecast, System)
├── dashboard/          Streamlit dashboard (live map, advice, test results, control panel)
├── tests/              unit tests, API tests, experiments (load, correctness, broker, stability)
├── scripts/            install / start / stop / topics / reset / train / test / dev launcher
└── docs/
    ├── results/        experiment and ML results (CSV, JSON, PNG)
    └── images/         screenshots
```

---

## Limitations and future work

**Limitations**
- The data is simulated; no real ride-hailing data was available. The ML model is trained on simulated days and checked live.
- Everything runs on one machine with one Kafka broker. Real fault tolerance would need a multi-broker cluster with replication.
- Prices are published ~7 s after a window closes. Events that arrive later still count in open windows, but cannot change a price already shown.
- `total_drivers` uses approximate distinct counting (±3). It is informational only and not used for pricing.

**Future work**
- A multi-broker Kafka cluster and Spark on a cluster manager (YARN/Kubernetes)
- Replay of a real public trip dataset (for example NYC TLC) next to the simulator
- Weather and event data as model features, and a learned pricing policy
- A mobile app for drivers and riders

---

## Team
- **Muhammad Sami Khan:** simulator, Spark streaming engine, pricing rule, ML forecast, experiments, Streamlit dashboard
- **Aziz Ur Rehman:** React frontend, FastAPI bridge

Big Data (CS323), Air University, Islamabad, 2026.
