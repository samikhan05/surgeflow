"""
SurgeFlow - Real-time Surge Pricing Engine (Spark Structured Streaming)

Flow:
  Kafka (ride-requests + driver-locations)
     -> parse JSON, event time + watermark
     -> drop duplicate events (same event_id)
     -> sliding windows per zone: count ride requests and distinct available drivers
     -> pricing rule: demand/supply ratio -> target multiplier -> smoothing -> fair price cap
     -> Kafka topic surge-prices  (+ CSV files in output/ for the report)

Run (Kafka must be running and the simulator sending events):
  python streaming/surge_engine.py

Offline / replay mode (reads recorded .jsonl files instead of Kafka):
  python streaming/surge_engine.py --source files --input-dir data/replay --sink console
"""

import argparse
import csv
import json
import os
import sys
import threading
import time

import pyspark
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (BooleanType, DoubleType, LongType, StringType, StructField, StructType)

PROJECT_HOME = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(PROJECT_HOME, "simulator"))
from config import KAFKA_BOOTSTRAP, TOPIC_DRIVERS, TOPIC_PRICES, TOPIC_REQUESTS, ZONE_NAMES, ZONES  # noqa: E402

EVENT_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("event_type", StringType()),
    StructField("rider_id", StringType()),
    StructField("driver_id", StringType()),
    StructField("zone", StringType()),
    StructField("status", StringType()),
    StructField("lat", DoubleType()),
    StructField("lon", DoubleType()),
    StructField("event_time_ms", LongType()),
    StructField("is_late", BooleanType()),
    StructField("produced_at_ms", LongType()),
])


# ----------------------------------------------------------------------------------
# Pricing rule (plain Python so it is easy to read, test and explain)
# ----------------------------------------------------------------------------------
class SurgePricer:
    """
    ratio  = ride requests in window / available drivers in window
    target = 1 + sensitivity * (ratio - threshold)        (never below 1.0x)
    price  = previous + alpha * (target - previous)       (smoothing -> stable prices)
    price  = min(price, cap)                              (fair price cap)
    """

    def __init__(self, threshold=1.0, sensitivity=0.5, alpha=0.5, cap=2.5, state_file=None):
        self.threshold, self.sensitivity, self.alpha, self.cap = threshold, sensitivity, alpha, cap
        self.state_file = state_file
        self.current = {z: 1.0 for z in ZONE_NAMES}
        self._load_state()

    def _load_state(self):
        if self.state_file and os.path.exists(self.state_file):
            with open(self.state_file) as f:
                saved = json.load(f)
            self.current.update({z: float(v) for z, v in saved.items() if z in self.current})
            print(f"♻️  Restored last prices from {self.state_file}")

    def save_state(self):
        if self.state_file:
            tmp = self.state_file + ".tmp"
            with open(tmp, "w") as f:
                json.dump(self.current, f)
            os.replace(tmp, self.state_file)

    def price(self, zone, requests, drivers):
        ratio = requests / max(drivers, 1) if (requests or drivers) else 0.0
        target_raw = max(1.0, 1.0 + self.sensitivity * (ratio - self.threshold))
        target = min(target_raw, self.cap)
        smoothed = self.current.get(zone, 1.0) + self.alpha * (target - self.current.get(zone, 1.0))
        smoothed = min(max(smoothed, 1.0), self.cap)
        self.current[zone] = smoothed
        multiplier = round(smoothed, 1)
        status = "normal" if multiplier < 1.2 else ("busy" if multiplier < 1.8 else "surge")
        return {
            "ratio": round(ratio, 3),
            "target_multiplier": round(target, 2),       # price without smoothing (for stability analysis)
            "multiplier": multiplier,                     # price shown to riders
            "capped": target_raw > self.cap,
            "status": status,
        }


# ----------------------------------------------------------------------------------
# Batch handler: called by Spark every trigger with the windows that changed
# ----------------------------------------------------------------------------------
class PriceBatchHandler:
    def __init__(self, spark, args, pricer):
        self.spark, self.args, self.pricer = spark, args, pricer
        self.windows = {}                 # (zone, window_end_ms) -> latest counts
        self.clock_ms = 0                 # newest event time seen (event-time clock)
        self.last_end_ms = 0              # last window end we already priced
        self.win_ms = args.window_sec * 1000
        self.slide_ms = args.slide_sec * 1000
        os.makedirs(args.output_dir, exist_ok=True)
        self.prices_csv = os.path.join(args.output_dir, "prices.csv")
        self._kafka_ok = True

    def __call__(self, batch_df, batch_id):
        rows = batch_df.collect()         # at most (zones x open windows) rows -> small
        for r in rows:
            key = (r["zone"], int(r["window_end"].timestamp() * 1000))
            self.windows[key] = r
            if r["max_event_ms"] and r["max_event_ms"] > self.clock_ms:
                self.clock_ms = r["max_event_ms"]

        # A window is "complete" when the event clock has passed its end (+ small grace period)
        complete_until = self.clock_ms - self.args.grace_sec * 1000
        if self.last_end_ms == 0:
            ends = sorted({e for (_, e) in self.windows if e <= complete_until})
            if not ends:
                return
            self.last_end_ms = ends[-1] - self.slide_ms     # start from the newest complete window

        records = []
        next_end = self.last_end_ms + self.slide_ms
        while next_end <= complete_until:
            records.extend(self._price_window(next_end))
            self.last_end_ms = next_end
            next_end += self.slide_ms

        if records:
            self._publish(records)
            self.pricer.save_state()
            latest = {r["zone"]: r["multiplier"] for r in records if r["window_end_ms"] == self.last_end_ms}
            busiest = sorted(latest.items(), key=lambda kv: -kv[1])[:3]
            lat = [r["latency_ms"] for r in records if r["window_end_ms"] == self.last_end_ms]
            print(f"💰 batch {batch_id:4d} | window ends {time.strftime('%H:%M:%S', time.localtime(self.last_end_ms / 1000))} | "
                  f"top: {', '.join(f'{z} {m}x' for z, m in busiest)} | latency {max(lat) / 1000:.1f}s")

        # forget old windows
        horizon = self.last_end_ms - 10 * self.win_ms
        for key in [k for k in self.windows if k[1] < horizon]:
            del self.windows[key]

    def _price_window(self, end_ms):
        now_ms = int(time.time() * 1000)
        out = []
        for zone in ZONE_NAMES:
            r = self.windows.get((zone, end_ms))
            requests = int(r["requests"]) if r else 0
            drivers = int(r["available_drivers"]) if r else 0
            p = self.pricer.price(zone, requests, drivers)
            out.append({
                "zone": zone,
                "lat": ZONES[zone]["lat"], "lon": ZONES[zone]["lon"],
                "window_start_ms": end_ms - self.win_ms,
                "window_end_ms": end_ms,
                "requests": requests,
                "available_drivers": drivers,
                "total_drivers": int(r["total_drivers"]) if r else 0,
                **p,
                "published_at_ms": now_ms,
                "latency_ms": now_ms - end_ms,                       # window closed -> price published
                "freshness_ms": now_ms - int(r["last_produced_ms"]) if r and r["last_produced_ms"] else None,
            })
        return out

    def _publish(self, records):
        # 1) Kafka topic surge-prices (written by Spark)
        if self.args.sink == "kafka" and self._kafka_ok:
            payload = [(r["zone"], json.dumps(r)) for r in records]
            try:
                (self.spark.createDataFrame(payload, "key string, value string")
                 .write.format("kafka")
                 .option("kafka.bootstrap.servers", self.args.bootstrap)
                 .option("topic", TOPIC_PRICES)
                 .save())
            except Exception as e:     # keep the engine alive if Kafka is down for a moment
                print(f"⚠️  could not publish to Kafka: {type(e).__name__}")
        elif self.args.sink == "console":
            for r in records:
                if r["window_end_ms"] == self.last_end_ms:
                    print(f"   {r['zone']:<12} req={r['requests']:3d} drv={r['available_drivers']:3d} "
                          f"ratio={r['ratio']:5.2f} target={r['target_multiplier']:.2f} price={r['multiplier']}x {r['status']}")

        # 2) CSV log for the report / dashboard history
        new_file = not os.path.exists(self.prices_csv)
        with open(self.prices_csv, "a", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(records[0].keys()))
            if new_file:
                w.writeheader()
            w.writerows(records)


# ----------------------------------------------------------------------------------
# Spark pipeline
# ----------------------------------------------------------------------------------
def build_spark(args):
    builder = (SparkSession.builder.appName("SurgeFlow-PricingEngine")
               .master(args.master)
               .config("spark.sql.shuffle.partitions", "4")
               .config("spark.sql.session.timeZone", "Asia/Karachi")
               .config("spark.ui.showConsoleProgress", "false"))
    if args.source == "kafka" or args.sink == "kafka":
        pkg = f"org.apache.spark:spark-sql-kafka-0-10_2.12:{pyspark.__version__}"
        builder = builder.config("spark.jars.packages", pkg)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_events(spark, args):
    if args.source == "kafka":
        raw = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", args.bootstrap)
               .option("subscribe", f"{TOPIC_REQUESTS},{TOPIC_DRIVERS}")
               .option("startingOffsets", args.starting_offsets)
               .option("failOnDataLoss", "false")
               .load())
        return raw.select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e")).select("e.*")
    # replay recorded events from .jsonl files
    return (spark.readStream.schema(EVENT_SCHEMA)
            .option("maxFilesPerTrigger", 1)
            .json(args.input_dir))


def build_query(spark, args, handler):
    events = (read_events(spark, args)
              .filter(F.col("zone").isNotNull() & F.col("event_time_ms").isNotNull())
              .withColumn("event_time", (F.col("event_time_ms") / 1000).cast("timestamp"))
              .withWatermark("event_time", f"{args.watermark_sec} seconds")       # late data limit
              .dropDuplicatesWithinWatermark(["event_id"]))                       # remove duplicates

    is_request = F.col("event_type") == "ride_request"
    is_driver = F.col("event_type") == "driver_location"
    counts = (events
              .groupBy(F.window("event_time", f"{args.window_sec} seconds", f"{args.slide_sec} seconds"), "zone")
              .agg(F.sum(F.when(is_request, 1).otherwise(0)).alias("requests"),
                   F.approx_count_distinct(F.when(is_driver & (F.col("status") == "available"),
                                                  F.col("driver_id"))).alias("available_drivers"),
                   F.approx_count_distinct(F.when(is_driver, F.col("driver_id"))).alias("total_drivers"),
                   F.max("event_time_ms").alias("max_event_ms"),
                   F.max("produced_at_ms").alias("last_produced_ms"))
              .select(F.col("window.end").alias("window_end"), "zone", "requests", "available_drivers",
                      "total_drivers", "max_event_ms", "last_produced_ms"))

    return (counts.writeStream
            .outputMode("update")
            .foreachBatch(handler)
            .trigger(processingTime=f"{args.trigger_sec} seconds")
            .option("checkpointLocation", os.path.join(args.checkpoint_dir, "pricing"))
            .start())


def metrics_logger(query, path, stop_event, every=5):
    """Saves Spark's own progress numbers (throughput, batch time, dropped late rows) for the report."""
    fields = ["time", "batch_id", "input_rows_per_sec", "processed_rows_per_sec", "num_input_rows",
              "batch_duration_ms", "late_rows_dropped", "state_rows"]
    new_file = not os.path.exists(path)
    last_batch = -1
    with open(path, "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        if new_file:
            w.writeheader()
        while not stop_event.wait(every):
            p = query.lastProgress
            if not p or p["batchId"] == last_batch:
                continue
            last_batch = p["batchId"]
            ops = p.get("stateOperators", [])
            w.writerow({
                "time": p["timestamp"], "batch_id": p["batchId"],
                "input_rows_per_sec": round(p.get("inputRowsPerSecond") or 0, 1),
                "processed_rows_per_sec": round(p.get("processedRowsPerSecond") or 0, 1),
                "num_input_rows": p.get("numInputRows", 0),
                "batch_duration_ms": p.get("durationMs", {}).get("triggerExecution", 0),
                "late_rows_dropped": sum(o.get("numRowsDroppedByWatermark", 0) for o in ops),
                "state_rows": sum(o.get("numRowsTotal", 0) for o in ops),
            })
            f.flush()


def parse_args():
    p = argparse.ArgumentParser(description="SurgeFlow pricing engine")
    p.add_argument("--source", choices=["kafka", "files"], default="kafka")
    p.add_argument("--sink", choices=["kafka", "console", "none"], default="kafka")
    p.add_argument("--bootstrap", default=KAFKA_BOOTSTRAP)
    p.add_argument("--starting-offsets", default="latest", help="latest or earliest")
    p.add_argument("--input-dir", default="data/replay", help="folder with .jsonl files (--source files)")
    p.add_argument("--master", default="local[*]")
    p.add_argument("--window-sec", type=int, default=60, help="sliding window length")
    p.add_argument("--slide-sec", type=int, default=10, help="how often a new window starts")
    p.add_argument("--watermark-sec", type=int, default=60, help="how late an event may arrive")
    p.add_argument("--grace-sec", type=int, default=2, help="wait after a window ends before pricing it")
    p.add_argument("--trigger-sec", type=int, default=5, help="micro-batch interval")
    p.add_argument("--threshold", type=float, default=1.0, help="ratio where surge starts")
    p.add_argument("--sensitivity", type=float, default=0.5, help="how fast price grows with ratio")
    p.add_argument("--alpha", type=float, default=0.5, help="smoothing (1.0 = no smoothing)")
    p.add_argument("--cap", type=float, default=2.5, help="fair price cap")
    p.add_argument("--checkpoint-dir", default="checkpoints")
    p.add_argument("--output-dir", default="output")
    p.add_argument("--run-seconds", type=int, default=0, help="stop after N seconds (0 = forever)")
    return p.parse_args()


def main():
    args = parse_args()
    os.chdir(PROJECT_HOME)
    os.makedirs(args.checkpoint_dir, exist_ok=True)
    os.makedirs(args.output_dir, exist_ok=True)

    spark = build_spark(args)
    pricer = SurgePricer(args.threshold, args.sensitivity, args.alpha, args.cap,
                         state_file=os.path.join(args.checkpoint_dir, "pricing_state.json"))
    handler = PriceBatchHandler(spark, args, pricer)
    query = build_query(spark, args, handler)

    print(f"⚡ SurgeFlow pricing engine running | source={args.source} sink={args.sink} | "
          f"window={args.window_sec}s slide={args.slide_sec}s watermark={args.watermark_sec}s | cap={args.cap}x")
    print("   Press Ctrl+C to stop.\n")

    stop = threading.Event()
    t = threading.Thread(target=metrics_logger,
                         args=(query, os.path.join(args.output_dir, "engine_metrics.csv"), stop), daemon=True)
    t.start()
    try:
        if args.run_seconds:
            query.awaitTermination(args.run_seconds)
        else:
            query.awaitTermination()
    except KeyboardInterrupt:
        print("\nStopping...")
    finally:
        stop.set()
        query.stop()
        spark.stop()
        print("✅ Engine stopped. Prices saved in output/prices.csv, metrics in output/engine_metrics.csv")


if __name__ == "__main__":
    main()