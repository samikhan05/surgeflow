"""
SurgeFlow - Real-time Surge Pricing Engine (Spark Structured Streaming)

Flow:
  Kafka (ride-requests + driver-locations)
     -> parse JSON, event time + watermark
     -> drop duplicate events (same event_id)
     -> sliding windows per zone: count ride requests and average free drivers
     -> pricing rule (streaming/pricing.py): demand/supply ratio -> target -> smoothing -> cap -> dead-band
     -> Kafka topic surge-prices  (+ CSV files in output/ for the report)

Reliability:
  - prices that cannot be published (Kafka down) are kept and re-sent when Kafka is back
  - if the Spark query itself fails (e.g. broker unreachable for too long) it is restarted
    automatically from its checkpoint, so no event is counted twice and nothing is skipped

Run (Kafka must be running and the simulator sending events):
  python streaming/surge_engine.py

Offline / replay mode (reads recorded .jsonl files instead of Kafka):
  python streaming/surge_engine.py --source files --input-dir data/replay --sink console
"""

import argparse
import csv
import json
import os
import signal
import sys
import threading
import time

import pyspark
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (BooleanType, DoubleType, LongType, StringType, StructField, StructType)

PROJECT_HOME = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(PROJECT_HOME, "simulator"))
sys.path.insert(0, os.path.join(PROJECT_HOME, "streaming"))
from config import (HEARTBEAT_SEC, KAFKA_BOOTSTRAP, TOPIC_DRIVERS, TOPIC_PRICES,  # noqa: E402
                    TOPIC_REQUESTS, ZONE_NAMES, ZONES)
from pricing import SurgePricer  # noqa: E402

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
    StructField("city_hour", DoubleType()),
    StructField("is_late", BooleanType()),
    StructField("produced_at_ms", LongType()),
])

PRICE_FIELDS = ["zone", "lat", "lon", "window_start_ms", "window_end_ms", "city_hour", "requests",
                "available_drivers", "total_drivers", "ratio", "target_multiplier", "smoothed_multiplier",
                "multiplier", "capped", "status", "published_at_ms", "latency_ms", "freshness_ms"]


# ----------------------------------------------------------------------------------
# Publisher: sends prices to Kafka, keeps them if Kafka is down and retries later
# ----------------------------------------------------------------------------------
class PricePublisher:
    def __init__(self, bootstrap, max_pending=5000):
        self.bootstrap = bootstrap
        self.max_pending = max_pending
        self.pending = []           # prices not yet confirmed by Kafka
        self.producer = None
        self.failures = 0           # publish attempts that failed
        self.sent = 0

    def _connect(self):
        from kafka import KafkaProducer
        self.producer = KafkaProducer(
            bootstrap_servers=self.bootstrap,
            key_serializer=lambda k: k.encode("utf-8"),
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            acks="all", retries=3, linger_ms=5,
            max_block_ms=2000, request_timeout_ms=5000)

    def publish(self, records):
        """At-least-once: a price is removed from 'pending' only after Kafka confirmed it.
        If a retry sends a price twice, consumers simply keep one per (zone, window_end)."""
        self.pending.extend(records)
        if len(self.pending) > self.max_pending:          # Kafka down for a long time: keep the newest
            self.pending = self.pending[-self.max_pending:]
        try:
            if self.producer is None:
                self._connect()
            futures = [self.producer.send(TOPIC_PRICES, key=r["zone"], value=r) for r in self.pending]
            self.producer.flush(timeout=5)
            for fut in futures:
                fut.get(timeout=0)                         # raises if this message failed
            self.sent += len(self.pending)
            self.pending = []
            return True
        except Exception as e:
            self.failures += 1
            print(f"⚠️  Kafka publish failed ({type(e).__name__}) - {len(self.pending)} prices kept for retry")
            return False


# ----------------------------------------------------------------------------------
# Batch handler: called by Spark every trigger with the windows that changed
# ----------------------------------------------------------------------------------
class PriceBatchHandler:
    def __init__(self, args, pricer):
        self.args, self.pricer = args, pricer
        self.windows = {}                 # (zone, window_end_ms) -> latest counts
        self.clock_ms = 0                 # newest event time seen (event-time clock)
        self.last_end_ms = 0              # last window end we already priced
        self.win_ms = args.window_sec * 1000
        self.slide_ms = args.slide_sec * 1000
        os.makedirs(args.output_dir, exist_ok=True)
        self.prices_csv = os.path.join(args.output_dir, "prices.csv")
        self.publisher = PricePublisher(args.bootstrap) if args.sink == "kafka" else None
        self.latest = {}                  # last published record per zone (for the console)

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
                if self.publisher and self.publisher.pending:
                    self.publisher.publish([])
                return
            # live: start from the newest complete window | replay: price the whole recording
            first = ends[0] if self.args.source == "files" else ends[-1]
            self.last_end_ms = first - self.slide_ms

        records = []
        next_end = self.last_end_ms + self.slide_ms
        while next_end <= complete_until:
            records.extend(self._price_window(next_end))
            self.last_end_ms = next_end
            next_end += self.slide_ms

        if records:
            self._publish(records)
            self.pricer.save_state()
            latest = [r for r in records if r["window_end_ms"] == self.last_end_ms]
            busiest = sorted(latest, key=lambda r: -r["multiplier"])[:3]
            print(f"💰 batch {batch_id:4d} | window ends {time.strftime('%H:%M:%S', time.localtime(self.last_end_ms / 1000))} | "
                  f"top: {', '.join(r['zone'] + ' ' + str(r['multiplier']) + 'x' for r in busiest)} | "
                  f"latency {max(r['latency_ms'] for r in latest) / 1000:.1f}s")
        elif self.publisher and self.publisher.pending:
            self.publisher.publish([])     # nothing new, but retry what is waiting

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
            drivers = round(float(r["available_drivers"]), 1) if r else 0.0
            p = self.pricer.price(zone, requests, drivers)
            out.append({
                "zone": zone,
                "lat": ZONES[zone]["lat"], "lon": ZONES[zone]["lon"],
                "window_start_ms": end_ms - self.win_ms,
                "window_end_ms": end_ms,
                "city_hour": r["city_hour"] if r else None,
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
        # 1) Kafka topic surge-prices
        if self.publisher:
            self.publisher.publish(records)
        elif self.args.sink == "console":
            for r in records:
                if r["window_end_ms"] == self.last_end_ms:
                    print(f"   {r['zone']:<12} req={r['requests']:3d} drv={r['available_drivers']:5.1f} "
                          f"ratio={r['ratio']:5.2f} target={r['target_multiplier']:.2f} price={r['multiplier']}x {r['status']}")

        # 2) CSV log for the report / dashboard history
        new_file = not os.path.exists(self.prices_csv)
        with open(self.prices_csv, "a", newline="") as f:
            w = csv.DictWriter(f, fieldnames=PRICE_FIELDS, extrasaction="ignore")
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
    if args.source == "kafka":
        pkg = f"org.apache.spark:spark-sql-kafka-0-10_2.12:{pyspark.__version__}"
        builder = builder.config("spark.jars.packages", pkg)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def read_events(spark, args):
    if args.source == "kafka":
        raw = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", args.bootstrap)
               .option("subscribe", f"{TOPIC_REQUESTS},{TOPIC_DRIVERS}")
               .option("startingOffsets", args.starting_offsets)
               .option("failOnDataLoss", "false")
               .load())
        events = raw.select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e")).select("e.*")
        # protection against devices with a wrong clock: an event "from the future" would move the
        # event-time clock forward and close windows too early
        now_ms = F.unix_millis(F.current_timestamp())
        return events.filter(F.col("event_time_ms") <= now_ms + args.max_future_sec * 1000)
    # replay recorded events from .jsonl files
    return (spark.readStream.schema(EVENT_SCHEMA)
            .option("maxFilesPerTrigger", 1)
            .json(args.input_dir))


def build_query(spark, args, handler):
    events = (read_events(spark, args)
              .filter(F.col("zone").isin(ZONE_NAMES) & F.col("event_time_ms").isNotNull())
              .withColumn("event_time", (F.col("event_time_ms") / 1000).cast("timestamp"))
              .withWatermark("event_time", f"{args.watermark_sec} seconds")       # late data limit
              .dropDuplicatesWithinWatermark(["event_id"]))                       # remove duplicates

    is_request = F.col("event_type") == "ride_request"
    is_driver = F.col("event_type") == "driver_location"
    free_heartbeat = is_driver & (F.col("status") == "available")
    # every online driver reports every HEARTBEAT_SEC seconds, so
    #   average free drivers in the window = free heartbeats * HEARTBEAT_SEC / window length
    hb_to_drivers = HEARTBEAT_SEC / args.window_sec
    counts = (events
              .groupBy(F.window("event_time", f"{args.window_sec} seconds", f"{args.slide_sec} seconds"), "zone")
              .agg(F.sum(F.when(is_request, 1).otherwise(0)).alias("requests"),
                   F.sum(F.when(free_heartbeat, 1).otherwise(0)).alias("free_heartbeats"),
                   F.approx_count_distinct(F.when(is_driver & (F.col("status") != "offline"), F.col("driver_id")),
                                           0.02).alias("total_drivers"),
                   F.max_by("city_hour", "event_time_ms").alias("city_hour"),
                   F.max("event_time_ms").alias("max_event_ms"),
                   F.max("produced_at_ms").alias("last_produced_ms"))
              .select(F.col("window.end").alias("window_end"), "zone", "requests",
                      (F.col("free_heartbeats") * hb_to_drivers).alias("available_drivers"),
                      "total_drivers", "city_hour", "max_event_ms", "last_produced_ms"))

    return (counts.writeStream
            .queryName("surge_pricing")
            .outputMode("update")
            .foreachBatch(handler)
            .trigger(processingTime=f"{args.trigger_sec} seconds")
            .option("checkpointLocation", os.path.join(args.checkpoint_dir, "pricing"))
            .start())


METRIC_FIELDS = ["time", "batch_id", "input_rows_per_sec", "processed_rows_per_sec", "num_input_rows",
                 "batch_duration_ms", "late_rows_dropped", "state_rows", "query_restarts",
                 "prices_pending", "publish_failures"]


def metrics_logger(state, handler, path, stop_event, every=5):
    """Saves Spark's own progress numbers (throughput, batch time, dropped late rows) for the report."""
    new_file = not os.path.exists(path)
    last_batch = None
    with open(path, "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=METRIC_FIELDS)
        if new_file:
            w.writeheader()
        while not stop_event.wait(every):
            query = state.get("query")
            p = query.lastProgress if query else None
            if not p or (p["id"], p["batchId"]) == last_batch:
                continue
            last_batch = (p["id"], p["batchId"])
            ops = p.get("stateOperators", [])
            pub = handler.publisher
            w.writerow({
                "time": p["timestamp"], "batch_id": p["batchId"],
                "input_rows_per_sec": round(p.get("inputRowsPerSecond") or 0, 1),
                "processed_rows_per_sec": round(p.get("processedRowsPerSecond") or 0, 1),
                "num_input_rows": p.get("numInputRows", 0),
                "batch_duration_ms": p.get("durationMs", {}).get("triggerExecution", 0),
                "late_rows_dropped": sum(o.get("numRowsDroppedByWatermark", 0) for o in ops),
                "state_rows": sum(o.get("numRowsTotal", 0) for o in ops),
                "query_restarts": state["restarts"],
                "prices_pending": len(pub.pending) if pub else 0,
                "publish_failures": pub.failures if pub else 0,
            })
            f.flush()


def parse_args():
    defaults = SurgePricer.__init__.__defaults__   # pricing defaults live in streaming/pricing.py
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
    p.add_argument("--max-future-sec", type=int, default=30, help="ignore events with a timestamp this far ahead")
    p.add_argument("--threshold", type=float, default=defaults[0], help="ratio where surge starts")
    p.add_argument("--sensitivity", type=float, default=defaults[1], help="how fast price grows with ratio")
    p.add_argument("--alpha", type=float, default=defaults[2], help="smoothing (1.0 = no smoothing)")
    p.add_argument("--cap", type=float, default=defaults[3], help="fair price cap")
    p.add_argument("--deadband", type=float, default=defaults[4], help="min change before riders see a new price")
    p.add_argument("--checkpoint-dir", default="checkpoints")
    p.add_argument("--output-dir", default="output")
    p.add_argument("--run-seconds", type=int, default=0, help="stop after N seconds (0 = forever)")
    p.add_argument("--restart-delay", type=int, default=10, help="seconds to wait before restarting a failed query")
    p.add_argument("--stall-sec", type=int, default=90, help="restart the query if it makes no progress this long")
    return p.parse_args()


def main():
    args = parse_args()
    os.chdir(PROJECT_HOME)
    os.makedirs(args.checkpoint_dir, exist_ok=True)
    os.makedirs(args.output_dir, exist_ok=True)

    spark = build_spark(args)
    pricer = SurgePricer(args.threshold, args.sensitivity, args.alpha, args.cap, args.deadband,
                         state_file=os.path.join(args.checkpoint_dir, "pricing_state.json"))
    handler = PriceBatchHandler(args, pricer)

    print(f"⚡ SurgeFlow pricing engine running | source={args.source} sink={args.sink} | "
          f"window={args.window_sec}s slide={args.slide_sec}s watermark={args.watermark_sec}s | "
          f"threshold={args.threshold} sensitivity={args.sensitivity} alpha={args.alpha} cap={args.cap}x")
    print("   Press Ctrl+C to stop.\n")

    state = {"query": None, "restarts": 0}
    stop = threading.Event()
    # Ctrl+C / kill only SET a flag; the loop below stops Spark cleanly.
    # (Raising an exception in the middle of a Spark call would look like a crash.)
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    threading.Thread(target=metrics_logger, daemon=True,
                     args=(state, handler, os.path.join(args.output_dir, "engine_metrics.csv"), stop)).start()
    deadline = time.time() + args.run_seconds if args.run_seconds else None
    try:
        while not stop.is_set():
            state["query"] = query = build_query(spark, args, handler)
            started = time.time()
            try:
                while not stop.is_set():
                    if query.awaitTermination(2):
                        stop.set()                      # query ended normally
                        break
                    if deadline and time.time() >= deadline:
                        stop.set()
                        break
                    if is_stalled(query, started, args.stall_sec):
                        raise RuntimeError(f"no progress for {args.stall_sec}s (stuck query)")
            except Exception as e:                     # query crashed or is stuck -> restart from checkpoint
                if stop.is_set():
                    break
                msg = str(e).strip().splitlines()[0][:160] if str(e).strip() else type(e).__name__
                state["restarts"] += 1
                print(f"❌ Streaming query failed: {msg}")
                try:
                    query.stop()                       # free the old query before starting a new one
                except Exception:
                    pass
                wait_for_kafka(args, stop)
                if not stop.is_set():
                    print(f"   🔄 Restarting from checkpoint (restart #{state['restarts']}) - "
                          "no event is lost or counted twice")
    finally:
        print("\nStopping...")
        stop.set()
        try:
            state["query"].stop()
        except Exception:
            pass
        if handler.publisher and handler.publisher.pending:
            handler.publisher.publish([])
        try:
            spark.stop()
        except Exception:
            pass
        print("✅ Engine stopped. Prices saved in output/prices.csv, metrics in output/engine_metrics.csv")


def is_stalled(query, started, stall_sec):
    """Spark reports progress at least every ~10 s, even without data. Silence for a long time = stuck."""
    p = query.lastProgress
    if p is None:
        return time.time() - started > stall_sec * 2         # first batch may take longer
    last = pd_timestamp(p["timestamp"])
    return time.time() - max(last, started) > stall_sec


def pd_timestamp(iso):
    from datetime import datetime
    return datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()


def wait_for_kafka(args, stop, every=5):
    """Before restarting, wait until the broker answers again (restarting into a dead broker gets stuck)."""
    if args.source != "kafka":
        time.sleep(args.restart_delay)
        return
    import socket
    host, port = args.bootstrap.split(",")[0].rsplit(":", 1)
    waited = 0
    while not stop.is_set():
        try:
            with socket.create_connection((host, int(port)), timeout=3):
                pass
            if waited:
                print(f"   ✅ Kafka is reachable again (waited {waited}s)")
            time.sleep(args.restart_delay)              # give the broker a moment to finish starting
            return
        except OSError:
            if waited % 30 == 0:
                print(f"   ⏳ Kafka not reachable - waiting... ({waited}s)")
            time.sleep(every)
            waited += every


if __name__ == "__main__":
    main()
