"""End-to-end pipeline check without the NYC dataset (needs Kafka + Spark).

    docker compose run --rm --service-ports runner python tests/integration_pipeline.py --trigger 1

Sends synthetic records at a fixed rate, runs the real controller + BatchSink,
then checks correctness and record-level latency, and prints per-batch cost.
"""
from __future__ import annotations

import argparse
import json
import shutil
import statistics
import sys
import threading
import time
from pathlib import Path

from confluent_kafka import Producer

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from run_experiment import id_check, latency_stats, reset_topic  # noqa: E402

from capstone.config import load_config  # noqa: E402
from capstone.controller import run_strategy  # noqa: E402
from capstone.narrate import say, set_file  # noqa: E402
from capstone.streaming import spark_session  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--trigger", type=float, default=1)
    ap.add_argument("--records", type=int, default=3000)
    ap.add_argument("--rate", type=float, default=300)
    a = ap.parse_args()
    cfg = load_config()
    run_dir = Path(cfg["paths"]["runs_dir"]) / "integration"
    shutil.rmtree(run_dir, ignore_errors=True)
    run_dir.mkdir(parents=True)
    log_dir = Path(cfg["paths"]["logs_dir"]) / "integration"
    log_dir.mkdir(parents=True, exist_ok=True)
    (log_dir / "events.jsonl").unlink(missing_ok=True)
    set_file(log_dir / "events.jsonl", time.time())

    reset_topic(cfg)
    spark = spark_session(cfg)
    done = threading.Event()

    def produce():
        p = Producer({"bootstrap.servers": cfg["kafka"]["bootstrap"], "linger.ms": 5})
        start = time.time()
        for i in range(a.records):
            wait = start + i / a.rate - time.time()
            if wait > 0:
                time.sleep(wait)
            p.produce(cfg["kafka"]["topic"], json.dumps({
                "event_id": i, "replay_ts_ms": int(time.time() * 1000), "tpep_pickup_datetime": "2024-01-01 08:00:00",
                "PULocationID": i % 260, "DOLocationID": 1, "trip_distance": 2.0, "fare_amount": 10.0, "total_amount": 12.5}).encode())
            p.poll(0)
        p.flush()
        say("replay", f"synthetic producer done: {a.records} records at {a.rate:g} rec/s")
        done.set()

    threading.Thread(target=produce, daemon=True).start()
    res = run_strategy(spark, cfg, {"type": "fixed", "trigger_s": a.trigger}, str(run_dir), a.records, done.is_set, 600)
    ids = id_check(spark, str(run_dir / "output"), a.records)
    lat = latency_stats(spark, str(run_dir / "output"), res["commit_ms"], 0)
    commits = sorted(res["commit_ms"].values())
    gaps = [(b - c) / 1000 for c, b in zip(commits, commits[1:])]
    print("\n=== integration result ===")
    print(f"missing={ids.missing} duplicates={ids.duplicates} -> {'OK' if ids.ok else 'PROBLEM'}")
    print(f"record latency p50={lat['p50_ms']:.0f}ms p95={lat['p95_ms']:.0f}ms over {lat['latency_records']} records")
    print(f"batches with data: {len(commits)}; time between commits: median {statistics.median(gaps) if gaps else 0:.2f}s (trigger {a.trigger:g}s)")
    print("\nper-batch phases from query progress (ms):")
    for p in res.get("progress", []):
        d = p.get("durationMs", {})
        print(f"  batch {p.get('batchId'):>3} rows={p.get('numInputRows'):>6}  " + "  ".join(f"{k}={v}" for k, v in sorted(d.items())))
    spark.stop()


if __name__ == "__main__":
    main()
