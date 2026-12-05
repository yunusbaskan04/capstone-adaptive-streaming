"""Replay generator: sends prepared records to Kafka following a seeded schedule.

Each message carries event_id and replay_ts_ms (T1). Run as a separate process
so pacing is not disturbed by the Spark driver:
    python -m capstone.replay --workload bursty --seed 101 --manifest /work/runs/x/manifest.json
"""
from __future__ import annotations

import argparse
import json
import os
import time
from pathlib import Path

from confluent_kafka import Producer

from capstone.config import load_config
from capstone.data import iter_rows, prepare
from capstone.narrate import say, set_file
from capstone.workloads import send_schedule


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--workload", required=True)
    ap.add_argument("--seed", type=int, required=True)
    ap.add_argument("--manifest", required=True)
    ap.add_argument("--capacity", type=float, help="override R (used by capacity search)")
    ap.add_argument("--records", type=int, required=True,
                    help="record count; run_experiment derives it from run_seconds and the seeded schedule")
    a = ap.parse_args()

    cfg = load_config()
    # Write to a sibling file: two processes appending to one file can interleave a line (seen on the
    # Windows bind mount). make_timeline merges events*.jsonl by timestamp.
    if os.environ.get("CAPSTONE_EVENTS", "").endswith("events.jsonl"):
        set_file(os.environ["CAPSTONE_EVENTS"].replace("events.jsonl", "events.replay.jsonl"))
    n = a.records
    path = prepare(cfg["paths"]["data_dir"], cfg["dataset"]["months"], cfg["dataset"]["prepared_rows"])
    if n > cfg["dataset"]["prepared_rows"]:
        raise SystemExit(f"run needs {n:,} records but only {cfg['dataset']['prepared_rows']:,} are prepared")
    rows = iter_rows(path, n)
    w = cfg["workloads"]
    steady = {k: float(v) for k, v in w.items() if k != "bursty"}
    sched = send_schedule(a.workload, n, a.capacity or cfg["capacity_rps"], a.seed, w["bursty"], steady)

    p = Producer({"bootstrap.servers": cfg["kafka"]["bootstrap"], "linger.ms": 5, "acks": "all",
                  "enable.idempotence": True, "queue.buffering.max.messages": 1_000_000})
    topic = cfg["kafka"]["topic"]
    dur = sched[-1] if len(sched) else 0
    say("replay", f"start: {n:,} records, workload={a.workload}, seed={a.seed}, planned duration {dur:.0f}s "
                  f"(avg {n / max(dur, 1e-9):,.0f} rec/s) -> topic '{topic}'", event="replay_start", n=n, planned_s=dur)
    start = time.time()
    step = max(1, n // 10)
    for i, r in enumerate(rows):
        if i and i % step == 0:
            el = time.time() - start
            say("replay", f"sent {i:,}/{n:,} ({i * 100 // n}%) - last event_id {i - 1}, {i / el:,.0f} rec/s so far",
                event="replay_progress", sent=i)
        wait = start + sched[i] - time.time()
        if wait > 0.002:
            time.sleep(wait)
        r["tpep_pickup_datetime"] = str(r["tpep_pickup_datetime"])
        r["replay_ts_ms"] = int(time.time() * 1000)
        while True:
            try:
                p.produce(topic, json.dumps(r).encode())
                break
            except BufferError:
                p.poll(0.05)
        if i % 1000 == 0:
            p.poll(0)
    p.flush(60)
    say("replay", f"done: all {n:,} records are in Kafka after {time.time() - start:.1f}s", event="replay_done")
    Path(a.manifest).write_text(json.dumps({"n": n, "workload": a.workload, "seed": a.seed,
                                            "started_ms": int(start * 1000), "finished_ms": int(time.time() * 1000)}))


if __name__ == "__main__":
    main()
