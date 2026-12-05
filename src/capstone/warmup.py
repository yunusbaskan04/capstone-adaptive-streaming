"""JVM warm-up before a measured run.

Lab 3 showed that warm-up belongs to the JVM, not to the query: batch time fell
from ~2.5 s to ~1.2 s over the first ~90 s, and restarting a query on a warm JVM
did not repeat it. So instead of discarding the first minutes of every run, a
throwaway query exercises the same code path (Kafka source -> transform ->
Delta sink) for `seconds`, then the measured run starts on a warm JVM.
"""
from __future__ import annotations

import json
import shutil
import threading
import time

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from capstone.narrate import say
from capstone.streaming import BatchSink, start_query

TOPIC = "warmup"


def _recreate(bootstrap: str) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    if TOPIC in admin.list_topics(timeout=10).topics:
        for f in admin.delete_topics([TOPIC]).values():
            f.result()
        while TOPIC in admin.list_topics(timeout=10).topics:
            time.sleep(0.3)
        time.sleep(1)
    for f in admin.create_topics([NewTopic(TOPIC, 1, 1)]).values():
        f.result()


def warm_up(spark, cfg: dict, work_dir: str, seconds: float, rate: float = 500, trigger_s: float = 2) -> None:
    if seconds <= 0:
        return
    boot = cfg["kafka"]["bootstrap"]
    _recreate(boot)
    stop = threading.Event()

    def produce():
        p = Producer({"bootstrap.servers": boot, "linger.ms": 5})
        t0, i = time.time(), 0
        while not stop.is_set():
            wait = t0 + i / rate - time.time()
            if wait > 0:
                time.sleep(wait)
            p.produce(TOPIC, json.dumps({
                "event_id": i, "replay_ts_ms": int(time.time() * 1000), "tpep_pickup_datetime": "2024-01-01 08:00:00",
                "PULocationID": i % 260, "DOLocationID": 1, "trip_distance": 2.0, "fare_amount": 10.0,
                "total_amount": 12.5}).encode())
            p.poll(0)
            i += 1
        p.flush()

    say("run", f"warm-up: {seconds:.0f}s throwaway query ({rate:g} rec/s, trigger {trigger_s:g}s) so the measured run "
               "starts on a warm JVM", event="warmup_start", seconds=seconds)
    th = threading.Thread(target=produce, daemon=True)
    th.start()
    wcfg = {**cfg, "kafka": {**cfg["kafka"], "topic": TOPIC}}
    sink = BatchSink(f"{work_dir}/warmup_output", app_id="warmup")
    q = start_query(spark, wcfg, trigger_s, f"{work_dir}/warmup_checkpoint", sink)
    time.sleep(seconds)
    q.stop()
    stop.set()
    th.join(timeout=10)
    durs = [e["dur_s"] for e in sink.snapshot() if e["commit_ms"]]
    if durs:
        say("run", f"warm-up done: {len(durs)} batches, first {durs[0]:.2f}s -> last {durs[-1]:.2f}s", event="warmup_done",
            first_s=durs[0], last_s=durs[-1])
    for sub in ("warmup_output", "warmup_checkpoint"):
        shutil.rmtree(f"{work_dir}/{sub}", ignore_errors=True)
