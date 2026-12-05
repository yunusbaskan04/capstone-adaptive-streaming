"""Slow-motion labs: tiny data, pauses, and a look under the hood.

    docker compose run --rm --service-ports runner python scripts/lab.py lab0
    docker compose run --rm --service-ports runner python scripts/lab.py lab1
    docker compose run --rm --service-ports runner python scripts/lab.py lab2

lab0  Kafka alone: topic, partitions, keys, offsets, consumer groups
lab1  Spark reads Kafka: micro-batches, trigger, checkpoint files, restart
lab2  Delta Lake: transaction log, idempotent writes, history, time travel
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import threading
import time
from pathlib import Path

from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from capstone.config import load_config
from capstone.narrate import say

CFG = load_config()
BOOT = CFG["kafka"]["bootstrap"]
LAB_DIR = Path(CFG["paths"]["runs_dir"]) / "lab"
NO_PAUSE = False
ZONES = [(132, "JFK Airport"), (138, "LaGuardia Airport"), (161, "Midtown Center"), (230, "Times Sq"), (236, "Upper East Side N")]


def pause(what: str) -> None:
    print("\n" + "-" * 78, flush=True)
    say("lab", f">>> PAUSE - {what}")
    if NO_PAUSE:
        time.sleep(1)
    else:
        input(">>> press Enter to continue (the stream keeps running meanwhile)... ")
    print("-" * 78 + "\n", flush=True)


def header(title: str) -> None:
    print("\n" + "=" * 78 + f"\n  {title}\n" + "=" * 78, flush=True)


def recreate(topic: str, partitions: int) -> None:
    admin = AdminClient({"bootstrap.servers": BOOT})
    if topic in admin.list_topics(timeout=10).topics:
        for f in admin.delete_topics([topic]).values():
            f.result()
        while topic in admin.list_topics(timeout=10).topics:
            time.sleep(0.3)
        time.sleep(1)
    for f in admin.create_topics([NewTopic(topic, partitions, 1)]).values():
        f.result()
    say("kafka", f"topic '{topic}' created with {partitions} partition(s)")


def show_file(path: Path, limit: int = 1200) -> None:
    text = path.read_text(errors="replace")
    print(f"\n---- {path} ({len(text)} bytes) ----\n{text[:limit]}{' ...' if len(text) > limit else ''}\n----", flush=True)


def tree(root: Path) -> None:
    print(f"\n{root}/", flush=True)
    for p in sorted(root.rglob("*")):
        if ".crc" in p.name:
            continue
        print("   " + "  " * (len(p.relative_to(root).parts) - 1) + p.name + ("/" if p.is_dir() else ""), flush=True)


# --------------------------------------------------------------------------- lab0
def lab0() -> None:
    header("LAB 0 - Kafka alone: an ordered, durable log")
    topic = "lab-trips"
    say("lab", "Kafka stores messages in TOPICS. A topic is split into PARTITIONS; each partition is an "
               "append-only log where every message gets the next OFFSET (0, 1, 2, ...).")
    recreate(topic, 3)
    admin = AdminClient({"bootstrap.servers": BOOT})
    try:   # start clean: forget offsets a previous lab0 run committed
        for f in admin.delete_consumer_groups(["lab-reader"]).values():
            f.result()
    except Exception:
        pass
    pause("open Kafka UI (http://localhost:8080) -> Topics -> lab-trips: 3 partitions, 0 messages")

    say("lab", "Now 12 taxi trips are produced. The KEY is the pickup zone; Kafka hashes the key to choose the "
               "partition, so the same zone always lands in the same partition (order is kept per key).")
    p = Producer({"bootstrap.servers": BOOT})

    def delivered(err, msg):
        if err:
            say("kafka", f"delivery failed: {err}")
        else:
            say("kafka", f"stored key={msg.key().decode():>3} -> partition {msg.partition()} offset {msg.offset()}")

    for i in range(12):
        zid, name = ZONES[i % len(ZONES)]
        p.produce(topic, key=str(zid), value=json.dumps({"event_id": i, "PULocationID": zid, "zone": name, "fare": 10 + i}),
                  on_delivery=delivered)
        p.poll(0)
        time.sleep(0.4)
    p.flush()
    pause("in Kafka UI open Messages: check that each key always sits in the same partition and offsets restart per partition")

    say("lab", "A CONSUMER reads from Kafka. Consumers in a GROUP remember how far they read by committing offsets "
               "back to Kafka. Reading does NOT delete messages - the log stays.")
    c = Consumer({"bootstrap.servers": BOOT, "group.id": "lab-reader", "auto.offset.reset": "earliest", "enable.auto.commit": False})
    c.subscribe([topic])
    got = _drain(c, 12)
    c.commit(asynchronous=False)
    say("kafka", f"group 'lab-reader' read {got} messages and committed its offsets")
    pause("Kafka UI -> Consumers -> lab-reader: lag is 0 on every partition")

    say("lab", "Produce 3 more messages. The same group continues from its committed offsets, so it only sees the NEW ones. "
               "LAG = latest offset - committed offset = how far the consumer is behind (our 'backlog').")
    for i in range(12, 15):
        zid, name = ZONES[i % len(ZONES)]
        p.produce(topic, key=str(zid), value=json.dumps({"event_id": i, "PULocationID": zid, "zone": name}), on_delivery=delivered)
    p.flush()
    pause("Kafka UI -> Consumers -> lab-reader: lag is now 3 in total (before reading)")
    got = _drain(c, 3)
    c.commit(asynchronous=False)
    c.close()
    say("kafka", f"group read only {got} new messages")
    say("lab", "Key idea for the project: Spark Structured Streaming does NOT rely on consumer-group commits. It stores "
               "the offsets it has processed in its own CHECKPOINT folder. That is lab1.")


def _drain(c: Consumer, expected: int, timeout: float = 15) -> int:
    n, end = 0, time.time() + timeout
    while n < expected and time.time() < end:
        m = c.poll(1.0)
        if m is None or m.error():
            continue
        n += 1
        say("kafka", f"read partition {m.partition()} offset {m.offset()} key={m.key().decode()} value={m.value().decode()[:60]}")
    return n


# --------------------------------------------------------------------------- lab1
def _producer_thread(topic: str, stop: threading.Event, start_id: int, every_s: float) -> threading.Thread:
    def run():
        p = Producer({"bootstrap.servers": BOOT})
        i = start_id
        while not stop.is_set():
            zid, name = ZONES[i % len(ZONES)]
            rec = {"event_id": i, "replay_ts_ms": int(time.time() * 1000), "tpep_pickup_datetime": "2024-01-01 08:00:00",
                   "PULocationID": zid, "DOLocationID": 1, "trip_distance": 2.5, "fare_amount": 12.0, "total_amount": 15.0}
            p.produce(topic, json.dumps(rec).encode())
            p.poll(0)
            if i % 10 == 0:   # one line per 10 records keeps pauses readable
                say("replay", f"sent event_id {i} (and the next 9 over ~{every_s * 10:.0f}s)")
            i += 1
            stop.wait(every_s)
        p.flush()
    t = threading.Thread(target=run, daemon=True)
    t.start()
    return t


def _wait_idle(q, timeout: float = 60) -> None:
    """Wait until the query has read everything in Kafka (no data available, not mid-batch)."""
    end = time.time() + timeout
    time.sleep(2)
    while time.time() < end:
        st = q.status
        if not st["isDataAvailable"] and not st["isTriggerActive"]:
            return
        time.sleep(0.5)


def lab1() -> None:
    from pyspark.sql import functions as F

    from capstone.streaming import SCHEMA, spark_session, transform

    header("LAB 1 - Spark Structured Streaming: micro-batches, trigger, checkpoint")
    topic = "lab-stream"
    shutil.rmtree(LAB_DIR, ignore_errors=True)
    LAB_DIR.mkdir(parents=True)
    ckpt, out = LAB_DIR / "checkpoint", LAB_DIR / "output"
    recreate(topic, 1)
    say("lab", "Starting Spark. The first start downloads the Kafka and Delta connector jars (cached afterwards).")
    spark = spark_session(CFG)
    spark.sparkContext.setLogLevel("ERROR")
    say("spark", "SparkSession ready. Spark UI: http://localhost:4040")

    def sink(df, batch_id):
        df = df.persist()
        rows = df.select("event_id").orderBy("event_id").collect()
        ids = [r[0] for r in rows]
        df.write.format("delta").mode("append").option("txnAppId", "lab1").option("txnVersion", batch_id).save(str(out))
        say("spark", f"micro-batch {batch_id}: {len(ids)} records {ids if len(ids) <= 25 else str(ids[:25]) + '...'} -> written to Delta")
        df.unpersist()

    def start(trigger):
        raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", BOOT).option("subscribe", topic)
               .option("startingOffsets", "earliest").load())
        parsed = raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("r")).select("r.*")
        return (transform(parsed).writeStream.foreachBatch(sink).option("checkpointLocation", str(ckpt))
                .trigger(processingTime=f"{trigger} seconds").queryName(f"lab1_trigger_{trigger}s").start())

    say("lab", "A producer sends 2 records per second. Spark wakes up every TRIGGER = 10 s and takes everything that "
               "arrived since the last batch: expect ~20 records per micro-batch. The FIRST batch is slower "
               "(JVM warm-up, Delta table creation) - that is why experiments use warm-up records.")
    stop = threading.Event()
    _producer_thread(topic, stop, 0, 0.5)
    q = start(10)
    say("lab", "running for 35 s - meanwhile open Spark UI -> 'Structured Streaming' tab -> lab1_trigger_10s")
    time.sleep(35)
    pause("look at Input Rate vs Process Rate and Batch Duration in the Spark UI")
    say("lab", "Stopping the producer, then the query. This time we stop in the MIDDLE of the stream on purpose: "
               "the producer is still sending when the query stops.")
    q.stop()
    stop.set()
    say("spark", "query stopped")

    say("lab", "The CHECKPOINT is how Spark remembers where it stopped. offsets/N = which Kafka offsets batch N "
               "WILL read (written BEFORE the batch runs); commits/N = batch N finished (written AFTER).")
    tree(ckpt)
    offs = sorted(int(p.name) for p in (ckpt / "offsets").iterdir() if p.name.isdigit())
    commits = sorted(int(p.name) for p in (ckpt / "commits").iterdir() if p.name.isdigit())
    show_file(ckpt / "offsets" / str(offs[-1]))
    say("lab", f"offsets files: {offs}; commits files: {commits}. The JSON line {{\"lab-stream\":{{\"0\":N}}}} means: "
               "partition 0 up to (not including) offset N.")
    if not commits or offs[-1] > commits[-1]:
        say("lab", f"batch {offs[-1]} has an offsets file but NO commits file: it was planned but not finished when we "
                   "stopped. After a restart Spark re-runs exactly that batch with the same offsets. Delta's txnVersion "
                   "makes the repeated write a no-op, so nothing is duplicated.")
    pause("compare the offset in that file with the event_ids printed above")

    say("lab", "Restart with a DIFFERENT trigger (2 s) and the SAME checkpoint. Spark must continue right after the "
               "last committed batch: no record twice, none skipped. This is exactly what the adaptive policy does.")
    stop = threading.Event()
    _producer_thread(topic, stop, 10_000, 0.5)
    t_stop = time.time()
    q = start(2)
    say("restart", f"query restarted with trigger 2s in {time.time() - t_stop:.2f}s")
    time.sleep(20)
    stop.set()
    _wait_idle(q)
    q.stop()

    df = spark.read.format("delta").load(str(out))
    n, d = df.count(), df.select("event_id").distinct().count()
    sent = spark.read.format("kafka").option("kafka.bootstrap.servers", BOOT).option("subscribe", topic).load().count()
    say("check", f"Kafka holds {sent} records; Delta has {n} rows, {d} distinct event_ids -> "
                 f"missing = {sent - d}, duplicates = {n - d}")
    pause("open Spark UI -> Structured Streaming: you see two runs of the query (10 s and 2 s triggers)")
    spark.stop()


# --------------------------------------------------------------------------- lab2
def lab2() -> None:
    from pyspark.sql import functions as F

    from capstone.streaming import spark_session

    header("LAB 2 - Delta Lake: what a 'commit' is on disk")
    out = LAB_DIR / "delta_demo"
    shutil.rmtree(out, ignore_errors=True)
    spark = spark_session(CFG)
    spark.sparkContext.setLogLevel("ERROR")

    say("lab", "A Delta table = Parquet data files + a _delta_log folder. Every write adds ONE numbered JSON file to the "
               "log; a write is visible to readers only when that file exists. That file IS the commit (our T4).")
    spark.range(0, 5).withColumn("fare", F.col("id") * 10.0).write.format("delta").save(str(out))
    tree(out)
    show_file(out / "_delta_log" / "00000000000000000000.json", 1500)
    pause("find 'commitInfo' (who/when/operation) and 'add' (which Parquet file belongs to the table)")

    say("lab", "IDEMPOTENT WRITES: a micro-batch may run twice after a restart. With txnAppId + txnVersion Delta "
               "remembers the last version written per app and silently skips a repeat.")

    def write(version):
        before = spark.sql(f"DESCRIBE HISTORY delta.`{out}`").count()
        (spark.range(100 + version, 103 + version).withColumn("fare", F.lit(1.0)).write.format("delta").mode("append")
         .option("txnAppId", "lab2").option("txnVersion", version).save(str(out)))
        after = spark.sql(f"DESCRIBE HISTORY delta.`{out}`").count()
        say("spark", f"write with txnVersion={version}: table versions {before} -> {after} "
                     f"({'NEW commit' if after > before else 'SKIPPED - already written'})")

    write(1)
    write(2)
    write(2)   # the 'batch ran twice' case
    tree(out / "_delta_log")
    pause("there is no commit file for the repeated txnVersion=2")

    say("lab", "LOG CHECKPOINT: to read the table, Delta replays every JSON commit. After many commits that gets slow, "
               "so every 10 commits Delta also writes a Parquet 'checkpoint' that summarises the log so far. Hypothesis "
               "from lab1: the periodic spikes in Batch Duration are these checkpoint writes. Let's make 10 more commits.")
    times = []
    for v in range(3, 13):
        t = time.time()
        (spark.range(200 + v, 201 + v).withColumn("fare", F.lit(1.0)).write.format("delta").mode("append")
         .option("txnAppId", "lab2").option("txnVersion", v).save(str(out)))
        times.append((v, time.time() - t))
    say("spark", "commit durations: " + ", ".join(f"txn{v}={d:.2f}s" for v, d in times))
    tree(out / "_delta_log")
    pause("find the file ending in .checkpoint.parquet: which version is it? Was that commit slower than its neighbours?")

    say("lab", "HISTORY and TIME TRAVEL: every commit is a version you can read again.")
    spark.sql(f"DESCRIBE HISTORY delta.`{out}`").select("version", "timestamp", "operation", "operationParameters").show(truncate=60)
    v0 = spark.read.format("delta").option("versionAsOf", 0).load(str(out)).count()
    now = spark.read.format("delta").load(str(out)).count()
    say("check", f"rows at version 0 = {v0}, rows now = {now}")
    spark.stop()


# --------------------------------------------------------------------------- lab3
def lab3() -> None:
    import statistics as stx

    from prometheus_client import start_http_server

    from capstone import controller as C
    from capstone.cpu import cpu_seconds, spark_jvm
    from capstone.narrate import quiet, set_file
    from capstone.streaming import BatchSink, KafkaBacklog, spark_session, start_query

    header("LAB 3 - Warm-up and the real cost of a trigger")
    rate, warm_s, phase_s = 500, 180, 60
    cfg = {**CFG, "kafka": {**CFG["kafka"], "topic": "lab-perf"}}
    data_dir = Path(CFG["paths"]["runs_dir"]) / "lab3"
    log_dir = Path(CFG["paths"]["logs_dir"]) / "lab3"
    shutil.rmtree(data_dir, ignore_errors=True)
    shutil.rmtree(log_dir, ignore_errors=True)
    log_dir.mkdir(parents=True)
    set_file(log_dir / "events.jsonl", time.time())
    quiet("kafka")                    # 2-second samples go to the file + Grafana, not the terminal
    recreate("lab-perf", 1)
    start_http_server(8000)
    say("lab", "Grafana (http://localhost:3000) now receives live metrics from this lab.")

    spark = spark_session(cfg)
    spark.sparkContext.setLogLevel("ERROR")
    jvm = spark_jvm()
    say("spark", f"fresh JVM (pid {jvm.pid}) - nothing is warmed up yet")

    sent = [0]
    stop = threading.Event()

    def produce():
        p = Producer({"bootstrap.servers": BOOT, "linger.ms": 5})
        t0, i = time.time(), 0
        while not stop.is_set():
            wait = t0 + i / rate - time.time()
            if wait > 0:
                time.sleep(wait)
            p.produce("lab-perf", json.dumps({
                "event_id": i, "replay_ts_ms": int(time.time() * 1000), "tpep_pickup_datetime": "2024-01-01 08:00:00",
                "PULocationID": i % 260, "DOLocationID": 1, "trip_distance": 2.0, "fare_amount": 10.0, "total_amount": 12.5}).encode())
            p.poll(0)
            i += 1
            sent[0] = i
        p.flush()

    threading.Thread(target=produce, daemon=True).start()
    say("replay", f"producer started: constant {rate} records/s into topic 'lab-perf'")

    def cpu_gauge():
        # Keep the cumulative CPU gauge fresh even while the lab waits at a PAUSE. If it froze during a pause,
        # the first update afterwards would jump by minutes of CPU and Grafana's deriv() would show a fake spike.
        while not stop.is_set():
            C._set(C.G_CPU, cpu_seconds(jvm))
            time.sleep(2)

    threading.Thread(target=cpu_gauge, daemon=True).start()
    sink = BatchSink(str(data_dir / "output"), "lab3")
    backlog_of = KafkaBacklog(BOOT, "lab-perf")
    ckpt = str(data_dir / "checkpoint")

    def watch(q, seconds, trigger):
        end = time.time() + seconds
        while time.time() < end:
            time.sleep(2)
            prog = q.lastProgress or {}
            ev = [e for e in sink.snapshot() if e["commit_ms"]]
            vals = {"backlog": backlog_of(prog), "rate": prog.get("inputRowsPerSecond") or 0.0,
                    "proc_rate": prog.get("processedRowsPerSecond") or 0.0, "trigger_s": trigger,
                    "processed": sum(e["rows"] for e in ev), "cpu_s": cpu_seconds(jvm)}
            say("kafka", f"backlog={vals['backlog']}", event="sample", **vals)
            for g, v in ((C.G_TRIGGER, trigger), (C.G_BACKLOG, vals["backlog"]), (C.G_RATE, vals["rate"]),
                         (C.G_PROC, vals["proc_rate"]), (C.G_P95, ev[-1]["p95_ms"] if ev else None),
                         (C.G_DONE, vals["processed"])):
                C._set(g, v)

    # ---- phase 1: warm-up
    say("lab", f"PHASE 1 - WARM-UP: trigger 2 s for {warm_s} s on a fresh JVM. Watch 'Batch p95 latency' and the batch "
               "lines: how long until batch durations stop falling?")
    t_phase = time.time()
    q = start_query(spark, cfg, 2, ckpt, sink)
    watch(q, warm_s, 2)
    rows = [(e["start_s"] - t_phase, e["dur_s"]) for e in sink.snapshot() if e["commit_ms"]]
    print("\n  window      batches  median batch duration", flush=True)
    windows = []
    for w0 in range(0, warm_s, 30):
        ds = [d for t, d in rows if w0 <= t < w0 + 30]
        if ds:
            windows.append({"from_s": w0, "to_s": w0 + 30, "batches": len(ds), "median_dur_s": stx.median(ds)})
            print(f"  {w0:>3}-{w0 + 30:<3}s   {len(ds):>7}  {stx.median(ds):6.2f} s  " + "#" * int(stx.median(ds) * 10), flush=True)
    pause("where does the curve flatten? That point is our candidate warm-up time. Compare with Grafana's latency panel.")

    # ---- phase 2: trigger sweep on the warm JVM
    say("lab", f"PHASE 2 - TRIGGER SWEEP on the now-warm JVM, same {rate} rec/s, {phase_s} s each. The query is restarted "
               "with the SAME checkpoint for every trigger - exactly what the adaptive policy will do.")
    results = []
    for trig in (10, 5, 2, 1):
        q.stop()
        t_phase, c0 = time.time(), cpu_seconds(jvm)
        q = start_query(spark, cfg, trig, ckpt, sink)
        say("restart", f"trigger -> {trig} s", event="resume", restart_s=time.time() - t_phase)
        watch(q, phase_s, trig)
        cpu = cpu_seconds(jvm) - c0
        ev = [e for e in sink.snapshot() if e["commit_ms"] and e["start_s"] >= t_phase]
        commits = sorted(e["commit_ms"] for e in ev)
        gaps = [(b - a) / 1000 for a, b in zip(commits, commits[1:])]
        n_rows = sum(e["rows"] for e in ev)
        r = {"trigger_s": trig, "batches": len(ev), "median_gap_s": stx.median(gaps) if gaps else None,
             "median_dur_s": stx.median(e["dur_s"] for e in ev) if ev else None,
             "median_p95_ms": stx.median(e["p95_ms"] for e in ev) if ev else None,
             "cpu_s": cpu, "cpu_per_1k_rows": cpu / n_rows * 1000 if n_rows else None, "rows": n_rows}
        results.append(r)
        say("check", f"trigger {trig}s: {r['batches']} batches, real interval {r['median_gap_s']:.2f}s, "
                     f"batch {r['median_dur_s']:.2f}s, p95 {r['median_p95_ms']:,.0f}ms, CPU {r['cpu_per_1k_rows']:.2f}s per 1k rows",
            event="sweep", **r)
    q.stop()
    stop.set()

    print("\n  trigger | batches | real interval | batch duration | batch p95 latency | CPU-s per 1k rows", flush=True)
    for r in results:
        print(f"  {r['trigger_s']:>5} s | {r['batches']:>7} | {r['median_gap_s']:>11.2f} s | {r['median_dur_s']:>12.2f} s | "
              f"{r['median_p95_ms']:>15,.0f} ms | {r['cpu_per_1k_rows']:>12.3f}", flush=True)
    (log_dir / "lab3_results.json").write_text(json.dumps({"rate": rate, "warmup_windows": windows, "sweep": results}, indent=2))
    say("lab", f"results saved to runs/lab3/lab3_results.json; timeline: python scripts/make_timeline.py --run lab3")
    pause("read the table: does a 1 s trigger really run every second? Which trigger is cheapest per record, which is fastest?")
    spark.stop()


# --------------------------------------------------------------------------- lab4
def lab4() -> None:
    import statistics as stx

    from prometheus_client import start_http_server

    from capstone import controller as C
    from capstone.cpu import cpu_seconds, spark_jvm
    from capstone.narrate import quiet, set_file
    from capstone.streaming import BatchSink, KafkaBacklog, spark_session, start_query
    from capstone.warmup import warm_up

    header("LAB 4 - Capacity: how many records per second can Spark keep up with?")
    steps, step_s, trig = [4000, 8000, 16000, 24000, 32000, 48000], 40, 2   # producer max ~380k msg/s
    data_dir = Path(CFG["paths"]["runs_dir"]) / "lab4"
    log_dir = Path(CFG["paths"]["logs_dir"]) / "lab4"
    shutil.rmtree(data_dir, ignore_errors=True)
    shutil.rmtree(log_dir, ignore_errors=True)
    log_dir.mkdir(parents=True)
    set_file(log_dir / "events.jsonl", time.time())
    quiet("kafka")
    start_http_server(8000)

    spark = spark_session(CFG)
    spark.sparkContext.setLogLevel("ERROR")
    jvm = spark_jvm()
    stop_all = threading.Event()

    def cpu_gauge():
        while not stop_all.is_set():
            C._set(C.G_CPU, cpu_seconds(jvm))
            time.sleep(2)

    threading.Thread(target=cpu_gauge, daemon=True).start()
    w = CFG.get("warmup", {})
    warm_up(spark, CFG, str(data_dir), w.get("seconds", 120), w.get("rate", 500), w.get("trigger_s", 2))

    def run_series(topic, partitions, rates, label):
        recreate(topic, partitions)
        cfg = {**CFG, "kafka": {**CFG["kafka"], "topic": topic}}
        target, sent, stop = [rates[0]], [0], threading.Event()
        tpl = ('{"event_id":%d,"replay_ts_ms":%d,"tpep_pickup_datetime":"2024-01-01 08:00:00","PULocationID":%d,'
               '"DOLocationID":1,"trip_distance":2.0,"fare_amount":10.0,"total_amount":12.5}')

        def produce():
            p = Producer({"bootstrap.servers": BOOT, "linger.ms": 10, "batch.num.messages": 10000,
                          "queue.buffering.max.messages": 2_000_000})
            i, t_ref, i_ref, r_ref = 0, time.time(), 0, target[0]
            while not stop.is_set():
                if target[0] != r_ref:                       # rate changed: restart the pacing clock
                    t_ref, i_ref, r_ref = time.time(), i, target[0]
                wait = t_ref + (i - i_ref) / r_ref - time.time()
                if wait > 0.002:
                    time.sleep(wait)
                try:
                    p.produce(topic, (tpl % (i, int(time.time() * 1000), i % 260)).encode())
                except BufferError:
                    p.poll(0.05)
                    continue
                if i % 500 == 0:
                    p.poll(0)
                i += 1
                sent[0] = i
            p.flush(30)

        threading.Thread(target=produce, daemon=True).start()
        sink = BatchSink(str(data_dir / f"out_{label}"), f"lab4_{label}")
        q = start_query(spark, cfg, trig, str(data_dir / f"ckpt_{label}"), sink)
        backlog_of = KafkaBacklog(BOOT, topic)
        results = []
        for rate in rates:
            target[0] = rate
            say("replay", f"[{label}] input rate -> {rate:,} records/s for {step_s}s", event="rate_step", rate=rate)
            t0, s0, backlogs = time.time(), sent[0], []
            while time.time() - t0 < step_s:
                time.sleep(2)
                prog = q.lastProgress or {}
                b = backlog_of(prog)
                backlogs.append((time.time() - t0, b))
                ev = [e for e in sink.snapshot() if e["commit_ms"]]
                vals = {"backlog": b, "rate": prog.get("inputRowsPerSecond") or 0.0,
                        "proc_rate": prog.get("processedRowsPerSecond") or 0.0, "trigger_s": trig,
                        "processed": sum(e["rows"] for e in ev), "cpu_s": cpu_seconds(jvm)}
                say("kafka", f"backlog={b}", event="sample", **vals)
                for g, v in ((C.G_TRIGGER, trig), (C.G_BACKLOG, b), (C.G_RATE, vals["rate"]), (C.G_PROC, vals["proc_rate"]),
                             (C.G_P95, ev[-1]["p95_ms"] if ev else None), (C.G_DONE, vals["processed"])):
                    C._set(g, v)
            el = time.time() - t0
            ev = [e for e in sink.snapshot() if e["commit_ms"] and e["start_s"] >= t0]
            sent_rate = (sent[0] - s0) / el
            done_rate = sum(e["rows"] for e in ev) / el
            dur = stx.median(e["dur_s"] for e in ev) if ev else float("nan")
            p95 = stx.median(e["p95_ms"] for e in ev) if ev else float("nan")
            # Keeping up = the backlog has no upward TREND. A single sample is useless: the real backlog also
            # counts the batch in flight, so it swings like a sawtooth between ~0 and rate x (trigger + batch time).
            # So fit a straight line to the second half of the step (after the rate change settles).
            half = [(t, b) for t, b in backlogs if t >= step_s / 2] or backlogs
            mt, mb = stx.mean(t for t, _ in half), stx.mean(b for _, b in half)
            var = sum((t - mt) ** 2 for t, _ in half)
            slope = sum((t - mt) * (b - mb) for t, b in half) / var if var else 0.0
            tail = half[-1][1]
            producer_ok = sent_rate >= 0.9 * rate
            keeps_up = slope < 0.03 * sent_rate
            r = {"series": label, "partitions": partitions, "target_rate": rate, "sent_rate": round(sent_rate),
                 "processed_rate": round(done_rate), "median_batch_s": round(dur, 2), "median_batch_p95_ms": round(p95),
                 "backlog_slope_per_s": round(slope), "backlog_end": tail, "producer_ok": producer_ok, "keeps_up": keeps_up}
            results.append(r)
            verdict = "KEEPS UP" if keeps_up else ("PRODUCER-LIMITED" if not producer_ok else "FALLS BEHIND")
            say("check", f"[{label}] target {rate:,}/s | sent {sent_rate:,.0f}/s | batch {dur:.2f}s | p95 {p95 / 1000:.1f}s | "
                         f"backlog trend {'+' if slope >= 0 else ''}{slope:,.0f}/s -> {verdict}", event="step", **r)
            if not producer_ok or tail > 30 * sent_rate:      # safety stop only: the pile is exploding
                say("lab", f"[{label}] backlog exploded (>{30 * sent_rate:,.0f}) - skipping higher rates")
                break
        stop.set()
        q.stop()
        return results

    say("lab", f"PHASE 1 - 1 partition, every step runs ({', '.join(f'{r:,}' for r in steps)} rec/s, {step_s}s each). "
               "In Grafana watch 'Backlog': a sawtooth with a flat floor = keeping up; a rising floor = falling behind.")
    one = run_series("lab-cap1", 1, steps, "p1")
    say("lab", f"PHASE 2 - the same steps with 4 partitions. One partition = one Spark task reading Kafka; four "
               "partitions let all 4 cores read in parallel. Does capacity go up?")
    four = run_series("lab-cap4", 4, steps, "p4")
    stop_all.set()

    print("\n  partitions | target/s | batch   | batch p95 | backlog trend/s | verdict", flush=True)
    for r in one + four:
        v = "keeps up" if r["keeps_up"] else ("producer-limited" if not r["producer_ok"] else "falls behind")
        print(f"  {r['partitions']:>10} | {r['target_rate']:>8,} | {r['median_batch_s']:>5.2f} s | {r['median_batch_p95_ms'] / 1000:>7.1f} s | "
              f"{r['backlog_slope_per_s']:>15,} | {v}", flush=True)
    (log_dir / "lab4_results.json").write_text(json.dumps({"trigger_s": trig, "step_s": step_s, "series": one + four}, indent=2))
    say("lab", "results saved to runs/lab4/lab4_results.json; timeline: python scripts/make_timeline.py --run lab4")
    pause("compare 1 vs 4 partitions; which rate would you call R?")
    spark.stop()


def main() -> None:
    global NO_PAUSE
    ap = argparse.ArgumentParser()
    ap.add_argument("lab", choices=["lab0", "lab1", "lab2", "lab3", "lab4"])
    ap.add_argument("--no-pause", action="store_true")
    a = ap.parse_args()
    NO_PAUSE = a.no_pause or os.environ.get("LAB_NO_PAUSE") == "1"
    {"lab0": lab0, "lab1": lab1, "lab2": lab2, "lab3": lab3, "lab4": lab4}[a.lab]()
    say("lab", f"{a.lab} finished")


if __name__ == "__main__":
    main()


