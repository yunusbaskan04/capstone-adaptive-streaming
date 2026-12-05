"""Streaming sink comparison: Python foreachBatch vs Spark's built-in Delta sink.

    docker compose run --rm runner python tests/bench_sinks.py
Same Kafka data and trigger (1 s); reports per-batch addBatch time from progress.
"""
import json
import shutil
import statistics
import sys
import threading
import time

from confluent_kafka import Producer
from pyspark.sql import functions as F

from capstone.config import load_config
from capstone.streaming import SCHEMA, spark_session, transform

sys.path.insert(0, "/work/scripts")
from lab import recreate  # noqa: E402

cfg = load_config()
BOOT, TOPIC = cfg["kafka"]["bootstrap"], "bench-sinks"
spark = spark_session(cfg)
spark.sparkContext.setLogLevel("ERROR")


def produce(n, rate):
    p = Producer({"bootstrap.servers": BOOT, "linger.ms": 5})
    start = time.time()
    for i in range(n):
        w = start + i / rate - time.time()
        if w > 0:
            time.sleep(w)
        p.produce(TOPIC, json.dumps({"event_id": i, "replay_ts_ms": int(time.time() * 1000), "tpep_pickup_datetime": "2024-01-01 08:00:00",
                                     "PULocationID": i % 260, "DOLocationID": 1, "trip_distance": 2.0, "fare_amount": 10.0, "total_amount": 12.5}).encode())
        p.poll(0)
    p.flush()


def trial(label, start_query):
    recreate(TOPIC, 1)
    for d in ("/runs/bs_ckpt", "/runs/bs_out"):
        shutil.rmtree(d, ignore_errors=True)
    th = threading.Thread(target=produce, args=(6000, 300))
    th.start()
    raw = spark.readStream.format("kafka").option("kafka.bootstrap.servers", BOOT).option("subscribe", TOPIC).option("startingOffsets", "earliest").load()
    df = transform(raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("r")).select("r.*"))
    q = start_query(df.writeStream.option("checkpointLocation", "/runs/bs_ckpt").trigger(processingTime="1 second"))
    th.join()
    time.sleep(8)
    q.stop()
    rows = [p for p in q.recentProgress if p["numInputRows"]]
    add = [p["durationMs"].get("addBatch", 0) / 1000 for p in rows]
    n = spark.read.format("delta").load("/runs/bs_out").count()
    print(f"{label:<28} batches={len(rows):>3}  addBatch median={statistics.median(add):.2f}s  max={max(add):.2f}s  rows written={n}", flush=True)


def py_sink(df, bid):
    df.write.format("delta").mode("append").option("txnAppId", "bs").option("txnVersion", bid).save("/runs/bs_out")


trial("python foreachBatch", lambda w: w.foreachBatch(py_sink).start())
trial("built-in Delta sink", lambda w: w.format("delta").outputMode("append").start("/runs/bs_out"))
trial("python foreachBatch (again)", lambda w: w.foreachBatch(py_sink).start())
trial("built-in Delta sink (again)", lambda w: w.format("delta").outputMode("append").start("/runs/bs_out"))
spark.stop()
