"""Isolate why a Delta write of Kafka data is slow: vary one factor at a time.

    docker compose run --rm runner python tests/bench_kafka_delta.py
"""
import json
import time

from confluent_kafka import Producer
from pyspark.sql import functions as F

from capstone.config import load_config
from capstone.streaming import SCHEMA, spark_session, transform

cfg = load_config()
BOOT, TOPIC = cfg["kafka"]["bootstrap"], "bench-topic"

import sys
sys.path.insert(0, "/work/scripts")
from lab import recreate  # noqa: E402

recreate(TOPIC, 1)
p = Producer({"bootstrap.servers": BOOT, "linger.ms": 5})
for i in range(4000):
    p.produce(TOPIC, json.dumps({"event_id": i, "replay_ts_ms": int(time.time() * 1000), "tpep_pickup_datetime": "2024-01-01 08:00:00",
                                 "PULocationID": i % 260, "DOLocationID": 1, "trip_distance": 2.0, "fare_amount": 10.0, "total_amount": 12.5}).encode())
p.flush()

spark = spark_session(cfg)
spark.sparkContext.setLogLevel("ERROR")


def kafka_df():
    raw = spark.read.format("kafka").option("kafka.bootstrap.servers", BOOT).option("subscribe", TOPIC).load()
    return transform(raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("r")).select("r.*"))


def run(label, make, write_opts=None, n=3):
    ts = []
    for i in range(n):
        path = f"/runs/bench_{label.replace(' ', '_')}"
        df = make()
        t = time.time()
        w = df.write.format("delta").mode("append")
        for k, v in (write_opts or {}).items():
            w = w.option(k, v if k != "txnVersion" else i)
        w.save(path)
        ts.append(time.time() - t)
    print(f"{label:<48}" + "  ".join(f"{x:5.2f}s" for x in ts), flush=True)


print(f"partitions of kafka df: {kafka_df().rdd.getNumPartitions()}")
run("range df (baseline)", lambda: spark.range(0, 4000).selectExpr("id as event_id", "id*1.0 as fare"))
run("kafka df, no cache", kafka_df)
run("kafka df, cached + counted", lambda: (lambda d: (d.count(), d)[1])(kafka_df().persist()))
run("kafka df, no cache, txn opts", kafka_df, {"txnAppId": "b", "txnVersion": 0})
run("kafka df -> coalesce(1)", lambda: kafka_df().coalesce(1))
run("kafka df -> repartition(4)", lambda: kafka_df().repartition(4))
spark.stop()

