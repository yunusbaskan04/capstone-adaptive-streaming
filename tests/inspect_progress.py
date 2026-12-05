"""Print what Spark's query progress actually reports for the Kafka source while a backlog exists.

    docker compose run --rm runner python tests/inspect_progress.py
"""
import json
import sys
import time

from confluent_kafka import Producer
from pyspark.sql import functions as F

sys.path.insert(0, "/work/scripts")
from lab import BOOT, recreate  # noqa: E402

from capstone.config import load_config  # noqa: E402
from capstone.streaming import spark_session  # noqa: E402

recreate("lab-inspect", 1)
p = Producer({"bootstrap.servers": BOOT, "linger.ms": 10})
for i in range(20000):
    p.produce("lab-inspect", b'{"event_id":%d}' % i)
p.flush()

spark = spark_session(load_config())
spark.sparkContext.setLogLevel("ERROR")
raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", BOOT).option("subscribe", "lab-inspect")
       .option("startingOffsets", "earliest").option("maxOffsetsPerTrigger", 2000).load())
q = (raw.select(F.col("offset")).writeStream.format("noop").trigger(processingTime="2 seconds")
     .option("checkpointLocation", "/runs/inspect_ckpt").start())
time.sleep(9)
prog = q.lastProgress
print("=== SOURCE PROGRESS ===")
print(json.dumps(prog["sources"], indent=2))
q.stop()
spark.stop()
