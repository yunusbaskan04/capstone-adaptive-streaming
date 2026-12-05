"""How fast can the Python producer send? (So a capacity test measures Spark, not the sender.)

    docker compose run --rm runner python tests/bench_producer.py
"""
import sys
import time

from confluent_kafka import Producer

sys.path.insert(0, "/work/scripts")
from lab import BOOT, recreate  # noqa: E402

TPL = ('{"event_id":%d,"replay_ts_ms":%d,"tpep_pickup_datetime":"2024-01-01 08:00:00","PULocationID":%d,'
       '"DOLocationID":1,"trip_distance":2.0,"fare_amount":10.0,"total_amount":12.5}')

recreate("lab-prodtest", 1)
p = Producer({"bootstrap.servers": BOOT, "linger.ms": 10, "batch.num.messages": 10000,
              "queue.buffering.max.messages": 2_000_000})
t, i = time.time(), 0
while time.time() - t < 5:
    try:
        p.produce("lab-prodtest", (TPL % (i, int(time.time() * 1000), i % 260)).encode())
    except BufferError:
        p.poll(0.05)
        continue
    if i % 500 == 0:
        p.poll(0)
    i += 1
p.flush(30)
el = time.time() - t
print(f"PRODUCER MAX: {i:,} msgs in {el:.1f}s = {i / el:,.0f} msg/s", flush=True)
