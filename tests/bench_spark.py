"""Where does per-batch time go? Times tiny Spark jobs and Delta appends.

    docker compose run --rm runner python tests/bench_spark.py
"""
import shutil
import time

from capstone.config import load_config
from capstone.streaming import spark_session


def timed(label, fn, n=5):
    ts = []
    for _ in range(n):
        t = time.time()
        fn()
        ts.append(time.time() - t)
    print(f"{label:<45} " + "  ".join(f"{x:5.2f}s" for x in ts), flush=True)


cfg = load_config()
spark = spark_session(cfg)
spark.sparkContext.setLogLevel("ERROR")
path = "/runs/bench_delta"
shutil.rmtree(path, ignore_errors=True)
df = spark.range(0, 1500).selectExpr("id", "id * 2.5 as fare")
timed("spark.range(1500).count()", lambda: df.count())
timed("parquet write 1500 rows (/runs)", lambda: df.write.mode("overwrite").parquet("/runs/bench_pq"))
timed("delta append 1500 rows (/runs)", lambda: df.write.format("delta").mode("append").save(path))
timed("delta append 1500 rows (/work bind mount)", lambda: df.write.format("delta").mode("append").save("/work/runs/bench_delta"))
spark.stop()
shutil.rmtree("/work/runs/bench_delta", ignore_errors=True)
