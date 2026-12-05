"""Batch reference (feedback item 10): resource use and the 'answer key' for correctness.
Not part of the latency comparison.

    python scripts/batch_reference.py
"""
from __future__ import annotations

import json
import time

from pyspark.sql import functions as F

from capstone.config import ROOT, load_config
from capstone.cost import cpu_per_million
from capstone.cpu import cpu_seconds, spark_jvm
from capstone.data import prepare
from capstone.streaming import spark_session, transform


def main() -> None:
    # Every experiment run already builds a batch reference for its own records (run_experiment.py).
    # This standalone script measures batch resource use for an arbitrary record count.
    import argparse

    ap = argparse.ArgumentParser()
    ap.add_argument("--records", type=int, default=1_000_000)
    a = ap.parse_args()
    cfg = load_config()
    n = a.records
    path = prepare(cfg["paths"]["data_dir"], cfg["dataset"]["months"], cfg["dataset"]["prepared_rows"])
    spark = spark_session(cfg)
    jvm = spark_jvm()
    c0, t0 = cpu_seconds(jvm), time.time()
    df = transform(spark.read.parquet(str(path)).filter(F.col("event_id") < n)
                   .withColumn("tpep_pickup_datetime", F.col("tpep_pickup_datetime").cast("string")))
    rows = df.groupBy("PULocationID").agg(F.count("*").alias("c"), F.sum("total_amount").alias("s")).collect()
    cpu_s, wall = cpu_seconds(jvm) - c0, time.time() - t0
    out = ROOT / "results" / f"batch_reference_{n}.json"
    out.parent.mkdir(exist_ok=True)
    out.write_text(json.dumps({
        "n_records": n, "cpu_s": cpu_s, "cpu_per_m": cpu_per_million(cpu_s, n), "wall_s": wall,
        "aggregates": {str(r["PULocationID"]): [int(r["c"]), float(r["s"])] for r in rows},
    }))
    print(f"batch reference -> {out}  cpu/1M={cpu_per_million(cpu_s, n):.2f}s  wall={wall:.1f}s")
    spark.stop()


if __name__ == "__main__":
    main()
