"""Run ONE experiment: (phase, workload, strategy, seed) -> one row in results/runs.jsonl.

    python scripts/run_experiment.py --phase main --workload bursty --strategy adaptive --seed 101

Each run gets a fresh process (fresh JVM), a fresh Kafka topic, empty
checkpoint and output, so runs cannot influence each other.
"""
from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import sys
import time
from pathlib import Path

from confluent_kafka.admin import AdminClient, NewTopic
from pyspark.sql import functions as F

from capstone.config import load_config
from capstone.controller import run_strategy
from capstone.correctness import aggregates_match, check_ids
from capstone.cost import cpu_per_million
from capstone.cpu import cpu_seconds, spark_jvm
from capstone.data import prepared_path
from capstone.narrate import quiet, say, set_file
from capstone.streaming import spark_session, transform
from capstone.warmup import warm_up
from capstone.workloads import schedule_for_duration


def reset_topic(cfg: dict) -> None:
    k = cfg["kafka"]
    admin = AdminClient({"bootstrap.servers": k["bootstrap"]})
    if k["topic"] in admin.list_topics(timeout=10).topics:
        for f in admin.delete_topics([k["topic"]]).values():
            f.result()
        while k["topic"] in admin.list_topics(timeout=10).topics:
            time.sleep(0.5)
    time.sleep(1)
    for f in admin.create_topics([NewTopic(k["topic"], k["partitions"], 1)]).values():
        f.result()


def latency_stats(spark, path: str, commit_ms: dict) -> dict:
    """Record-level latency T4 - T1: join each output row's batch_id with that batch's commit time.
    Every record counts: the JVM was warmed up before the measured run (capstone.warmup)."""
    commits = spark.createDataFrame([(int(b), int(c)) for b, c in commit_ms.items()], "batch_id long, commit_ms long")
    lat = spark.read.format("delta").load(path).join(F.broadcast(commits), "batch_id")
    row = lat.select((F.col("commit_ms") - F.col("replay_ts_ms")).alias("l")).agg(
        F.expr("percentile(l, array(0.5, 0.95))").alias("q"), F.count("*").alias("n")).first()
    return {"p50_ms": float(row["q"][0]), "p95_ms": float(row["q"][1]), "latency_records": int(row["n"])}


def id_check(spark, path: str, n: int):
    out = spark.read.format("delta").load(path).select("event_id")
    inr = F.col("event_id").between(0, n - 1)
    r = out.agg(F.count("*").alias("rows"),
                F.countDistinct(F.when(inr, F.col("event_id"))).alias("d_in"),
                F.countDistinct(F.when(~inr, F.col("event_id"))).alias("d_out")).first()
    return check_ids(n, r["rows"], r["d_in"], r["d_out"])


def output_aggregates(spark, path: str) -> dict:
    rows = (spark.read.format("delta").load(path).groupBy("PULocationID")
            .agg(F.count("*").alias("c"), F.sum("total_amount").alias("s")).collect())
    return {str(r["PULocationID"]): (int(r["c"]), float(r["s"])) for r in rows}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--phase", required=True, choices=["pilot", "main", "check", "capacity"])
    ap.add_argument("--workload", required=True)
    ap.add_argument("--strategy", required=True, help="fixed-2|fixed-5|fixed-10|adaptive|forced")
    ap.add_argument("--seed", type=int, required=True)
    ap.add_argument("--capacity", type=float)
    ap.add_argument("--records", type=int)
    ap.add_argument("--timeout", type=float, default=3600)
    ap.add_argument("--metrics-port", type=int, default=8000)
    ap.add_argument("--warmup", type=float, help="override warm-up seconds (0 = none, e.g. for quick checks)")
    ap.add_argument("--keep", action="store_true", help="keep Delta tables and checkpoint for inspection")
    ap.add_argument("--hold", action="store_true", help="wait for Enter before closing Spark (keeps the Spark UI)")
    ap.add_argument("--quiet-kafka", action="store_true", help="log kafka/policy samples to file only")
    a = ap.parse_args()

    cfg = load_config()
    if a.records:
        n = a.records
    else:
        # K-007: duration-based run. The seeded schedule decides how many records fit in run_seconds;
        # every strategy with the same workload+seed gets exactly these n records at the same times.
        w_cfg = cfg["workloads"]
        steady = {k: float(v) for k, v in w_cfg.items() if k != "bursty"}
        n = len(schedule_for_duration(a.workload, cfg["run_seconds"], a.capacity or cfg["capacity_rps"], a.seed,
                                      w_cfg["bursty"], steady))
    run_id = f"{a.phase}_{a.workload}_{a.strategy}_s{a.seed}"
    run_dir = Path(cfg["paths"]["runs_dir"]) / run_id
    shutil.rmtree(run_dir, ignore_errors=True)
    run_dir.mkdir(parents=True)
    log_dir = Path(cfg["paths"].get("logs_dir", cfg["paths"]["runs_dir"])) / run_id
    shutil.rmtree(log_dir, ignore_errors=True)
    log_dir.mkdir(parents=True, exist_ok=True)

    if a.strategy == "forced":
        strategy, forced = {"type": "forced"}, [5, 2, 10, 5, 2, 10, 5]
    elif a.strategy in cfg.get("pilot_policy_variants", {}):
        if a.phase != "pilot":
            raise SystemExit(f"{a.strategy} is a pilot-only variant; the main phase uses 'adaptive' with frozen params")
        strategy, forced = {"type": "adaptive", "policy": cfg["pilot_policy_variants"][a.strategy]}, None
    else:
        strategy, forced = cfg["strategies"][a.strategy], None

    try:
        from prometheus_client import start_http_server
        start_http_server(a.metrics_port)
    except Exception:
        pass

    set_file(log_dir / "events.jsonl", time.time())
    if a.quiet_kafka:
        quiet("kafka", "policy")
    say("run", f"run {run_id}: workload={a.workload}, strategy={a.strategy}, seed={a.seed}, records={n:,}", event="run_start",
        run_id=run_id, workload=a.workload, strategy=a.strategy, seed=a.seed, n=n)
    reset_topic(cfg)
    say("kafka", f"topic '{cfg['kafka']['topic']}' recreated empty (offsets start again at 0)", event="topic_reset")
    t_s = time.time()
    spark = spark_session(cfg)
    jvm = spark_jvm()
    say("spark", f"SparkSession ready in {time.time() - t_s:.1f}s (JVM pid {jvm.pid}) - Spark UI: http://localhost:4040",
        event="spark_ready")
    w = cfg.get("warmup", {})
    warm_up(spark, cfg, str(run_dir), a.warmup if a.warmup is not None else w.get("seconds", 0),
            w.get("rate", 500), w.get("trigger_s", 2))
    cpu0 = cpu_seconds(jvm)   # measurement starts on the warm JVM
    say("spark", f"CPU counter starts at {cpu0:.1f}s (warm-up CPU excluded)", event="measure_start", cpu0=cpu0)

    manifest = log_dir / "manifest.json"
    cmd = [sys.executable, "-m", "capstone.replay", "--workload", a.workload, "--seed", str(a.seed),
           "--manifest", str(manifest), "--records", str(n)]
    if a.capacity:
        cmd += ["--capacity", str(a.capacity)]
    replay = subprocess.Popen(cmd)

    res = run_strategy(spark, cfg, strategy, str(run_dir), n, lambda: replay.poll() is not None,
                       a.timeout, forced, cpu_now=lambda: cpu_seconds(jvm) - cpu0)
    cpu_s = cpu_seconds(jvm) - cpu0
    replay.wait()
    m = json.loads(manifest.read_text())

    ids = id_check(spark, str(run_dir / "output"), n)
    say("check", f"correctness: {ids.rows:,} rows in Delta, missing={ids.missing}, duplicates={ids.duplicates} -> "
                 f"{'OK' if ids.ok else 'PROBLEM'}", event="check", missing=ids.missing, duplicates=ids.duplicates)
    lat = latency_stats(spark, str(run_dir / "output"), res["commit_ms"])
    say("check", f"latency (T4-T1, warm-up excluded): p50={lat['p50_ms']:,.0f}ms p95={lat['p95_ms']:,.0f}ms | "
                 f"Spark CPU {cpu_s:.1f}s = {cpu_per_million(cpu_s, n):.1f} CPU-s per 1M records", event="summary")
    commits = [b["commit_ms"] for b in res["batches"] if b["commit_ms"]]
    # Batch reference for THIS run's exact n records (feedback item 10): the same records processed once as a
    # batch job are (a) the resource reference and (b) the answer key for the streaming aggregates.
    src = spark.read.parquet(str(prepared_path(cfg["paths"]["data_dir"], cfg["dataset"]["prepared_rows"])))
    src = src.filter(F.col("event_id") < n).withColumn("tpep_pickup_datetime", F.col("tpep_pickup_datetime").cast("string"))
    c_b = cpu_seconds(jvm)
    transform(src).write.format("delta").mode("overwrite").save(str(run_dir / "batch_ref"))
    batch_cpu = cpu_seconds(jvm) - c_b
    agg_ok = aggregates_match(output_aggregates(spark, str(run_dir / "output")),
                              output_aggregates(spark, str(run_dir / "batch_ref")), rel_tol=1e-6)
    say("check", f"batch reference: same {n:,} records as one batch job = {cpu_per_million(batch_cpu, n):.1f} CPU-s per 1M "
                 f"| streaming aggregates {'MATCH' if agg_ok else 'DIFFER from'} the batch result", event="batch_ref",
        batch_cpu_s=batch_cpu, aggregates_match=agg_ok)

    timed_out = any(s.get("timeout") for s in res["samples"])
    row = {
        "run_id": run_id, "phase": a.phase, "workload": a.workload, "strategy": a.strategy, "seed": a.seed,
        "n_records": n, **lat,
        "cpu_s": cpu_s, "cpu_per_m": cpu_per_million(cpu_s, n),
        "throughput_rps": n / max(1e-9, (max(commits) - m["started_ms"]) / 1000) if commits else 0,
        "max_backlog": max((s.get("backlog", 0) for s in res["samples"]), default=0),
        "drain_s": (max(commits) - m["finished_ms"]) / 1000 if commits else None,
        "restarts": len(res["restarts"]),
        "restart_s_total": sum(r["restart_s"] for r in res["restarts"]),
        "recovery_s_total": sum(r["recovery_s"] or 0 for r in res["restarts"]),
        "missing": ids.missing, "duplicates": ids.duplicates, "out_of_range": ids.out_of_range,
        "aggregates_match": agg_ok, "batch_cpu_per_m": cpu_per_million(batch_cpu, n), "timed_out": timed_out,
        "run_seconds": None if a.records else cfg["run_seconds"],
        "valid": ids.ok and not timed_out and agg_ok is not False,
        "finished_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
    }
    (log_dir / "samples.json").write_text(json.dumps(res, default=str))
    results = Path(cfg["paths"]["results"])
    results.parent.mkdir(parents=True, exist_ok=True)
    with results.open("a", encoding="utf-8") as f:
        f.write(json.dumps(row) + "\n")
    print(json.dumps(row, indent=2))
    if a.hold:
        input("\nSpark UI is still open at http://localhost:4040 - press Enter to finish... ")
    spark.stop()
    # Free disk: keep samples, events and manifest; drop Delta tables and checkpoint unless --keep.
    if not a.keep:
        for sub in ("output", "checkpoint", "batch_ref"):
            shutil.rmtree(run_dir / sub, ignore_errors=True)


if __name__ == "__main__":
    main()


