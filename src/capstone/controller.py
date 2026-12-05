"""Runs one strategy: fixed trigger, adaptive policy, or a forced-restart check.

Every monitoring interval it samples progress; the adaptive strategy feeds the
policy and, on a switch, stops the query and restarts it from the SAME
checkpoint with the new trigger, logging restart and recovery times.
"""
from __future__ import annotations

import time

from capstone.narrate import say
from capstone.policy import AdaptivePolicy, make_policy
from capstone.streaming import BatchSink, KafkaBacklog, start_query

try:
    from prometheus_client import Gauge
    G_TRIGGER = Gauge("capstone_trigger_seconds", "Current trigger interval")
    G_BACKLOG = Gauge("capstone_backlog_records", "Kafka backlog")
    G_RATE = Gauge("capstone_input_rows_per_second", "Arrival rate seen by Spark")
    G_PROC = Gauge("capstone_processed_rows_per_second", "Processing rate of the last batch")
    G_P95 = Gauge("capstone_batch_p95_latency_ms", "p95 latency of the last batch")
    G_EWMA_B = Gauge("capstone_ewma_backlog", "Policy EWMA of backlog")
    G_EWMA_L = Gauge("capstone_ewma_latency_ms", "Policy EWMA of p95 latency")
    G_RESTARTS = Gauge("capstone_restarts", "Restarts in this run")
    G_CPU = Gauge("capstone_spark_cpu_seconds", "Cumulative Spark JVM CPU seconds")
    G_DONE = Gauge("capstone_processed_records", "Records processed so far")
except Exception:  # metrics are optional
    G_TRIGGER = G_BACKLOG = G_RATE = G_PROC = G_P95 = G_EWMA_B = G_EWMA_L = G_RESTARTS = G_CPU = G_DONE = None


def _set(g, v):
    if g is not None and v is not None:
        g.set(v)


def run_strategy(spark, cfg: dict, strategy: dict, run_dir: str, n_expected: int,
                 replay_done, timeout_s: float = 3600, forced_schedule: list[float] | None = None,
                 cpu_now=None) -> dict:
    sink = BatchSink(f"{run_dir}/output", app_id="capstone-run")
    ckpt = f"{run_dir}/checkpoint"
    interval = cfg["monitor_interval_s"]

    policy = None
    if strategy["type"] == "adaptive":
        # Pilot stage B variants override single parameters (e.g. alpha) of the configured policy.
        params = {**cfg["policy"], **strategy.get("policy", {})}
        say("policy", f"policy parameters: {params}", event="policy_params", **params)
        policy = make_policy(params)
        trigger = policy.trigger if hasattr(policy, "trigger") else policy.p.triggers[policy.current]
    elif strategy["type"] == "forced":
        trigger = forced_schedule[0]
    else:
        trigger = float(strategy["trigger_s"])

    say("spark", f"starting streaming query: Kafka -> transform -> Delta, trigger={trigger:g}s, checkpoint={ckpt}",
        event="query_start", trigger_s=trigger)
    q = start_query(spark, cfg, trigger, ckpt, sink)
    backlog_of = KafkaBacklog(cfg["kafka"]["bootstrap"], cfg["kafka"]["topic"])
    t0 = time.time()
    samples, restarts, pending = [], [], None
    progress, seen = [], set()
    seen_commits = 0

    def collect_progress(query):
        # Spark keeps the last ~100 progress reports per query; copy new ones (phase timings per batch).
        for p in query.recentProgress:
            key = (p.get("runId"), p.get("batchId"))
            if key not in seen and p.get("numInputRows"):
                seen.add(key)
                progress.append({k: p.get(k) for k in ("runId", "batchId", "numInputRows", "durationMs", "timestamp")})
    forced_i, next_forced = 0, 20.0

    while True:
        time.sleep(interval)
        now = time.time() - t0
        prog = q.lastProgress
        collect_progress(q)
        backlog = backlog_of(prog)
        rate = backlog_of.rate                       # Kafka arrival rate (records/s)
        proc_rate = (prog or {}).get("processedRowsPerSecond") or 0.0
        events = sink.snapshot()
        commits = [e for e in events if e["commit_ms"]]
        last_p95 = commits[-1]["p95_ms"] if commits else None
        processed = sum(e["rows"] for e in events)
        cpu = cpu_now() if cpu_now else None
        samples.append({"t": round(now, 2), "trigger_s": trigger, "backlog": backlog, "rate": rate,
                        "proc_rate": proc_rate, "p95_ms": last_p95, "processed": processed, "cpu_s": cpu})
        say("kafka", f"backlog={backlog:,} waiting in Kafka | Spark sees {rate:,.0f} rec/s in, {proc_rate:,.0f} rec/s processed | done={processed:,}/{n_expected:,}",
            event="sample", backlog=backlog, rate=rate, proc_rate=proc_rate, processed=processed, trigger_s=trigger, cpu_s=cpu)
        for g, v in ((G_TRIGGER, trigger), (G_BACKLOG, backlog), (G_RATE, rate), (G_PROC, proc_rate), (G_P95, last_p95),
                     (G_RESTARTS, len(restarts)), (G_CPU, cpu), (G_DONE, processed)):
            _set(g, v)

        if pending is not None:
            first = next((e["commit_ms"] for e in commits if e["commit_ms"] > pending["stopped_ms"]), None)
            if first:
                pending["recovery_s"] = (first - pending["stopped_ms"]) / 1000
                say("restart", f"recovered: first commit {pending['recovery_s']:.2f}s after the stop", event="recovered",
                    recovery_s=pending["recovery_s"])
                pending = None

        new_trigger = None
        if policy is not None:
            # Latency is a per-batch observation: feed it to the EWMA only when a NEW batch committed since the
            # last tick. Re-feeding the same p95 every 2 s (e.g. 5x per 10 s batch) would overweight stale values.
            fresh_p95 = last_p95 if len(commits) > seen_commits else None
            seen_commits = len(commits)
            if isinstance(policy, AdaptivePolicy):
                d = policy.observe(now, rate, backlog, fresh_p95)
                e1, e2, names = policy.backlog.value, policy.latency.value, ("backlog", "latency")
            else:
                d = policy.observe(now, rate, fresh_p95)
                e1, e2, names = policy.rate.value, policy.excess.value, ("rate", "excess_ms")
            _set(G_EWMA_B, e1)
            _set(G_EWMA_L, e2)
            f2 = f"{e2:,.0f}" if e2 is not None else "n/a"
            say("policy", f"EWMA {names[0]}={e1:,.0f} {names[1]}={f2} -> {'SWITCH to' if d.switched else 'keep'} {d.config} "
                          f"({d.trigger_s:g}s, {d.reason})",
                event="decision", ewma_1=e1, ewma_2=e2, signals=names, config=d.config, trigger_s=d.trigger_s,
                switched=d.switched, reason=d.reason)
            if d.switched:
                new_trigger = d.trigger_s
        elif forced_schedule and now >= next_forced and forced_i + 1 < len(forced_schedule):
            forced_i += 1
            next_forced += 20.0
            new_trigger = forced_schedule[forced_i]

        if new_trigger is not None and new_trigger != trigger:
            say("restart", f"stopping query (trigger {trigger:g}s) - a running query cannot change its trigger",
                event="stop", from_s=trigger, to_s=new_trigger)
            stopped = time.time()
            collect_progress(q)
            q.stop()
            q = start_query(spark, cfg, new_trigger, ckpt, sink)
            resumed = time.time()
            say("restart", f"query resumed from the same checkpoint with trigger {new_trigger:g}s after {resumed - stopped:.2f}s",
                event="resume", restart_s=resumed - stopped)
            pending = {"t": round(now, 2), "from_s": trigger, "to_s": new_trigger,
                       "stopped_ms": int(stopped * 1000), "restart_s": resumed - stopped, "recovery_s": None}
            restarts.append(pending)
            trigger = new_trigger

        if replay_done() and backlog == 0 and processed >= n_expected:
            if pending is not None:
                # A restart after the last record was processed has nothing left to commit, so its recovery
                # can never be observed. Waiting for it would hang the run until the timeout.
                pending["recovery_s"] = None
                pending["note"] = "no data left after this restart; recovery not measurable"
                say("restart", "last restart happened after all data was processed - recovery not measurable",
                    event="recovery_unmeasurable")
                pending = None
            say("spark", "all records processed and Kafka backlog is 0 - stopping", event="done")
            break
        if now > timeout_s:
            say("run", f"TIMEOUT after {timeout_s:.0f}s", event="timeout")
            samples.append({"t": round(now, 2), "timeout": True})
            break

    collect_progress(q)
    q.stop()
    backlog_of.close()
    return {"samples": samples, "restarts": restarts, "batches": sink.snapshot(), "commit_ms": sink.commit_times(),
            "progress": progress}
