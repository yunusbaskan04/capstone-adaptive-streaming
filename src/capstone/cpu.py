"""Spark CPU time on a single machine.

In local mode the driver and executors live in one JVM started by PySpark as a
child process, so its cumulative user+system CPU time is the primary metric.
Restart periods are included because the JVM keeps running across query restarts.
"""
from __future__ import annotations

import psutil


def spark_jvm() -> psutil.Process:
    me = psutil.Process()
    jvms = [p for p in me.children(recursive=True) if "java" in (p.name() or "").lower()]
    if not jvms:
        raise RuntimeError("Spark JVM not found; create the SparkSession first")
    return max(jvms, key=lambda p: p.memory_info().rss)


def cpu_seconds(proc: psutil.Process) -> float:
    t = proc.cpu_times()
    return t.user + t.system


def machine_cpu_percent() -> float:
    """Secondary metric: whole-machine CPU (includes Kafka)."""
    return psutil.cpu_percent(interval=None)
