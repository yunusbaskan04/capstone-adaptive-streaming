"""Generates monitoring/dashboards/capstone.json (Grafana dashboard as code).

    python monitoring/build_dashboard.py
Each panel's description is shown by hovering the (i) icon in Grafana.
"""
import json
from pathlib import Path

DS = {"type": "prometheus", "uid": "prometheus"}


def ts(pid, title, x, y, w, h, targets, desc, unit="short", stepped=False):
    return {
        "id": pid, "type": "timeseries", "title": title, "description": desc,
        "gridPos": {"x": x, "y": y, "w": w, "h": h}, "datasource": DS,
        "fieldConfig": {"defaults": {"unit": unit, "custom": {
            "lineInterpolation": "stepAfter" if stepped else "linear", "lineWidth": 2, "fillOpacity": 10, "showPoints": "never"}},
            "overrides": []},
        "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi"}},
        "targets": [{"refId": chr(65 + i), "expr": e, "legendFormat": l} for i, (e, l) in enumerate(targets)],
    }


def stat(pid, title, x, y, w, h, expr, desc, unit="short"):
    return {
        "id": pid, "type": "stat", "title": title, "description": desc, "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "datasource": DS, "fieldConfig": {"defaults": {"unit": unit}, "overrides": []},
        "options": {"reduceOptions": {"calcs": ["lastNotNull"]}, "colorMode": "value", "graphMode": "area"},
        "targets": [{"refId": "A", "expr": expr}],
    }


panels = [
    stat(1, "Trigger now", 0, 0, 4, 4, "capstone_trigger_seconds",
         "How often Spark starts a micro-batch right now. Fixed strategies keep one value; the adaptive policy switches between 10 / 5 / 1 s.", "s"),
    stat(2, "Restarts", 4, 0, 4, 4, "capstone_restarts",
         "Query restarts in this run. Each one costs restart + recovery time. Many restarts close together = oscillation."),
    stat(3, "Processed records", 8, 0, 4, 4, "capstone_processed_records", "Records written to Delta so far in this run."),
    stat(4, "Kafka backlog", 12, 0, 4, 4, "capstone_backlog_records",
         "Records waiting in Kafka that Spark has not read yet (latest offset - processed offset)."),
    stat(5, "Spark CPU (cores)", 16, 0, 4, 4, "deriv(capstone_spark_cpu_seconds[20s])",
         "CPU cores the Spark JVM is using right now (derivative of cumulative CPU seconds). 1.0 = one core fully busy."),
    stat(6, "Batch p95 latency", 20, 0, 4, 4, "capstone_batch_p95_latency_ms",
         "95th percentile of T4 - T1 within the last committed micro-batch.", "ms"),
    ts(7, "Trigger interval (s)", 0, 4, 12, 7, [("capstone_trigger_seconds", "trigger")],
       "Step line of the trigger. A step = the policy switched and the query was restarted.", "s", stepped=True),
    ts(8, "Backlog: raw vs EWMA", 12, 4, 12, 7,
       [("capstone_backlog_records", "raw backlog"), ("capstone_ewma_backlog", "EWMA backlog (policy input)")],
       "Raw backlog jumps every batch (sawtooth); the EWMA is the smoothed value the policy actually compares with its thresholds."),
    ts(9, "Arrival vs processing rate (records/s)", 0, 11, 12, 8,
       [("capstone_input_rows_per_second", "arriving (input)"), ("capstone_processed_rows_per_second", "processed")],
       "If processing stays below arrival for long, backlog grows: the system is not keeping up."),
    ts(10, "Latency: batch p95 vs EWMA (ms)", 12, 11, 12, 8,
       [("capstone_batch_p95_latency_ms", "batch p95"), ("capstone_ewma_latency_ms", "EWMA latency (policy input)")],
       "Latency rises with longer triggers and with backlog; spikes right after a restart show the recovery cost.", "ms"),
    ts(11, "Spark CPU usage (cores)", 0, 19, 12, 7, [("deriv(capstone_spark_cpu_seconds[20s])", "Spark JVM")],
       "Short triggers keep the CPU busy even with little data; long triggers give bursts of work with idle gaps."),
    ts(12, "Progress (records written)", 12, 19, 12, 7, [("capstone_processed_records", "processed")],
       "Slope = throughput. Flat segments = no commits (waiting for the next trigger or restarting)."),
]

dash = {
    "title": "Capstone - streaming run", "uid": "capstone", "schemaVersion": 39, "version": 1,
    "refresh": "2s", "time": {"from": "now-10m", "to": "now"}, "timezone": "browser", "panels": panels,
    "tags": ["capstone"], "editable": True,
}
out = Path(__file__).parent / "dashboards" / "capstone.json"
out.parent.mkdir(exist_ok=True)
out.write_text(json.dumps(dash, indent=2))
print(f"wrote {out}")

