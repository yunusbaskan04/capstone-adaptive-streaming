"""Derive the rate-band policy parameters from pilot stage A with a rule fixed BEFORE stage A finished
(2026-12-05, see docs/04-karar-gunlugu.md K-008). Writes the `policy:` block of config/experiment.yaml.

Rule
  rate_low / rate_high : geometric mean of neighbouring steady rates (low-medium, medium-high), from config
  band_triggers        : best fixed trigger of the low / medium / high workload in stage A
                         (cost.select_best_fixed on per-strategy medians, same rule as freeze_params.py)
  excess_high_ms       : 1.5 x the largest median latency excess (batch p95 - trigger) among the steady
                         workloads at their best fixed trigger, i.e. clearly worse than any healthy steady state
  guard_trigger        : fastest trigger of the compared fixed set (2 s), used by the overload guard
  hysteresis 0.15, cooldown 30 s : fixed a priori (bursty period 60 s, bursts 15 s)
  alpha                : chosen in stage B among pilot_policy_variants

Secondary cost scenario (K-009, 2026-12-20): the same rule with other cost weights, e.g. CPU-weighted 0.3/0.7.
It only prints and saves the derived parameters (results/pilot/derived_policy_w<lat>.json); the `policy:` block
of config/experiment.yaml (primary scenario) is not touched.
    PYTHONPATH=src python scripts/derive_policy.py                    (primary; host, no Spark needed)
    PYTHONPATH=src python scripts/derive_policy.py --w-latency 0.3    (secondary scenario, report only)
"""
from __future__ import annotations

import argparse
import json
import math
import re
import statistics
from pathlib import Path

from capstone.config import ROOT, load_config
from capstone.cost import select_best_fixed

STEADY = ["low", "medium", "high"]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--w-latency", type=float, help="cost weight of latency for a secondary scenario (CPU gets 1 - it)")
    a = ap.parse_args()
    cfg = load_config()
    secondary = a.w_latency is not None
    w_lat = a.w_latency if secondary else cfg["cost"]["w_latency"]
    R, w = cfg["capacity_rps"], cfg["workloads"]
    rows = [json.loads(l) for l in (ROOT / "results" / "runs.jsonl").read_text(encoding="utf-8").splitlines() if l.strip()]
    rows = [r for r in rows if r["phase"] == "pilot" and r["strategy"].startswith("fixed") and r["valid"]]

    triggers, excess = [], []
    for wl in STEADY:
        cand = {}
        for s in ("fixed-2", "fixed-5", "fixed-10"):
            rs = [r for r in rows if r["workload"] == wl and r["strategy"] == s]
            if len(rs) < 3:
                raise SystemExit(f"stage A incomplete: {wl}/{s} has {len(rs)} valid runs (need >= 3)")
            cand[s] = (statistics.median(r["p95_ms"] for r in rs), statistics.median(r["cpu_per_m"] for r in rs))
        best = select_best_fixed(cand, w_lat, 1 - w_lat)
        t = float(cfg["strategies"][best]["trigger_s"])
        triggers.append(t)
        ex = []
        for r in rows:
            if r["workload"] == wl and r["strategy"] == best:
                p = ROOT / "runs" / r["run_id"] / "samples.json"
                if p.exists():
                    ex += [b["p95_ms"] - t * 1000 for b in json.loads(p.read_text())["batches"] if b.get("p95_ms")]
        excess.append(statistics.median(ex))
        print(f"{wl:<7} best fixed = {best:<9} median latency excess at that trigger = {excess[-1]:,.0f} ms")

    pol = {
        "signal": "rate",
        "alpha": 0.5,
        "rate_low": round(math.sqrt(w["low"] * w["medium"]) * R),
        "rate_high": round(math.sqrt(w["medium"] * w["high"]) * R),
        "hysteresis": 0.15,
        "band_triggers": triggers,
        "excess_high_ms": round(1.5 * max(excess)),
        # fastest trigger of the compared fixed set (K-006); added 2026-12-06 after the pilot B v1 bug
        "guard_trigger": min(float(s["trigger_s"]) for s in cfg["strategies"].values() if "trigger_s" in s),
        "cooldown_s": 30,
    }
    out = ROOT / "results" / "pilot"
    out.mkdir(parents=True, exist_ok=True)
    if secondary:
        f = out / f"derived_policy_w{w_lat:g}.json"
        f.write_text(json.dumps({**pol, "w_latency": w_lat, "w_cpu": round(1 - w_lat, 6),
                                 "median_excess_ms": dict(zip(STEADY, excess))}, indent=2))
        print(json.dumps(pol, indent=2))
        print(f"secondary scenario -> {f} (config/experiment.yaml not changed)")
        return
    block = "policy:                       # derived by scripts/derive_policy.py from pilot stage A (K-008); alpha from stage B\n" + \
        "".join(f"  {k}: {json.dumps(v) if isinstance(v, (list, str)) else v}\n" for k, v in pol.items())
    p = ROOT / "config" / "experiment.yaml"
    text = p.read_text(encoding="utf-8")
    new = re.sub(r"(?ms)^policy:.*?(?=^\S)", block + "\n", text, count=1)
    if new == text:
        raise SystemExit("policy block not found in config/experiment.yaml")
    p.write_text(new, encoding="utf-8")
    (out / "derived_policy.json").write_text(json.dumps({**pol, "median_excess_ms": dict(zip(STEADY, excess))}, indent=2))
    print(json.dumps(pol, indent=2))


if __name__ == "__main__":
    main()
