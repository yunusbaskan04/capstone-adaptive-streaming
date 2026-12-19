"""After the pilot: pick the best fixed setting per workload and freeze references.

Writes config/frozen_params.yaml. Edit capacity/workloads/policy in
config/experiment.yaml BEFORE running this; after it, they are locked.
    python scripts/freeze_params.py
"""
from __future__ import annotations

import argparse
import json
import statistics
import sys
import time
from pathlib import Path

import yaml

from capstone.config import ROOT, load_config
from capstone.cost import select_best_fixed


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--force", action="store_true")
    a = ap.parse_args()
    out = ROOT / "config" / "frozen_params.yaml"
    if out.exists() and not a.force:
        sys.exit("frozen_params.yaml already exists; parameters are frozen (use --force only before the main phase)")
    cfg = load_config()
    rows = [json.loads(l) for l in Path(cfg["paths"]["results"]).read_text().splitlines() if l.strip()]
    rows = [r for r in rows if r["phase"] == "pilot" and r["valid"]]
    best = pick_best(cfg, rows, cfg["cost"]["w_latency"], cfg["cost"]["w_cpu"])
    frozen = {"frozen_at": time.strftime("%Y-%m-%dT%H:%M:%S"), "capacity_rps": cfg["capacity_rps"],
              "workloads": cfg["workloads"], "strategies": cfg["strategies"], "policy": cfg["policy"],
              "cost": cfg["cost"], "best_fixed": best}
    if "cost_secondary" in cfg:   # K-009: secondary, CPU-weighted scenario with its own references
        sec = cfg["cost_secondary"]
        frozen["cost_secondary"] = sec
        frozen["best_fixed_secondary"] = pick_best(cfg, rows, sec["w_latency"], sec["w_cpu"])
    out.write_text(yaml.safe_dump(frozen, sort_keys=False, allow_unicode=True), encoding="utf-8")
    print(yaml.safe_dump({k: v for k, v in frozen.items() if k.startswith("best_fixed")}, sort_keys=False))
    print(f"frozen -> {out}  (commit this file before the main phase)")


def pick_best(cfg: dict, rows: list[dict], w_lat: float, w_cpu: float) -> dict:
    best = {}
    for w in cfg["workloads"]:
        cand = {}
        for s, spec in cfg["strategies"].items():
            if spec["type"] != "fixed":
                continue
            rs = [r for r in rows if r["workload"] == w and r["strategy"] == s]
            if rs:
                cand[s] = (statistics.median(r["p95_ms"] for r in rs), statistics.median(r["cpu_per_m"] for r in rs))
        if not cand:
            sys.exit(f"no valid pilot runs for workload {w}")
        b = select_best_fixed(cand, w_lat, w_cpu)
        best[w] = {"strategy": b, "p95_ref_ms": cand[b][0], "cpu_ref": cand[b][1]}
    return best


if __name__ == "__main__":
    main()
