"""Write a randomised run order for a phase: results/plan_<phase>[_<stage>].csv

Random order keeps machine warm-up or background load from favouring one strategy.
    python scripts/make_run_plan.py --phase pilot --stage fixed      # pilot stage A (fixed triggers)
    python scripts/make_run_plan.py --phase pilot --stage adaptive   # pilot stage B (alpha variants)
    python scripts/make_run_plan.py --phase main
"""
from __future__ import annotations

import argparse
import csv
import itertools
import random

from capstone.config import ROOT, load_config


def strategies_for(cfg: dict, phase: str, stage: str | None) -> list[str]:
    if phase == "main":
        return list(cfg["strategies"])
    if stage == "fixed":
        return [s for s, spec in cfg["strategies"].items() if spec["type"] == "fixed"]
    if stage == "adaptive":
        return list(cfg.get("pilot_policy_variants", {}))
    raise SystemExit("pilot needs --stage fixed or --stage adaptive")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--phase", required=True, choices=["pilot", "main"])
    ap.add_argument("--stage", choices=["fixed", "adaptive"], help="pilot stage (A = fixed, B = adaptive)")
    ap.add_argument("--seeds", type=int, nargs="+", help="override the phase seeds (e.g. fewer for stage B)")
    ap.add_argument("--order-seed", type=int, default=2026)
    a = ap.parse_args()
    cfg = load_config()
    seeds = a.seeds or cfg["seeds"][a.phase]
    runs = list(itertools.product(list(cfg["workloads"]), strategies_for(cfg, a.phase, a.stage), seeds))
    random.Random(a.order_seed).shuffle(runs)
    name = f"plan_{a.phase}" + (f"_{a.stage}" if a.phase == "pilot" else "")
    out = ROOT / "results" / f"{name}.csv"
    out.parent.mkdir(exist_ok=True)
    with out.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["order", "workload", "strategy", "seed"])
        for i, r in enumerate(runs, 1):
            w.writerow([i, *r])
    print(f"{len(runs)} runs -> {out}")


if __name__ == "__main__":
    main()
