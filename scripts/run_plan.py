"""Execute a plan file run by run; already finished runs are skipped (resumable).

    python scripts/run_plan.py --phase pilot --stage fixed
    python scripts/run_plan.py --phase main
"""
from __future__ import annotations

import argparse
import csv
import json
import subprocess
import sys
import time
from pathlib import Path

from capstone.config import ROOT, load_config


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--phase", required=True, choices=["pilot", "main"])
    ap.add_argument("--stage", choices=["fixed", "adaptive"])
    a = ap.parse_args()
    cfg = load_config()
    if a.phase == "main" and "frozen" not in cfg:
        sys.exit("config/frozen_params.yaml missing: finish the pilot and run scripts/freeze_params.py first")
    name = f"plan_{a.phase}" + (f"_{a.stage}" if a.phase == "pilot" else "")
    plan = list(csv.DictReader((ROOT / "results" / f"{name}.csv").open()))
    known = set(cfg["strategies"]) | set(cfg.get("pilot_policy_variants", {}))
    unknown = {r["strategy"] for r in plan} - known
    if unknown:
        sys.exit(f"plan contains strategies not in config: {sorted(unknown)} - regenerate it with make_run_plan.py")
    results = Path(cfg["paths"]["results"])
    done = set()
    if results.exists():
        done = {json.loads(l)["run_id"] for l in results.read_text().splitlines() if l.strip()}
    todo = [r for r in plan if f"{a.phase}_{r['workload']}_{r['strategy']}_s{r['seed']}" not in done]
    print(f"{name}: {len(plan)} runs, {len(plan) - len(todo)} already done, {len(todo)} to go", flush=True)
    t0 = time.time()
    for k, r in enumerate(todo, 1):
        run_id = f"{a.phase}_{r['workload']}_{r['strategy']}_s{r['seed']}"
        eta = (time.time() - t0) / (k - 1) * (len(todo) - k + 1) / 60 if k > 1 else float("nan")
        print(f"[{r['order']}/{len(plan)}] {run_id}  (remaining ~{eta:.0f} min)", flush=True)
        subprocess.run([sys.executable, str(ROOT / "scripts" / "run_experiment.py"), "--phase", a.phase,
                        "--workload", r["workload"], "--strategy", r["strategy"], "--seed", r["seed"],
                        "--quiet-kafka"], check=False)


if __name__ == "__main__":
    main()
