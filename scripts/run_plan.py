"""Execute a plan file run by run; already finished runs are skipped (resumable).

An invalid run (lost/duplicate records, timeout, ...) is run once more: its result row stays in
runs.jsonl (it is excluded from the analysis and counted in the report) and its logs are kept under
runs/<run_id>__invalid1/. A run is not tried a third time.

    python scripts/run_plan.py --phase pilot --stage fixed
    python scripts/run_plan.py --phase main
    python scripts/run_plan.py --phase main --max-hours 8     (one night; stops between seed blocks)

--max-hours: a new seed block is started only if the whole block is expected to finish in time
(K-009: paired runs of one seed stay in one night). The block estimate uses --run-minutes until
real run times are known, then the mean of this session's runs.
"""
from __future__ import annotations

import argparse
import csv
import json
import subprocess
import sys
import time
from collections import Counter
from pathlib import Path

from capstone.config import ROOT, load_config

MAX_ATTEMPTS = 2


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--phase", required=True, choices=["pilot", "main"])
    ap.add_argument("--stage", choices=["fixed", "adaptive"])
    ap.add_argument("--max-hours", type=float, help="time budget for this session (checked before each seed block)")
    ap.add_argument("--run-minutes", type=float, default=5.75, help="initial estimate of one run (K-007)")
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
    rows = [json.loads(l) for l in results.read_text().splitlines() if l.strip()] if results.exists() else []
    valid = {r["run_id"] for r in rows if r.get("valid")}
    attempts = Counter(r["run_id"] for r in rows)
    rid = lambda r: f"{a.phase}_{r['workload']}_{r['strategy']}_s{r['seed']}"
    todo = [r for r in plan if rid(r) not in valid and attempts[rid(r)] < MAX_ATTEMPTS]
    retry = [rid(r) for r in todo if attempts[rid(r)]]
    gave_up = [rid(r) for r in plan if rid(r) not in valid and attempts[rid(r)] >= MAX_ATTEMPTS]
    print(f"{name}: {len(plan)} runs, {len(plan) - len(todo)} already done, {len(todo)} to go"
          f" ({len(retry)} re-runs of invalid runs: {retry}; given up: {gave_up})", flush=True)
    logs_dir = Path(cfg["paths"].get("logs_dir", cfg["paths"]["runs_dir"]))
    t0 = time.time()
    for k, r in enumerate(todo, 1):
        run_id = f"{a.phase}_{r['workload']}_{r['strategy']}_s{r['seed']}"
        if a.max_hours and (k == 1 or r["seed"] != todo[k - 2]["seed"]):
            per_run = (time.time() - t0) / (k - 1) if k > 1 else a.run_minutes * 60
            block = sum(1 for x in todo[k - 1:] if x["seed"] == r["seed"])
            if time.time() - t0 + block * per_run > a.max_hours * 3600:
                print(f"time budget: seed {r['seed']} block ({block} runs, ~{block * per_run / 60:.0f} min) would end after "
                      f"{a.max_hours} h; stopping with {len(todo) - k + 1} runs left", flush=True)
                break
        if attempts[run_id]:
            # keep the invalid attempt's logs; run_experiment.py wipes runs/<run_id>/ before it starts
            src, dst = logs_dir / run_id, logs_dir / f"{run_id}__invalid{attempts[run_id]}"
            if src.exists() and not dst.exists():
                src.rename(dst)
        eta = (time.time() - t0) / (k - 1) * (len(todo) - k + 1) / 60 if k > 1 else float("nan")
        print(f"[{r['order']}/{len(plan)}] {run_id}  (remaining ~{eta:.0f} min)", flush=True)
        subprocess.run([sys.executable, str(ROOT / "scripts" / "run_experiment.py"), "--phase", a.phase,
                        "--workload", r["workload"], "--strategy", r["strategy"], "--seed", r["seed"],
                        "--quiet-kafka"], check=False)


if __name__ == "__main__":
    main()
