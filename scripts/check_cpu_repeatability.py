"""Stage 1B: is the Spark CPU-time measurement stable across identical runs?

Runs fixed-5 / medium / same seed N times and reports the coefficient of
variation of CPU-seconds per 1M records. Roughly: CV < 5% good, > 10% noisy.
    python scripts/check_cpu_repeatability.py --repeats 3
"""
from __future__ import annotations

import argparse
import json
import statistics
import subprocess
import sys
from pathlib import Path

from capstone.config import ROOT, load_config


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--records", type=int, default=150000)
    a = ap.parse_args()
    cfg = load_config()
    results = Path(cfg["paths"]["results"])
    vals = []
    for i in range(a.repeats):
        subprocess.run([sys.executable, str(ROOT / "scripts" / "run_experiment.py"), "--phase", "check",
                        "--workload", "medium", "--strategy", "fixed-5", "--seed", "777",
                        "--records", str(a.records)], check=True)
        last = json.loads(results.read_text().splitlines()[-1])
        vals.append(last["cpu_per_m"])
        print(f"run {i + 1}: cpu_per_m = {last['cpu_per_m']:.2f}")
    mean = statistics.mean(vals)
    cv = statistics.stdev(vals) / mean * 100 if len(vals) > 1 else 0.0
    print(f"\nmean = {mean:.2f} CPU-s/1M, CV = {cv:.1f}%")


if __name__ == "__main__":
    main()
