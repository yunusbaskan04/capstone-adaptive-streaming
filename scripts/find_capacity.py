"""Pilot step: find the sustainable rate R with the fastest trigger (2 s).

For each candidate rate it replays at exactly that rate ('full' profile) and
checks whether the backlog stays bounded. Pick the largest 'sustainable' rate
and write it to capacity_rps in config/experiment.yaml.
    python scripts/find_capacity.py --rates 5000 10000 20000 40000
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path

from capstone.config import ROOT, load_config


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rates", type=float, nargs="+", required=True)
    ap.add_argument("--seconds", type=float, default=90, help="replay length per candidate")
    a = ap.parse_args()
    cfg = load_config()
    results = Path(cfg["paths"]["results"])
    for rate in a.rates:
        n = int(rate * a.seconds)
        subprocess.run([sys.executable, str(ROOT / "scripts" / "run_experiment.py"), "--phase", "capacity",
                        "--workload", "full", "--strategy", "fixed-2", "--seed", "1", "--capacity", str(rate),
                        "--records", str(n), "--timeout", str(a.seconds * 4)], check=True)
        r = json.loads(results.read_text().splitlines()[-1])
        ok = r["drain_s"] is not None and r["drain_s"] < 5 and r["max_backlog"] < rate * 5
        print(f"rate={rate:>8.0f}/s  max_backlog={r['max_backlog']:>8}  drain={r['drain_s']}s  -> {'sustainable' if ok else 'NOT sustainable'}")


if __name__ == "__main__":
    main()

