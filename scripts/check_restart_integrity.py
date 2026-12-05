"""Stage 1A: do query restarts from the same checkpoint lose or duplicate records?

Runs the 'forced' strategy (trigger 5 -> 2 -> 10 -> 5 ... every 20 s) on the
medium workload, then prints missing/duplicate counts. Run it 3 times.
    python scripts/check_restart_integrity.py --repeats 3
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
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--records", type=int, default=150000)
    a = ap.parse_args()
    cfg = load_config()
    for seed in range(1, a.repeats + 1):
        subprocess.run([sys.executable, str(ROOT / "scripts" / "run_experiment.py"), "--phase", "check",
                        "--workload", "medium", "--strategy", "forced", "--seed", str(900 + seed),
                        "--records", str(a.records)], check=True)
    rows = [json.loads(l) for l in Path(cfg["paths"]["results"]).read_text().splitlines() if l.strip()]
    rows = [r for r in rows if r["phase"] == "check" and r["strategy"] == "forced"][-a.repeats:]
    print("\nrun_id                          restarts missing duplicates")
    for r in rows:
        print(f"{r['run_id']:<32}{r['restarts']:>8}{r['missing']:>8}{r['duplicates']:>11}")
    ok = all(r["missing"] == 0 and r["duplicates"] == 0 and r["restarts"] > 0 for r in rows)
    print("\nRESULT:", "OK - no loss, no duplicates" if ok else "PROBLEM - see docs/02 for what to do")


if __name__ == "__main__":
    main()
