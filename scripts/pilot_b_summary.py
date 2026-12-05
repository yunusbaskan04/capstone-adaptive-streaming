"""Summarise pilot stage B (adaptive alpha variants) against the best fixed trigger of stage A.

Reference per workload = medians of the best fixed trigger (results/pilot/best_fixed_preview.csv).
Outputs (results/pilot/):
  adaptive_summary.csv   per workload x variant: medians, mean cost + 95% CI, restarts, share of time at each trigger
  alpha_choice.csv       mean cost per variant over all workloads (lowest = candidate for freezing)
Runs on the host after pilot_summary.py:
    PYTHONPATH=src python scripts/pilot_b_summary.py
"""
from __future__ import annotations

import json

import numpy as np
import pandas as pd

from capstone.config import ROOT
from capstone.cost import composite_cost
from capstone.stats import summarize

ORDER_W = ["low", "medium", "high", "bursty"]


def trigger_share(run_id: str) -> dict[float, float]:
    d = json.loads((ROOT / "runs" / run_id / "samples.json").read_text(encoding="utf-8"))
    trig = [s["trigger_s"] for s in d["samples"] if s.get("trigger_s")]
    if not trig:
        return {}
    v, c = np.unique(trig, return_counts=True)
    return {float(k): float(n) / len(trig) for k, n in zip(v, c)}


def main() -> None:
    out = ROOT / "results" / "pilot"
    rows = [json.loads(l) for l in (ROOT / "results" / "runs.jsonl").read_text(encoding="utf-8").splitlines() if l.strip()]
    df = pd.DataFrame(rows)
    df = df[(df.phase == "pilot") & df.valid].copy()
    ref = pd.read_csv(out / "best_fixed_preview.csv").set_index("workload")

    def cost(r) -> float:
        b = ref.loc[r.workload]
        return composite_cost(r.p95_ms, r.cpu_per_m, b.p95_ref_ms, b.cpu_ref)

    df["cost"] = df.apply(cost, axis=1)
    strategies = ["fixed-2", "fixed-5", "fixed-10"] + sorted(s for s in df.strategy.unique() if s.startswith("adaptive"))

    summ = []
    for w in ORDER_W:
        for s in strategies:
            g = df[(df.workload == w) & (df.strategy == s)]
            if g.empty:
                continue
            c = summarize(list(g.cost)) if len(g) > 1 else None
            row = {"workload": w, "strategy": s, "valid": len(g),
                   "p95_ms_median": g.p95_ms.median(), "cpu_per_m_median": g.cpu_per_m.median(),
                   "cost_mean": g.cost.mean(), "cost_ci_low": c.ci_low if c else np.nan,
                   "cost_ci_high": c.ci_high if c else np.nan, "restarts_mean": g.restarts.mean()}
            if s.startswith("adaptive"):
                shares = [trigger_share(r) for r in g.run_id]
                for t in (2.0, 5.0, 10.0):
                    row[f"share_{int(t)}s"] = float(np.mean([x.get(t, 0.0) for x in shares]))
            summ.append(row)
    s = pd.DataFrame(summ)
    s.to_csv(out / "adaptive_summary.csv", index=False)

    a = df[df.strategy.str.startswith("adaptive")]
    choice = (a.groupby("strategy").cost.agg(["mean", "median", "count"])
               .join(a.pivot_table(index="strategy", columns="workload", values="cost", aggfunc="mean")[ORDER_W])
               .sort_values("mean"))
    choice.to_csv(out / "alpha_choice.csv")
    pd.set_option("display.width", 200)
    print(s.to_string(index=False, float_format=lambda x: f"{x:,.3f}"))
    print()
    print(choice.to_string(float_format=lambda x: f"{x:.3f}"))


if __name__ == "__main__":
    main()
