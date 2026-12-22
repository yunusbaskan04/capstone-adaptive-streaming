"""Extra tables for the report (Round 1 feedback items 4, 5, 6, 8, 9). Host only, no Spark:

    PYTHONPATH=src python scripts/analyze.py && PYTHONPATH=src python scripts/report_tables.py

Outputs results/report/*.csv. Pilot tables use seeds 1-5 only, main tables seeds 101-110 only.
"""
from __future__ import annotations

import json

import numpy as np
import pandas as pd

from capstone.config import ROOT, load_config
from capstone.cost import composite_cost, select_best_fixed
from capstone.policy import Ewma
from capstone.stats import paired_compare

W = ["low", "medium", "high", "bursty"]
F = ["fixed-2", "fixed-5", "fixed-10"]
OUT = ROOT / "results" / "report"


def runs(phase: str) -> pd.DataFrame:
    rows = [json.loads(l) for l in (ROOT / "results" / "runs.jsonl").read_text(encoding="utf-8").splitlines() if l.strip()]
    df = pd.DataFrame(rows)
    return df[(df.phase == phase) & df.valid].copy()


def load_samples(run_id: str) -> dict:
    return json.loads((ROOT / "runs" / run_id / "samples.json").read_text(encoding="utf-8"))


def guard_replay(d: dict, trigger_s: float, alpha: float, limit: float) -> tuple[int, int, int]:
    """(batches, batches with raw excess > limit, batches with EWMA excess > limit) at a constant trigger."""
    x = [b["p95_ms"] - trigger_s * 1000 for b in sorted(d["batches"], key=lambda b: b["commit_ms"] or 0) if b.get("p95_ms")]
    e = Ewma(alpha)
    sm = [e.update(v) for v in x]
    return len(x), sum(v > limit for v in x), sum(v > limit for v in sm)


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    cfg = load_config()
    lim, fz = cfg["policy"]["excess_high_ms"], cfg["frozen"]
    pilot, mn = runs("pilot"), runs("main")
    res = {}

    # item 8: spread per pilot stage A cell
    res["pilot_spread"] = pd.DataFrame(
        {"workload": w, "strategy": s, "n": len(g), **{f"{m}_{k}": getattr(g[m], k)() for m in ("p95_ms", "cpu_per_m") for k in ("min", "median", "max")}}
        for w in W for s in F for g in [pilot[(pilot.workload == w) & (pilot.strategy == s)]])

    # item 4: would the overload guard fire at a constant 5 s trigger?
    rows = []
    for phase, df in (("pilot", pilot), ("main", mn)):
        for w in W:
            g = df[(df.workload == w) & (df.strategy == "fixed-5")]
            for a in (0.2, 0.5, 0.8):
                c = np.array([guard_replay(load_samples(r), 5, a, lim) for r in g.run_id])
                rows.append({"phase": phase, "workload": w, "alpha": a, "runs": len(g), "batches": c[:, 0].sum(),
                             "raw_above": c[:, 1].sum(), "ewma_above": c[:, 2].sum(), "runs_ewma_above": (c[:, 2] > 0).sum()})
    res["guard_check"] = pd.DataFrame(rows)

    # item 5: p95 and CPU separately per alpha
    b = pilot[pilot.strategy.str.startswith("adaptive")]
    res["alpha_metrics"] = b.groupby(["workload", "strategy"]).agg(n=("p95_ms", "size"), p95=("p95_ms", "mean"), cpu=("cpu_per_m", "mean"),
                                                                    restarts=("restarts", "sum")).reset_index()

    # item 6: weight sensitivity (pilot A medians = selection data; main means = check)
    rows = []
    for phase, df, agg in (("pilot", pilot, "median"), ("main", mn, "mean")):
        for wl in (0.3, 0.5, 0.7):
            for w in W:
                c = {s: tuple(df[(df.workload == w) & (df.strategy == s)][["p95_ms", "cpu_per_m"]].agg(agg)) for s in F}
                best = select_best_fixed(c, wl, 1 - wl)
                rows.append({"phase": phase, "w_latency": wl, "workload": w, "best": best,
                             **{s: composite_cost(*c[s], *c[best], wl, 1 - wl) for s in F}})
    res["weights"] = pd.DataFrame(rows)

    # item 9: what the adaptive strategies did in every main run
    rows, rec = [], []
    for r in mn[mn.strategy.str.startswith("adaptive")].itertuples():
        d = load_samples(r.run_id)
        t = pd.Series([s["trigger_s"] for s in d["samples"] if s.get("trigger_s")])
        to = [x["to_s"] for x in d["restarts"]]
        rows.append({"workload": r.workload, "strategy": r.strategy, "seed": r.seed, "restarts": len(to), "guard_fired": to.count(2.0),
                     "to_5s": to.count(5.0), "to_10s": to.count(10.0), **{f"share_{k}s": (t == k).mean() for k in (2, 5, 10)}})
        rec += [{"run_id": r.run_id, "workload": r.workload, **{k: x.get(k) for k in ("t", "from_s", "to_s", "restart_s", "recovery_s")}} for x in d["restarts"]]
    res["policy_behaviour"] = pd.DataFrame(rows)
    res["restarts"] = pd.DataFrame(rec)

    # paired differences in the CPU-weighted scenario, all runs and only runs with >= 1 switch
    sec, ref = fz["cost_secondary"], fz["best_fixed_secondary"]
    mn["cost_cpu"] = [composite_cost(r.p95_ms, r.cpu_per_m, ref[r.workload]["p95_ref_ms"], ref[r.workload]["cpu_ref"],
                                     sec["w_latency"], sec["w_cpu"]) for r in mn.itertuples()]
    rows = []
    for w in W:
        a = mn[(mn.workload == w) & (mn.strategy == "adaptive-cpu")].set_index("seed")
        for sub, x in (("all", a), ("switched", a[a.restarts > 0]), ("not_switched", a[a.restarts == 0])):
            for s in F:
                f = mn[(mn.workload == w) & (mn.strategy == s)].set_index("seed").reindex(x.index)
                row = {"workload": w, "subset": sub, "vs": s, "n": len(x)}
                for m in ("p95_ms", "cpu_per_m", "cost_cpu"):
                    row[f"d_{m}"] = (x[m] - f[m]).mean()
                    row[f"ratio_{m}"] = (x[m] / f[m]).mean()
                if len(x) >= 3:
                    row["ci_low"], row["ci_high"] = paired_compare(x.cost_cpu, f.cost_cpu).diff_ci
                rows.append(row)
    res["switched_split"] = pd.DataFrame(rows)

    for k, v in res.items():
        v.to_csv(OUT / f"{k}.csv", index=False)
        print(f"\n== {k}\n" + v.to_string(index=False, float_format=lambda x: f"{x:.3f}"))


if __name__ == "__main__":
    main()
