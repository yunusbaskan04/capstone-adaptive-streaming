"""Main-phase analysis: mean + 95% CI, composite cost, paired tests with Holm.

    python scripts/analyze.py            -> results/summary.csv, results/tests.csv, results/plots/*.png
"""
from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from capstone.config import ROOT, load_config
from capstone.cost import composite_cost
from capstone.stats import holm, paired_compare, summarize


def main() -> None:
    cfg = load_config()
    if "frozen" not in cfg:
        raise SystemExit("frozen_params.yaml missing")
    best, w = cfg["frozen"]["best_fixed"], cfg["frozen"]["cost"]
    df = pd.DataFrame(json.loads(l) for l in Path(cfg["paths"]["results"]).read_text().splitlines() if l.strip())
    df = df[df.phase == "main"]
    invalid = df[~df.valid]
    if len(invalid):
        print(f"WARNING: {len(invalid)} invalid runs excluded:\n{invalid[['run_id', 'missing', 'duplicates', 'timed_out']]}")
    df = df[df.valid].copy()
    df["cost"] = [composite_cost(r.p95_ms, r.cpu_per_m, best[r.workload]["p95_ref_ms"], best[r.workload]["cpu_ref"],
                                 w["w_latency"], w["w_cpu"]) for r in df.itertuples()]

    summary, tests = [], []
    # Proposal §9: one Holm family per metric ACROSS workloads (cost = primary family, 3 fixed x 4 workloads
    # = 12 tests; p95 and CPU = secondary families of 12 each). Collect first, correct afterwards.
    family: dict[str, dict] = {}
    for wl, g in df.groupby("workload"):
        for strat, h in g.groupby("strategy"):
            row = {"workload": wl, "strategy": strat, "n": len(h), "best_fixed": best[wl]["strategy"] == strat}
            for m in ("p95_ms", "p50_ms", "cpu_per_m", "cost", "throughput_rps", "max_backlog", "restarts", "recovery_s_total"):
                if len(h) >= 2:
                    s = summarize(h[m])
                    row.update({f"{m}_mean": s.mean, f"{m}_ci_low": s.ci_low, f"{m}_ci_high": s.ci_high})
            summary.append(row)
        ad = g[g.strategy == "adaptive"].set_index("seed")
        for metric in ("cost", "p95_ms", "cpu_per_m"):
            for fx in [s for s in g.strategy.unique() if s != "adaptive"]:
                f = g[g.strategy == fx].set_index("seed")
                seeds = sorted(set(ad.index) & set(f.index))
                if len(seeds) < 3:
                    continue
                r = paired_compare(ad.loc[seeds, metric], f.loc[seeds, metric])
                family.setdefault(metric, {})[(wl, fx)] = (r, len(seeds))

    for metric, res in family.items():
        adjusted = holm({k: r.p_value for k, (r, _) in res.items()})
        for (wl, fx), (r, n) in res.items():
            adj, rej = adjusted[(wl, fx)]
            tests.append({"workload": wl, "metric": metric, "family": "primary" if metric == "cost" else "secondary",
                          "family_size": len(res), "adaptive_vs": fx, "n_pairs": n, "test": r.test,
                          "mean_diff(adaptive-fixed)": r.mean_diff, "diff_ci_low": r.diff_ci[0], "diff_ci_high": r.diff_ci[1],
                          "p": r.p_value, "p_holm": adj, "significant": rej,
                          "effect": r.cohens_dz if r.test == "paired_t" else r.rank_biserial,
                          "effect_kind": "cohens_dz" if r.test == "paired_t" else "rank_biserial"})

    out = ROOT / "results"
    pd.DataFrame(summary).to_csv(out / "summary.csv", index=False)
    pd.DataFrame(tests).to_csv(out / "tests.csv", index=False)
    print(pd.DataFrame(summary)[["workload", "strategy", "n", "p95_ms_mean", "cpu_per_m_mean", "cost_mean"]].to_string(index=False))

    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        (out / "plots").mkdir(exist_ok=True)
        for wl, g in df.groupby("workload"):
            fig, ax = plt.subplots(figsize=(6, 4.5))
            for strat, h in g.groupby("strategy"):
                ax.scatter(h.cpu_per_m, h.p95_ms / 1000, label=strat, alpha=0.75)
            ax.set_xlabel("Spark CPU-seconds per 1M records")
            ax.set_ylabel("p95 event latency (s)")
            ax.set_title(f"Latency vs CPU - {wl} workload")
            ax.legend()
            fig.tight_layout()
            fig.savefig(out / "plots" / f"latency_vs_cpu_{wl}.png", dpi=150)
            plt.close(fig)
    except ImportError:
        pass


if __name__ == "__main__":
    main()
