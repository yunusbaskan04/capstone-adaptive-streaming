"""Figures for the final report, from main-phase data (run after analyze.py and report_tables.py; host only).

    PYTHONPATH=src python scripts/final_figures.py   -> docs/final_report/fig_*.png
"""
from __future__ import annotations

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

from capstone.config import ROOT
from report_figures import BLUE, INK, INK2, style
from report_tables import W, load_samples, runs

OUT = ROOT / "docs" / "final_report"
# Fixed triggers get the three validated hues; adaptive strategies use ink plus their own marker shape.
MARK = {"fixed-2": dict(c="#257de0", marker="o"), "fixed-5": dict(c="#f47230", marker="o"), "fixed-10": dict(c="#00b894", marker="o"),
        "adaptive": dict(facecolors="none", edgecolors=INK, marker="D"), "adaptive-cpu": dict(c=INK, marker="^")}


def latency_vs_cpu(df):
    fig, axes = plt.subplots(1, 4, figsize=(11.2, 3.0))
    for ax, w in zip(axes, W):
        for s, m in MARK.items():
            g = df[(df.workload == w) & (df.strategy == s)]
            ax.scatter(g.cpu_per_m, g.p95_ms / 1000, s=26, alpha=.85, linewidths=1, label=s, **m)
        ax.set_title(w, fontsize=9, color=INK, loc="left")
        ax.set_xlabel("Spark CPU-s per 1M records", fontsize=7.5, color=INK)
        ax.set_xlim(left=0)
        ax.set_ylim(0, 15)
        style(ax)
    axes[0].set_ylabel("p95 latency (s)", fontsize=7.5, color=INK)
    h, l = axes[0].get_legend_handles_labels()
    fig.legend(h, l, loc="lower center", ncol=5, frameon=False, fontsize=8)
    fig.tight_layout(rect=(0, .07, 1, 1))
    fig.savefig(OUT / "fig_latency_vs_cpu.png", dpi=200)


def bursty_timeline(seeds=(108, 103)):
    fig, axes = plt.subplots(2, 2, figsize=(9.6, 3.6), sharex=True, sharey="row", gridspec_kw={"height_ratios": [1.3, 1]})
    for col, seed in enumerate(seeds):
        d = load_samples(f"main_bursty_adaptive-cpu_s{seed}")
        s = [x for x in d["samples"] if "trigger_s" in x and x["t"] <= 184]
        t = [x["t"] for x in s]
        a, b = axes[0][col], axes[1][col]
        a.fill_between(t, [x["rate"] / 1000 for x in s], step="pre", color=BLUE, alpha=.25, linewidth=0)
        a.step(t, [x["rate"] / 1000 for x in s], color=BLUE, linewidth=1.5)
        b.step(t, [x["trigger_s"] for x in s], where="post", color=INK, linewidth=2)
        for q in s:
            if q["rate"] > 16000:
                b.axvspan(q["t"] - 2, q["t"], color=BLUE, alpha=.18, linewidth=0)
        b.set_yticks([5, 10])
        b.set_ylim(3, 12)
        b.set_xlabel("time since replay start (s)", fontsize=7.5, color=INK)
        a.set_title(f"seed {seed}", fontsize=8.5, color=INK, loc="left")
        style(a), style(b)
    axes[0][0].set_ylabel("input rate\n(1,000 records/s)", fontsize=7.5, color=INK)
    axes[1][0].set_ylabel("trigger (s)", fontsize=7.5, color=INK)
    fig.tight_layout()
    fig.savefig(OUT / "fig_bursty_timeline.png", dpi=200)


def forest():
    t = pd.read_csv(ROOT / "results" / "tests.csv")
    panels = [("adaptive", "cost", "Primary: adaptive (weights 0.5 / 0.5)"), ("adaptive-cpu", "cost_cpu", "Secondary: adaptive-cpu (weights 0.3 / 0.7)")]
    fig, axes = plt.subplots(1, 2, figsize=(9.6, 2.9), sharey=True)
    for ax, (st, metric, title) in zip(axes, panels):
        for i, w in enumerate(W):
            for off, fx in ((-.14, "fixed-5"), (.14, "fixed-10")):
                r = t[(t.strategy == st) & (t.metric == metric) & (t.workload == w) & (t.vs == fx)].iloc[0]
                x, lo, hi = r["mean_diff(adaptive-fixed)"], r.diff_ci_low, r.diff_ci_high
                ax.errorbar(x, i + off, xerr=[[x - lo], [hi - x]], fmt="o", ms=6, lw=1.8, color=MARK[fx]["c"], label=f"vs {fx}" if i == 0 else None)
        ax.axvline(0, color=INK2, linewidth=1)
        ax.set_yticks(range(4), W)
        ax.set_title(title, fontsize=8.5, color=INK, loc="left")
        ax.set_xlabel("paired cost difference (adaptive - fixed); < 0 = adaptive cheaper", fontsize=7.5, color=INK)
        style(ax)
        ax.grid(axis="y", visible=False)
        ax.grid(axis="x", color="#e6e6e6", linewidth=.6)
    axes[0].invert_yaxis()
    axes[0].legend(frameon=False, fontsize=7.5, loc="lower left")
    fig.tight_layout()
    fig.savefig(OUT / "fig_cost_differences.png", dpi=200)


if __name__ == "__main__":
    latency_vs_cpu(runs("main"))
    bursty_timeline()
    forest()
