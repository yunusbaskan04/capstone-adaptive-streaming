"""Figures for the progress report that use data recorded before the pilot.

fig_v1_oscillation.png: the proposal's backlog/latency policy on a CONSTANT medium load (check run of
2026-11-15) switched 5 -> 2 -> 5 -> 2 s, because p95 latency follows the trigger it chose (K-008).
    PYTHONPATH=src python scripts/report_figures.py
"""
from __future__ import annotations

import json

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

from capstone.config import ROOT

INK, INK2, GRID, BLUE = "#191919", "#666666", "#e6e6e6", "#257de0"


def style(ax):
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    for s in ("left", "bottom"):
        ax.spines[s].set_color("#bbbbbb")
    ax.tick_params(colors=INK2, labelsize=7)
    ax.grid(axis="y", color=GRID, linewidth=0.6)
    ax.set_axisbelow(True)


def main() -> None:
    d = json.loads((ROOT / "runs" / "check_medium_adaptive_s101" / "samples.json").read_text())
    s = [x for x in d["samples"] if "trigger_s" in x]
    t = [x["t"] for x in s]
    trig = [x["trigger_s"] for x in s]
    t0 = min(b["start_s"] for b in d["batches"]) - s[0]["t"]
    bt = [(b["start_s"] - t0, b["p95_ms"] / 1000) for b in d["batches"] if b.get("p95_ms")]

    fig, (a1, a2) = plt.subplots(2, 1, figsize=(6.4, 3.1), sharex=True, gridspec_kw={"height_ratios": [1, 1.4]})
    a1.step(t, trig, where="post", color=BLUE, linewidth=2)
    a1.set_yticks([2, 5, 10])
    a1.set_ylim(0, 11)
    a1.set_ylabel("trigger (s)", fontsize=7.5, color=INK)
    for r in d["restarts"]:
        a1.annotate(f"{r['from_s']:g}→{r['to_s']:g} s", (r["t"], r["to_s"]), xytext=(5, 4 if r["to_s"] > r["from_s"] else -10), textcoords="offset points",
                    fontsize=6.5, color=INK2)
    a1.set_title("Proposal v1 policy on a constant medium load (12,800 records/s, check run 2026-11-15)",
                 fontsize=8, color=INK, loc="left")
    a2.plot([x for x, _ in bt], [y for _, y in bt], color=BLUE, linewidth=2, marker="o", markersize=2.5)
    a2.set_ylabel("batch p95 latency (s)", fontsize=7.5, color=INK)
    a2.set_xlabel("time since replay start (s)", fontsize=7.5, color=INK)
    for ax in (a1, a2):
        style(ax)
    fig.tight_layout()
    out = ROOT / "docs" / "progress_report" / "fig_v1_oscillation.png"
    fig.savefig(out, dpi=220)
    print(out)


if __name__ == "__main__":
    main()
