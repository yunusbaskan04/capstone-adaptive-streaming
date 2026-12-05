"""Summarise pilot stage A (fixed triggers) WITHOUT freezing anything.

Outputs (results/pilot/):
  fixed_summary.csv     per workload x strategy: valid runs, median/mean+CI of p95, CPU, throughput, backlog
  best_fixed_preview.csv  which fixed trigger the frozen-selection rule WOULD pick now (cost.select_best_fixed)
  signal_distributions.csv  backlog and batch-p95 percentiles per workload x strategy (input for thresholds)
  latency_vs_cpu.png    one panel per workload, one point per run
Runs on the host (pandas/matplotlib), no Spark needed:
    PYTHONPATH=src python scripts/pilot_summary.py
"""
from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd

from capstone.config import ROOT
from capstone.cost import select_best_fixed
from capstone.stats import summarize

ORDER_W = ["low", "medium", "high", "bursty"]
ORDER_S = ["fixed-2", "fixed-5", "fixed-10"]


def load_runs() -> pd.DataFrame:
    rows = [json.loads(l) for l in (ROOT / "results" / "runs.jsonl").read_text(encoding="utf-8").splitlines() if l.strip()]
    df = pd.DataFrame(rows)
    return df[(df.phase == "pilot") & df.strategy.str.startswith("fixed")].copy()


def ci(x) -> tuple[float, float, float]:
    x = list(x)
    if len(x) < 2:
        return (float(np.mean(x)) if x else float("nan"), float("nan"), float("nan"))
    s = summarize(x)
    return s.mean, s.ci_low, s.ci_high


def signals(run_id: str) -> dict | None:
    """Backlog samples while the replay was running and per-batch p95 latency from the run's samples.json."""
    p = ROOT / "runs" / run_id / "samples.json"
    if not p.exists():
        return None
    d = json.loads(p.read_text(encoding="utf-8"))
    backlog = [s["backlog"] for s in d["samples"] if "backlog" in s]
    p95 = [b["p95_ms"] for b in d["batches"] if b.get("p95_ms")]
    durs = [b["dur_s"] for b in d["batches"] if b.get("commit_ms")]
    return {"backlog": backlog, "p95": p95, "dur": durs}


def main() -> None:
    out = ROOT / "results" / "pilot"
    out.mkdir(parents=True, exist_ok=True)
    df = load_runs()
    if df.empty:
        raise SystemExit("no pilot fixed runs yet")
    print(f"pilot stage A: {len(df)} runs, {int(df.valid.sum())} valid, {int((~df.valid).sum())} invalid")

    summ, sig, best = [], [], []
    for w in ORDER_W:
        cand = {}
        for s in ORDER_S:
            g = df[(df.workload == w) & (df.strategy == s)]
            v = g[g.valid]
            if g.empty:
                continue
            row = {"workload": w, "strategy": s, "runs": len(g), "valid": len(v), "n_records": int(g.n_records.median())}
            for m in ("p95_ms", "p50_ms", "cpu_per_m", "throughput_rps", "max_backlog", "drain_s"):
                mean, lo, hi = ci(v[m].dropna())
                row.update({f"{m}_median": float(v[m].median()) if len(v) else float("nan"),
                            f"{m}_mean": mean, f"{m}_ci_low": lo, f"{m}_ci_high": hi})
            if len(v):
                cv = v.cpu_per_m.std(ddof=1) / v.cpu_per_m.mean() * 100 if len(v) > 1 else float("nan")
                row["cpu_cv_pct"] = cv
                cand[s] = (float(v.p95_ms.median()), float(v.cpu_per_m.median()))
            summ.append(row)

            bl, p95, dur = [], [], []
            for rid in v.run_id:
                x = signals(rid)
                if x:
                    bl += x["backlog"]; p95 += x["p95"]; dur += x["dur"]
            if bl:
                q = np.percentile(bl, [25, 50, 75, 90, 95])
                l = np.percentile(p95, [25, 50, 75, 90, 95]) if p95 else [np.nan] * 5
                sig.append({"workload": w, "strategy": s, "samples": len(bl),
                            **{f"backlog_p{k}": float(v_) for k, v_ in zip((25, 50, 75, 90, 95), q)},
                            **{f"batch_p95_ms_p{k}": float(v_) for k, v_ in zip((25, 50, 75, 90, 95), l)},
                            "batch_dur_s_median": float(np.median(dur)) if dur else np.nan})
        if cand:
            b = select_best_fixed(cand)
            best.append({"workload": w, "best_fixed": b, "p95_ref_ms": cand[b][0], "cpu_ref": cand[b][1],
                         "candidates": "; ".join(f"{k}: p95 {v[0] / 1000:.1f}s, CPU {v[1]:.0f}" for k, v in cand.items())})

    pd.DataFrame(summ).to_csv(out / "fixed_summary.csv", index=False)
    pd.DataFrame(sig).to_csv(out / "signal_distributions.csv", index=False)
    pd.DataFrame(best).to_csv(out / "best_fixed_preview.csv", index=False)
    s = pd.DataFrame(summ)
    print(s[["workload", "strategy", "valid", "p95_ms_median", "cpu_per_m_median", "cpu_cv_pct", "max_backlog_median"]]
          .to_string(index=False, float_format=lambda x: f"{x:,.1f}"))
    print(pd.DataFrame(best)[["workload", "best_fixed", "candidates"]].to_string(index=False))

    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    colors = {"fixed-2": "#257de0", "fixed-5": "#f47230", "fixed-10": "#00b894"}   # validated categorical slots 1-3
    ws = [w for w in ORDER_W if w in set(df.workload)]
    fig, axes = plt.subplots(1, len(ws), figsize=(3.1 * len(ws), 2.9), squeeze=False)
    for ax, w in zip(axes[0], ws):
        for s_ in ORDER_S:
            h = df[(df.workload == w) & (df.strategy == s_) & df.valid]
            ax.scatter(h.cpu_per_m, h.p95_ms / 1000, s=22, alpha=.85, color=colors[s_], label=s_)
        ax.set_title(f"{w} workload", fontsize=9)
        ax.set_xlabel("Spark CPU-s per 1M records", fontsize=8)
        ax.tick_params(labelsize=7)
        ax.grid(alpha=.3)
    axes[0][0].set_ylabel("p95 latency (s)", fontsize=8)
    axes[0][-1].legend(fontsize=7, frameon=False)
    fig.tight_layout()
    fig.savefig(out / "latency_vs_cpu.png", dpi=200)
    print(f"-> {out}")


if __name__ == "__main__":
    main()
