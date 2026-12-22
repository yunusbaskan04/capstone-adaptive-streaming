"""Fill docs/final_report/final_report.template.html with the current result tables.

    PYTHONPATH=src python scripts/build_report.py   -> docs/final_report/final_report.html

Run after analyze.py, report_tables.py and final_figures.py. Numbers inside prose sentences are NOT generated:
re-read the text whenever the data change.
"""
from __future__ import annotations

import re

import pandas as pd

from capstone.config import ROOT
from report_tables import F, W, runs

DOC, REP = ROOT / "docs" / "final_report", ROOT / "results" / "report"
S = F + ["adaptive", "adaptive-cpu"]


def table(head, rows) -> str:
    def cell(c: str) -> str:
        numeric = re.match(r"^[+−&\d]", c) and not re.search(r"[a-z]{3}", c)
        return f'<td class="n">{c}</td>' if numeric else f"<td>{c}</td>"
    return ("<table><tr>" + "".join(f"<th>{h}</th>" for h in head) + "</tr>\n"
            + "\n".join("<tr>" + "".join(cell(str(c)) for c in r) + "</tr>" for r in rows) + "</table>")


def signed(x, d=3) -> str:
    return f"{x:+.{d}f}".replace("-", "−")


def pval(p) -> str:
    return "&lt;0.001" if p < .001 else f"{p:.3f}"


def main() -> None:
    mn = runs("main")

    def csv(name):
        return pd.read_csv(REP / f"{name}.csv")

    summ = pd.read_csv(ROOT / "results" / "summary.csv").set_index(["workload", "strategy"])
    tests = pd.read_csv(ROOT / "results" / "tests.csv")
    n = mn.groupby(["workload", "strategy"]).size()
    assert n.nunique() == 1, "cells have different numbers of seeds"
    v = {"N_VALID": len(mn), "N_SEEDS": n.iloc[0], "N_RECORDS": f"{mn.n_records.sum() / 1e6:.1f}"}

    p = csv("pilot_spread").set_index(["workload", "strategy"])

    def rng(w, s, m, k, d):
        return " / ".join(f"{p.loc[(w, s), f'{m}_{q}'] / k:.{d}f}" for q in ("min", "median", "max"))

    v["PILOT_SPREAD"] = table(["Workload", "p95 (s), 2 s", "p95, 5 s", "p95, 10 s", "CPU-s per 1M, 2 s", "CPU, 5 s", "CPU, 10 s"],
                              [[w] + [rng(w, s, "p95_ms", 1000, 2) for s in F] + [rng(w, s, "cpu_per_m", 1, 0) for s in F] for w in W])

    sources = (("pilot", "pilot A"), ("main", "main"))
    g = csv("weights").set_index(["phase", "w_latency", "workload"]).best.str.replace("fixed-", "") + " s"
    v["WEIGHTS"] = table(["Weights (latency / CPU)", "Data"] + W,
                         [[f"{a} / {1 - a:.1f}", lab] + [g[(ph, a, w)] for w in W] for a in (.3, .5, .7) for ph, lab in sources])

    a = csv("alpha_metrics").set_index(["strategy", "workload"])
    v["ALPHA"] = table(["α"] + [f"{w}: p95 (s) / CPU" for w in W] + ["Restarts (20 runs)"],
                       [[x] + [f"{a.loc[(f'adaptive-a{x}', w), 'p95'] / 1000:.2f} / {a.loc[(f'adaptive-a{x}', w), 'cpu']:.0f}" for w in W]
                        + [a.loc[f"adaptive-a{x}"].restarts.sum()] for x in ("0.2", "0.5", "0.8")])

    k = csv("guard_check").set_index(["phase", "workload", "alpha"])
    v["GUARD"] = table(["Fixed 5 s runs", "Workload", "Batches", "Raw excess above", "EWMA above, α = 0.2", "α = 0.5", "α = 0.8"],
                       [[lab, w] + [k.loc[(ph, w, .2), c] for c in ("batches", "raw_above")] + [k.loc[(ph, w, x), "ewma_above"] for x in (.2, .5, .8)]
                        for ph, lab in sources for w in W])

    def ci(r, m, q, d):
        return f"{r[m + '_mean'] / q:.{d}f} ± {(r[m + '_ci_high'] - r[m + '_mean']) / q:.{d}f}"

    v["MAIN"] = table(["Workload", "Strategy", "p50 (s)", "p95 (s)", "CPU-s per 1M", "Records/s", "Cost A", "Cost B"],
                      [[w, s, f"{r.p50_ms_mean / 1000:.2f}", ci(r, "p95_ms", 1000, 2), ci(r, "cpu_per_m", 1, 1), f"{r.throughput_rps_mean:,.0f}",
                        ci(r, "cost", 1, 3), ci(r, "cost_cpu", 1, 3)] for w in W for s in S for r in [summ.loc[(w, s)]]])

    def comp(st, metric):
        t = tests[(tests.strategy == st) & (tests.metric == metric)].set_index(["workload", "vs"])
        rows = []
        for w in W:
            for s in F:
                r = t.loc[(w, s)]
                d = r["mean_diff(adaptive-fixed)"]
                eff = "d<sub>z</sub>" if r.effect_kind == "cohens_dz" else "r"
                rows.append([w, s, signed(d), f"{signed(r.diff_ci_low)} … {signed(r.diff_ci_high)}",
                             "paired t" if r.test == "paired_t" else "Wilcoxon", pval(r.p_holm), f"{eff} = {signed(r.effect, 2)}",
                             "not significant" if not r.significant else "adaptive lower" if d < 0 else "<b>adaptive higher</b>"])
        return table(["Workload", "vs", "Mean cost difference", "95% CI", "Test", "p (Holm)", "Effect size", "Result"], rows)

    v["PRIMARY"], v["SECONDARY"] = comp("adaptive", "cost"), comp("adaptive-cpu", "cost_cpu")

    b = csv("policy_behaviour")
    v["BEHAVIOUR"] = table(["Strategy", "Workload", "Runs with a switch", "Restarts (total)", "Guard fired", "Mean time at 2 / 5 / 10 s"],
                           [[s, w, f"{(x.restarts > 0).sum()} of {len(x)}", x.restarts.sum(), x.guard_fired.sum(),
                             " / ".join(f"{100 * x[f'share_{q}s'].mean():.0f}%" for q in (2, 5, 10))]
                            for s in S[3:] for w in W for x in [b[(b.strategy == s) & (b.workload == w)]]])

    sp = csv("switched_split")
    sp = sp[(sp.vs == "fixed-5") & (sp.n > 0) & (sp.subset != "all")]
    v["SPLIT"] = table(["Workload", "adaptive-cpu runs", "n", "Δ p95 (s)", "Δ CPU-s per 1M", "Δ Cost B"],
                       [[r.workload, r.subset.replace("_", " "), r.n, signed(r.d_p95_ms / 1000, 2), signed(r.d_cpu_per_m, 1), signed(r.d_cost_cpu)]
                        for r in sp.itertuples()])

    r = csv("restarts")
    v |= {"N_RESTARTS": len(r), "RS_MEAN": f"{r.restart_s.mean():.2f}", "REC_MEAN": f"{r.recovery_s.mean():.1f}",
          "REC_MIN": f"{r.recovery_s.min():.1f}", "REC_MAX": f"{r.recovery_s.max():.1f}"}

    html = (DOC / "final_report.template.html").read_text(encoding="utf-8")
    html = re.sub(r"\{\{(\w+)\}\}", lambda m: str(v[m[1]]), html)
    (DOC / "final_report.html").write_text(html, encoding="utf-8")
    print("wrote docs/final_report/final_report.html")


if __name__ == "__main__":
    main()
