"""Statistics for repeated runs (feedback item 4)."""
from __future__ import annotations

import math
from dataclasses import dataclass

import numpy as np
from scipy import stats as st


@dataclass
class Summary:
    n: int
    mean: float
    sd: float
    ci_low: float
    ci_high: float


def summarize(values, confidence: float = 0.95) -> Summary:
    x = np.asarray(values, dtype=float)
    n = len(x)
    if n < 2:
        raise ValueError("need at least 2 repeats for a confidence interval")
    mean, sd = float(x.mean()), float(x.std(ddof=1))
    half = st.t.ppf((1 + confidence) / 2, n - 1) * sd / math.sqrt(n)
    return Summary(n, mean, sd, mean - half, mean + half)


@dataclass
class PairedResult:
    test: str
    statistic: float
    p_value: float
    mean_diff: float
    diff_ci: tuple[float, float]
    cohens_dz: float
    rank_biserial: float   # matched-pairs rank-biserial r (effect size reported with Wilcoxon)


def rank_biserial(d) -> float:
    """Matched-pairs rank-biserial correlation: (R+ - R-) / (R+ + R-), zero differences dropped.
    +1 = every pair favours a (a > b), -1 = every pair favours b."""
    d = np.asarray(d, float)
    d = d[d != 0]
    if len(d) == 0:
        return 0.0
    ranks = st.rankdata(np.abs(d))
    pos, neg = ranks[d > 0].sum(), ranks[d < 0].sum()
    return float((pos - neg) / (pos + neg))


def paired_compare(a, b, normality_alpha: float = 0.05) -> PairedResult:
    """Compare paired samples (same seeds). Uses paired t-test when the
    differences look normal (Shapiro-Wilk), otherwise Wilcoxon signed-rank.
    Both effect sizes are always returned; report d_z with t and r with Wilcoxon."""
    a, b = np.asarray(a, float), np.asarray(b, float)
    if a.shape != b.shape or len(a) < 3:
        raise ValueError("need equal-length paired samples, n >= 3")
    d = a - b
    sd = d.std(ddof=1)
    dz = float(d.mean() / sd) if sd > 0 else 0.0
    rb = rank_biserial(d)
    s = summarize(d)
    ci = (s.ci_low, s.ci_high)
    normal = sd > 0 and st.shapiro(d).pvalue > normality_alpha
    if normal:
        r = st.ttest_rel(a, b)
        return PairedResult("paired_t", float(r.statistic), float(r.pvalue), s.mean, ci, dz, rb)
    if sd == 0:
        return PairedResult("none_identical", 0.0, 1.0, s.mean, ci, dz, rb)
    r = st.wilcoxon(a, b)
    return PairedResult("wilcoxon", float(r.statistic), float(r.pvalue), s.mean, ci, dz, rb)


def holm(p_values: dict[str, float], alpha: float = 0.05) -> dict[str, tuple[float, bool]]:
    """Holm-Bonferroni step-down. Returns {name: (adjusted_p, reject)}."""
    items = sorted(p_values.items(), key=lambda kv: kv[1])
    m, out, running, stop = len(items), {}, 0.0, False
    for i, (name, p) in enumerate(items):
        adj = min(1.0, max(running, (m - i) * p))
        running = adj
        reject = (not stop) and adj <= alpha
        stop = stop or not reject
        out[name] = (adj, reject)
    return out
