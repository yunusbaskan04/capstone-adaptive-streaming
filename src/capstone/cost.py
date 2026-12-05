"""Cost model fixed before the experiments (feedback item 5).

Cost = w_lat * (p95 / p95_ref) + w_cpu * (cpu_per_m / cpu_ref)
The reference is the best fixed configuration for the workload, chosen in the
pilot with the same formula and then frozen. Cost < 1 means better than it.
"""
from __future__ import annotations

import math


def cpu_per_million(cpu_seconds: float, processed_records: int) -> float:
    if processed_records <= 0:
        raise ValueError("processed_records must be > 0")
    return cpu_seconds / processed_records * 1_000_000


def composite_cost(p95_ms: float, cpu_per_m: float, p95_ref_ms: float, cpu_ref: float,
                   w_lat: float = 0.5, w_cpu: float = 0.5) -> float:
    if p95_ref_ms <= 0 or cpu_ref <= 0:
        raise ValueError("references must be > 0")
    if not math.isclose(w_lat + w_cpu, 1.0):
        raise ValueError("weights must sum to 1")
    return w_lat * (p95_ms / p95_ref_ms) + w_cpu * (cpu_per_m / cpu_ref)


def select_best_fixed(candidates: dict[str, tuple[float, float]], w_lat: float = 0.5, w_cpu: float = 0.5) -> str:
    """Pick the best fixed config from pilot medians {name: (p95_ms, cpu_per_m)}.

    No reference exists yet, so each metric is normalised by the geometric mean
    over the candidates (scale-free and order-independent); lowest cost wins.
    """
    if not candidates:
        raise ValueError("no candidates")
    gl = math.exp(sum(math.log(v[0]) for v in candidates.values()) / len(candidates))
    gc = math.exp(sum(math.log(v[1]) for v in candidates.values()) / len(candidates))
    return min(candidates, key=lambda k: composite_cost(candidates[k][0], candidates[k][1], gl, gc, w_lat, w_cpu))
