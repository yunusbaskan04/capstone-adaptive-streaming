"""Workload profiles as fractions of the measured sustainable capacity R.

The seed controls Poisson inter-arrival jitter and the burst phase, so the same
(workload, seed) pair gives every strategy an identical arrival schedule.
"""
from __future__ import annotations

import numpy as np

STEADY = {"low": 0.10, "medium": 0.40, "high": 0.70}
BURSTY = {"base": 0.10, "peak": 0.90, "period_s": 60.0, "burst_s": 15.0}


def rate_fraction(profile: str, t: float, phase: float = 0.0, bursty: dict | None = None,
                  steady: dict | None = None) -> float:
    s = steady or STEADY
    if profile in s:
        return float(s[profile])
    if profile == "full":           # capacity search: exactly R
        return 1.0
    if profile == "bursty":
        b = bursty or BURSTY
        return b["peak"] if ((t + phase) % b["period_s"]) < b["burst_s"] else b["base"]
    raise ValueError(f"unknown workload profile: {profile}")


def _offsets(profile, capacity_rps, seed, bursty, steady):
    """Infinite generator of send offsets (seconds). Same seed -> same sequence."""
    if capacity_rps <= 0:
        raise ValueError("capacity_rps must be > 0")
    rng = np.random.default_rng(seed)
    b = bursty or BURSTY
    phase = float(rng.uniform(0, b["period_s"])) if profile == "bursty" else 0.0
    t = 0.0
    while True:
        yield t
        t += rng.exponential(1.0 / (capacity_rps * rate_fraction(profile, t, phase, b, steady)))


def send_schedule(profile: str, n_records: int, capacity_rps: float, seed: int,
                  bursty: dict | None = None, steady: dict | None = None) -> np.ndarray:
    """Send offsets in seconds from replay start for each of n records (non-decreasing)."""
    gen = _offsets(profile, capacity_rps, seed, bursty, steady)
    return np.fromiter((next(gen) for _ in range(n_records)), dtype=float, count=n_records)


def schedule_for_duration(profile: str, seconds: float, capacity_rps: float, seed: int,
                          bursty: dict | None = None, steady: dict | None = None) -> np.ndarray:
    """All send offsets before `seconds`. Its length n is the run's record count, and
    send_schedule(..., n, ...) with the same seed returns exactly the same offsets."""
    out = []
    for t in _offsets(profile, capacity_rps, seed, bursty, steady):
        if t >= seconds:
            break
        out.append(t)
    return np.asarray(out)
