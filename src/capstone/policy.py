"""EWMA-based adaptive trigger policy.

Pure logic, no Spark dependency, so it can be unit-tested and reported as
pseudocode in the proposal (feedback item 6).
"""
from __future__ import annotations

from dataclasses import dataclass, field

# Configurations the policy may choose from. Same values as the fixed
# baselines, so the adaptive strategy gets no setting the fixed ones lack.
LOW_RESOURCE = "LOW_RESOURCE"
NORMAL = "NORMAL"
HIGH_CAPACITY = "HIGH_CAPACITY"

# 2 s, not 1 s: on the experiment machine a batch takes ~1.35 s, so a 1 s trigger
# cannot run at its nominal interval (Lab 3, 2026-11-15).
DEFAULT_TRIGGERS = {LOW_RESOURCE: 10.0, NORMAL: 5.0, HIGH_CAPACITY: 2.0}


class Ewma:
    """EWMA_t = alpha * x_t + (1 - alpha) * EWMA_{t-1}; first sample seeds it."""

    def __init__(self, alpha: float):
        if not 0.0 < alpha <= 1.0:
            raise ValueError("alpha must be in (0, 1]")
        self.alpha = alpha
        self.value: float | None = None

    def update(self, x: float) -> float:
        self.value = x if self.value is None else self.alpha * x + (1 - self.alpha) * self.value
        return self.value


@dataclass
class PolicyParams:
    alpha: float = 0.5
    backlog_high: float = 50_000      # records; frozen after pilot
    backlog_low: float = 5_000
    latency_high_ms: float = 8_000    # p95 latency; frozen after pilot
    latency_low_ms: float = 3_000
    cooldown_s: float = 30.0
    triggers: dict = field(default_factory=lambda: dict(DEFAULT_TRIGGERS))

    def validate(self) -> None:
        # Hysteresis: the "go up" thresholds must sit above the "go down" ones.
        if self.backlog_low >= self.backlog_high:
            raise ValueError("backlog_low must be < backlog_high")
        if self.latency_low_ms >= self.latency_high_ms:
            raise ValueError("latency_low_ms must be < latency_high_ms")
        if self.cooldown_s < 0:
            raise ValueError("cooldown_s must be >= 0")


@dataclass
class Decision:
    config: str
    trigger_s: float
    switched: bool
    reason: str


class AdaptivePolicy:
    """Chooses a configuration from smoothed backlog and latency.

    every monitoring interval:
        update EWMA of arrival_rate, backlog, p95 latency
        if cooldown active: keep current
        elif backlog > high or latency > high: HIGH_CAPACITY
        elif backlog < low and latency < low:  LOW_RESOURCE
        else: NORMAL
    """

    def __init__(self, params: PolicyParams, start_config: str = NORMAL, now: float = 0.0):
        params.validate()
        self.p = params
        self.current = start_config
        self.last_switch = now
        self.rate = Ewma(params.alpha)
        self.backlog = Ewma(params.alpha)
        self.latency = Ewma(params.alpha)

    def observe(self, now: float, arrival_rate: float, backlog: float, p95_latency_ms: float | None) -> Decision:
        self.rate.update(arrival_rate)
        b = self.backlog.update(backlog)
        # Before the first batch commits there is no latency sample yet.
        lat = self.latency.update(p95_latency_ms) if p95_latency_ms is not None else (self.latency.value or 0.0)

        if now - self.last_switch < self.p.cooldown_s:
            return self._keep("cooldown")

        if b > self.p.backlog_high or lat > self.p.latency_high_ms:
            target, why = HIGH_CAPACITY, "backlog/latency above high threshold"
        elif b < self.p.backlog_low and lat < self.p.latency_low_ms:
            target, why = LOW_RESOURCE, "backlog and latency below low threshold"
        else:
            target, why = NORMAL, "between thresholds"

        if target == self.current:
            return self._keep(why)
        self.current = target
        self.last_switch = now
        return Decision(target, self.p.triggers[target], True, why)

    def _keep(self, why: str) -> Decision:
        return Decision(self.current, self.p.triggers[self.current], False, why)


# --- Rate-band policy (2026-12-05, replaces the backlog/latency signals for the experiments) ---------------
# Pilot finding: backlog (~ rate x (trigger + batch time)) and p95 latency (~ trigger + batch time) are driven by
# the trigger the policy itself chose (Lab 3: p95 3.4 / 6.2 / 10.9 s for 2 / 5 / 10 s at the same load). A policy
# that reads them as "load" oscillates: switching to 10 s raises latency, which looks like overload. The rate-band
# policy uses two signals that do not depend on the current trigger:
#   load   = arrival rate into Kafka (records/s, from high-watermark deltas)
#   stress = latency excess = batch p95 - current trigger (queueing + processing delay beyond the trigger itself)

@dataclass
class RateBandParams:
    alpha: float = 0.5
    rate_low: float = 6_400           # band boundaries (records/s); frozen after pilot
    rate_high: float = 16_900
    hysteresis: float = 0.15          # leave a band only when the rate is 15 % beyond its boundary
    band_triggers: list = field(default_factory=lambda: [10.0, 5.0, 2.0])   # trigger for low / mid / high band
    excess_high_ms: float = 4_000     # overload guard: EWMA(p95 - trigger) above this -> guard_trigger
    guard_trigger: float = 2.0        # fastest trigger of the compared set (K-006), NOT min(band_triggers):
                                      # the bands can all map to the same trigger (pilot B v1 bug)
    cooldown_s: float = 30.0
    signal: str = "rate"

    def validate(self) -> None:
        if not 0 < self.rate_low < self.rate_high:
            raise ValueError("need 0 < rate_low < rate_high")
        if not 0 <= self.hysteresis < 1:
            raise ValueError("hysteresis must be in [0, 1)")
        if len(self.band_triggers) != 3 or min(self.band_triggers) <= 0:
            raise ValueError("band_triggers needs three positive triggers (low, mid, high band)")
        if self.excess_high_ms <= 0 or self.cooldown_s < 0:
            raise ValueError("excess_high_ms must be > 0 and cooldown_s >= 0")
        if not 0 < self.guard_trigger <= min(self.band_triggers):
            raise ValueError("guard_trigger must be > 0 and not slower than any band trigger")


BANDS = ["BAND_LOW", "BAND_MID", "BAND_HIGH"]


class RateBandPolicy:
    """every monitoring interval:
        ewma_rate   <- arrival rate
        ewma_excess <- (batch p95 - trigger), only when a NEW batch committed
        band        <- move up if ewma_rate > boundary*(1+h), down if < boundary*(1-h)   (hysteresis)
        if cooldown active: keep current
        elif ewma_excess > excess_high: guard_trigger (fastest)    (overload guard)
        else: trigger of the band (chosen per load level in the pilot)
    """

    def __init__(self, params: RateBandParams, start_band: int = 1, now: float = 0.0):
        params.validate()
        self.p = params
        self.band = start_band
        self.config = BANDS[start_band]
        self.trigger = float(params.band_triggers[start_band])
        self.last_switch = now
        self.rate = Ewma(params.alpha)
        self.excess = Ewma(params.alpha)

    def _band_for(self, r: float) -> int:
        b, (lo, hi), h = self.band, (self.p.rate_low, self.p.rate_high), self.p.hysteresis
        bounds = [lo, hi]
        while b < 2 and r > bounds[b] * (1 + h):
            b += 1
        while b > 0 and r < bounds[b - 1] * (1 - h):
            b -= 1
        return b

    def observe(self, now: float, arrival_rate: float, p95_latency_ms: float | None) -> Decision:
        r = self.rate.update(arrival_rate)
        if p95_latency_ms is not None:
            self.excess.update(p95_latency_ms - self.trigger * 1000)
        self.band = self._band_for(r)
        if now - self.last_switch < self.p.cooldown_s:
            return Decision(self.config, self.trigger, False, "cooldown")
        if (self.excess.value or 0) > self.p.excess_high_ms:
            target, cfg, why = float(self.p.guard_trigger), "GUARD", "latency excess above overload guard"
        else:
            target, cfg, why = float(self.p.band_triggers[self.band]), BANDS[self.band], f"arrival rate in {BANDS[self.band]}"
        if target == self.trigger:
            self.config = cfg
            return Decision(cfg, target, False, why)
        self.config, self.trigger, self.last_switch = cfg, target, now
        return Decision(cfg, target, True, why)


def make_policy(params: dict, now: float = 0.0):
    """Build the policy named by params['signal'] ('rate' = rate-band, default; 'backlog' = proposal v1)."""
    params = dict(params)
    if params.get("signal", "rate") == "rate":
        return RateBandPolicy(RateBandParams(**params), now=now)
    params.pop("signal", None)
    return AdaptivePolicy(PolicyParams(**params), start_config=NORMAL, now=now)
