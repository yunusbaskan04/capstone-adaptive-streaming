"""Tests for the pure-Python parts (no Spark/Kafka needed).

    python -m unittest discover -s tests -v      (with PYTHONPATH=src)
"""
import unittest

import numpy as np

from capstone.correctness import aggregates_match, check_id_list
from capstone.cost import composite_cost, cpu_per_million, select_best_fixed
from capstone.policy import HIGH_CAPACITY, LOW_RESOURCE, NORMAL, AdaptivePolicy, Ewma, PolicyParams
from capstone.stats import holm, paired_compare, summarize
from capstone.workloads import rate_fraction, send_schedule


class EwmaTest(unittest.TestCase):
    def test_example_from_docs(self):
        e = Ewma(0.2)
        e.update(100)
        self.assertAlmostEqual(e.update(900), 260.0)

    def test_bad_alpha(self):
        with self.assertRaises(ValueError):
            Ewma(0)


class PolicyTest(unittest.TestCase):
    def params(self, **kw):
        base = dict(alpha=1.0, backlog_high=1000, backlog_low=100, latency_high_ms=5000, latency_low_ms=1000, cooldown_s=30)
        base.update(kw)
        return PolicyParams(**base)

    def test_switches_up_and_down(self):
        p = AdaptivePolicy(self.params(), NORMAL, now=0)
        d = p.observe(40, 500, 5000, 2000)
        self.assertEqual((d.config, d.trigger_s, d.switched), (HIGH_CAPACITY, 2.0, True))
        d = p.observe(80, 10, 10, 500)
        self.assertEqual((d.config, d.trigger_s), (LOW_RESOURCE, 10.0))

    def test_cooldown_blocks_switch(self):
        p = AdaptivePolicy(self.params(), NORMAL, now=0)
        p.observe(40, 500, 5000, 2000)          # switch at t=40
        d = p.observe(50, 10, 10, 500)          # 10 s later: still in cooldown
        self.assertFalse(d.switched)
        self.assertEqual(d.config, HIGH_CAPACITY)

    def test_hysteresis_band_keeps_normal(self):
        p = AdaptivePolicy(self.params(), NORMAL, now=0)
        d = p.observe(40, 100, 500, 3000)       # between low and high thresholds
        self.assertFalse(d.switched)
        self.assertEqual(d.config, NORMAL)

    def test_ewma_ignores_single_spike(self):
        p = AdaptivePolicy(self.params(alpha=0.2), NORMAL, now=0)
        p.observe(31, 100, 500, 3000)
        d = p.observe(32, 100, 3500, 3000)      # big spike: EWMA = 0.2*3500 + 0.8*500 = 1100 > 1000
        d2 = AdaptivePolicy(self.params(alpha=0.2), NORMAL, now=0)
        d2.observe(31, 100, 500, 3000)
        self.assertTrue(d.switched)
        self.assertFalse(d2.observe(32, 100, 2000, 3000).switched)   # 0.2*2000 + 0.8*500 = 800 < 1000: ignored

    def test_invalid_thresholds(self):
        with self.assertRaises(ValueError):
            AdaptivePolicy(self.params(backlog_low=2000))


class CostTest(unittest.TestCase):
    def test_doc_example(self):
        self.assertAlmostEqual(composite_cost(0.8, 1.1, 1.0, 1.0), 0.95)

    def test_cpu_per_million(self):
        self.assertAlmostEqual(cpu_per_million(120, 2_000_000), 60.0)

    def test_best_fixed_balanced(self):
        cand = {"fixed-1": (1500, 120), "fixed-5": (3000, 90), "fixed-10": (5000, 75)}
        self.assertEqual(select_best_fixed(cand), "fixed-1")
        cand = {"fixed-1": (1500, 400), "fixed-5": (1700, 90), "fixed-10": (5000, 75)}
        self.assertEqual(select_best_fixed(cand), "fixed-5")

    def test_weights_change_best_fixed(self):
        # pilot A medians, low workload (p95 ms, CPU-s per 1M): equal weights pick 5 s,
        # the CPU-weighted secondary scenario (K-009) picks 10 s
        cand = {"fixed-2": (4090, 643.7), "fixed-5": (6408, 296.2), "fixed-10": (11222, 166.3)}
        self.assertEqual(select_best_fixed(cand), "fixed-5")
        self.assertEqual(select_best_fixed(cand, 0.3, 0.7), "fixed-10")

    def test_weights_must_sum_to_one(self):
        with self.assertRaises(ValueError):
            composite_cost(1, 1, 1, 1, 0.6, 0.6)


class StatsTest(unittest.TestCase):
    def test_ci_contains_mean(self):
        s = summarize([1.5, 1.6, 1.4, 1.7, 1.5, 1.6, 1.5, 1.4, 1.6, 1.5])
        self.assertAlmostEqual(s.mean, 1.53)
        self.assertLess(s.ci_low, s.mean)
        self.assertGreater(s.ci_high, s.mean)

    def test_paired_detects_clear_difference(self):
        rng = np.random.default_rng(0)
        base = rng.normal(1.8, 0.1, 10)
        r = paired_compare(base - 0.3 + rng.normal(0, 0.02, 10), base)
        self.assertLess(r.p_value, 0.01)
        self.assertLess(r.mean_diff, 0)

    def test_rank_biserial(self):
        from capstone.stats import rank_biserial
        self.assertAlmostEqual(rank_biserial([1, 2, 3]), 1.0)
        self.assertAlmostEqual(rank_biserial([-1, -2, -3]), -1.0)
        self.assertAlmostEqual(rank_biserial([1, -1, 0]), 0.0)

    def test_holm(self):
        out = holm({"a": 0.01, "b": 0.04, "c": 0.03})
        self.assertAlmostEqual(out["a"][0], 0.03)
        self.assertAlmostEqual(out["c"][0], 0.06)
        self.assertTrue(out["a"][1])
        self.assertFalse(out["c"][1])
        self.assertFalse(out["b"][1])


class WorkloadTest(unittest.TestCase):
    def test_same_seed_same_schedule(self):
        a = send_schedule("bursty", 2000, 1000, 101)
        b = send_schedule("bursty", 2000, 1000, 101)
        c = send_schedule("bursty", 2000, 1000, 102)
        self.assertTrue(np.array_equal(a, b))
        self.assertFalse(np.array_equal(a, c))

    def test_steady_rate_close_to_target(self):
        s = send_schedule("medium", 20000, 1000, 1)       # 0.4 * 1000 = 400 rec/s
        self.assertAlmostEqual(len(s) / s[-1], 400, delta=20)

    def test_duration_schedule_matches_count_schedule(self):
        from capstone.workloads import schedule_for_duration
        d = schedule_for_duration("bursty", 30, 1000, 7)
        self.assertTrue(d[-1] < 30)
        self.assertTrue(np.array_equal(d, send_schedule("bursty", len(d), 1000, 7)))   # replay re-derives the same offsets

    def test_bursty_alternates(self):
        self.assertEqual(rate_fraction("bursty", 5), 0.9)
        self.assertEqual(rate_fraction("bursty", 30), 0.1)


class CorrectnessTest(unittest.TestCase):
    def test_detects_missing_and_duplicates(self):
        r = check_id_list(5, [0, 1, 1, 3, 4])
        self.assertEqual((r.missing, r.duplicates, r.ok), (1, 1, False))
        self.assertTrue(check_id_list(3, [2, 0, 1]).ok)

    def test_aggregates(self):
        self.assertTrue(aggregates_match({"1": (2, 10.0)}, {"1": (2, 10.0)}))
        self.assertFalse(aggregates_match({"1": (2, 10.0)}, {"1": (3, 10.0)}))


if __name__ == "__main__":
    unittest.main()


class RateBandPolicyTest(unittest.TestCase):
    def policy(self, **kw):
        from capstone.policy import RateBandParams, RateBandPolicy
        base = dict(alpha=1.0, rate_low=6000, rate_high=17000, hysteresis=0.15, band_triggers=[10, 5, 2],
                    excess_high_ms=4000, cooldown_s=30)
        base.update(kw)
        return RateBandPolicy(RateBandParams(**base))

    def test_low_rate_goes_to_low_band_trigger(self):
        d = self.policy().observe(40, 3000, 6000)         # healthy at 5 s (excess 1 s), low rate -> 10 s
        self.assertEqual((d.trigger_s, d.switched), (10.0, True))

    def test_long_trigger_latency_is_not_overload(self):
        p = self.policy()
        p.observe(40, 3000, None)                          # -> 10 s
        d = p.observe(80, 3000, 11500)                     # p95 11.5 s at a 10 s trigger = excess 1.5 s: healthy
        self.assertEqual((d.trigger_s, d.switched), (10.0, False))

    def test_high_rate_and_guard(self):
        p = self.policy()
        self.assertEqual(p.observe(40, 25000, None).trigger_s, 2.0)
        q = self.policy()
        d = q.observe(40, 10000, 5000 + 6000)             # mid band, but excess 6 s > guard
        self.assertEqual((d.config, d.trigger_s), ("GUARD", 2.0))

    def test_guard_uses_fastest_trigger_even_if_all_bands_equal(self):
        # pilot B v1 bug: the guard took min(band_triggers); with [5, 5, 5] it never left 5 s
        d = self.policy(band_triggers=[5, 5, 5], guard_trigger=2.0).observe(40, 10000, 5000 + 6000)
        self.assertEqual((d.config, d.trigger_s, d.switched), ("GUARD", 2.0, True))

    def test_guard_trigger_must_not_be_slower_than_bands(self):
        with self.assertRaises(ValueError):
            self.policy(band_triggers=[5, 5, 5], guard_trigger=10.0)

    def test_hysteresis_keeps_band_near_boundary(self):
        p = self.policy()                                  # starts in mid band
        self.assertFalse(p.observe(40, 6000 * 0.9, None).switched)   # inside the 15 % margin: stay
        self.assertTrue(p.observe(80, 6000 * 0.8, None).switched)    # clearly below: go low

    def test_cooldown(self):
        p = self.policy()
        p.observe(40, 25000, None)
        self.assertFalse(p.observe(50, 3000, None).switched)

    def test_cpu_scenario_bands_switch_between_10_and_5(self):
        # K-009 adaptive-cpu: [10, 5, 5]; alternating low/high arrival rate must move between 10 s and 5 s
        p = self.policy(band_triggers=[10, 5, 5], guard_trigger=2.0)
        self.assertEqual(p.observe(40, 3200, None).trigger_s, 10.0)
        d = p.observe(80, 28800, None)
        self.assertEqual((d.trigger_s, d.switched), (5.0, True))
        self.assertEqual(p.observe(120, 3200, None).trigger_s, 10.0)

    def test_factory_and_validation(self):
        from capstone.policy import AdaptivePolicy, RateBandPolicy, make_policy
        self.assertIsInstance(make_policy({"alpha": 0.5}), RateBandPolicy)
        self.assertIsInstance(make_policy({"signal": "backlog", "alpha": 0.5}), AdaptivePolicy)
        with self.assertRaises(ValueError):
            self.policy(rate_low=20000)
