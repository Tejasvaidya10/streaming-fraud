import numpy as np
from prometheus_client import REGISTRY

from drift.__main__ import check
from drift.profile import ks, profile, psi

RNG = np.random.default_rng(0)
REFERENCE = RNG.normal(100, 20, 50_000)


def test_the_same_distribution_has_almost_no_drift():
    values = RNG.normal(100, 20, 10_000)
    assert psi(profile(REFERENCE), values) < 0.01
    assert ks(profile(REFERENCE), values) < 0.03


def test_psi_matches_a_separate_calculation():
    values = RNG.normal(110, 20, 10_000)
    edges = [-np.inf, *np.quantile(REFERENCE, np.arange(1, 10) / 10), np.inf]
    a = np.histogram(REFERENCE, edges)[0] / len(REFERENCE)
    b = np.histogram(values, edges)[0] / len(values)
    assert abs(psi(profile(REFERENCE), values) - np.sum((b - a) * np.log(b / a))) < 1e-3
    assert psi(profile(REFERENCE), values) > 0.2


def test_ks_is_the_largest_gap():
    # Half of the values are above everything in the reference.
    values = np.concatenate([REFERENCE[:5000], np.full(5000, 1e6)])
    assert abs(ks(profile(REFERENCE), values) - 0.5) < 0.02


def test_more_missing_values_are_drift():
    values = RNG.normal(100, 20, 10_000)
    values[:3000] = np.nan
    assert psi(profile(REFERENCE), values) > 0.2


def test_a_mostly_constant_input_works():
    mostly_zero = np.where(RNG.random(50_000) < 0.95, 0.0, 1.0)
    assert psi(profile(mostly_zero), mostly_zero[:10_000]) < 0.01
    assert psi(profile(mostly_zero), np.ones(10_000)) > 1


def test_nothing_is_reported_before_the_window_is_full():
    reference = {"score": profile(REFERENCE)}
    values = RNG.normal(150, 20, (1000, 1))

    def reported():
        return REGISTRY.get_sample_value("fraud_drift_psi", {"input": "score"})

    check(reference, values, window=1000)
    assert reported() > 0.2
    check(reference, values[:999], window=1000)
    assert reported() is None
