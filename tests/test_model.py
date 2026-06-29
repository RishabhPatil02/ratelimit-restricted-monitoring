from ratelimit_adjuster.model import (
    TokenBucketEstimate,
    estimate_capacity,
    estimate_confidence,
    estimate_refill_rate,
)


def test_refill_rate_clean_linear_fit():
    # S = r * W with r = 10, no noise.
    samples = [(0.5, 5), (1.0, 10), (1.5, 15)]
    assert estimate_refill_rate(samples) == 10.0


def test_refill_rate_least_squares_with_noise():
    samples = [(1.0, 9), (2.0, 21), (3.0, 30)]
    r = estimate_refill_rate(samples)
    assert 9.0 < r < 11.0


def test_refill_rate_handles_empty_and_zero():
    assert estimate_refill_rate([]) == 0.0
    assert estimate_refill_rate([(0.0, 0)]) == 0.0


def test_capacity_corrects_for_refill_during_burst():
    # Drained 50 successes over 1s while refilling at 10/s => true capacity ~40.
    assert estimate_capacity(50, 1.0, 10.0) == 40.0


def test_capacity_never_below_one():
    assert estimate_capacity(2, 10.0, 10.0) == 1.0


def test_confidence_high_when_consistent():
    samples = [(1.0, 10), (2.0, 20), (3.0, 30)]  # all imply r=10
    assert estimate_confidence(samples) > 0.9


def test_confidence_low_when_inconsistent():
    samples = [(1.0, 2), (2.0, 40)]  # 2/s vs 20/s
    assert estimate_confidence(samples) < 0.5


def test_safe_rate_and_interval():
    est = TokenBucketEstimate(capacity=40, refill_rate=10.0)
    assert est.safe_rate(0.8) == 8.0
    assert est.safe_interval(0.8) == 0.125
