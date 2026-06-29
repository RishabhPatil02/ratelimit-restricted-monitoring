import time

from ratelimit_adjuster.simulator import FixedWindowLimiter, TokenBucketLimiter


class FakeClock:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t


def test_token_bucket_allows_burst_up_to_capacity():
    clk = FakeClock()
    limiter = TokenBucketLimiter(capacity=5, refill_rate=1.0, clock=clk)
    allowed = sum(1 for _ in range(10) if limiter.allow())
    assert allowed == 5  # burst exhausts the bucket


def test_token_bucket_refills_over_time():
    clk = FakeClock()
    limiter = TokenBucketLimiter(capacity=5, refill_rate=2.0, clock=clk)
    for _ in range(5):
        limiter.allow()  # drain
    assert not limiter.allow()  # empty
    clk.t += 1.0  # 2 tokens refill
    assert limiter.allow()
    assert limiter.allow()
    assert not limiter.allow()


def test_token_bucket_caps_at_capacity():
    clk = FakeClock()
    limiter = TokenBucketLimiter(capacity=3, refill_rate=10.0, clock=clk)
    for _ in range(3):
        limiter.allow()
    clk.t += 100.0  # would refill 1000 tokens, but capped at 3
    allowed = sum(1 for _ in range(10) if limiter.allow())
    assert allowed == 3


def test_fixed_window_resets_each_window():
    clk = FakeClock()
    limiter = FixedWindowLimiter(limit=3, window=10.0, clock=clk)
    assert sum(1 for _ in range(5) if limiter.allow()) == 3
    clk.t += 10.0  # new window
    assert sum(1 for _ in range(5) if limiter.allow()) == 3


def test_real_monotonic_default():
    # smoke test that the default clock works
    limiter = TokenBucketLimiter(capacity=2, refill_rate=1000.0, clock=time.monotonic)
    assert limiter.allow()
