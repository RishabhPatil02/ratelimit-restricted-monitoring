"""Integration tests for the full Monitor state machine (virtual clock)."""

import time

from ratelimit_adjuster.client import InProcessProber, Outcome, RequestResult
from ratelimit_adjuster.config import MonitorConfig
from ratelimit_adjuster.model import TokenBucketEstimate
from ratelimit_adjuster.orchestrator import Monitor, State
from ratelimit_adjuster.simulator import TokenBucketLimiter


def make_config(**kw):
    base = dict(
        url="http://sim",
        min_interval=0.001,
        max_interval=30.0,
        safety_margin=0.85,
        max_concurrency=4,
        recovery_window=50,
        discovery_refill_waits=(1.0, 2.0, 3.0),
        discovery_confirm_duration=5.0,
    )
    base.update(kw)
    return MonitorConfig(**base)


async def test_steady_state_stays_under_limit_when_seeded(vclock):
    # Seeded with the true rate; steady state should run mostly clean.
    limiter = TokenBucketLimiter(capacity=40, refill_rate=10.0, clock=vclock.now)
    prober = InProcessProber(limiter, clock=vclock.now, sleep=vclock.sleep)
    cfg = make_config()
    seed = TokenBucketEstimate(capacity=40, refill_rate=10.0, confidence=1.0,
                               updated_at=time.time())
    monitor = Monitor(cfg, prober, seed_estimate=seed,
                      clock=vclock.now, sleep=vclock.sleep)

    metrics = await monitor.run(max_requests=300)

    assert metrics.ok > 0
    # Hugging the ceiling with a margin should keep 429s a small minority.
    assert metrics.rate_limited / metrics.total < 0.15
    # Operating rate should sit in a sane band around the true limit.
    assert 4.0 <= monitor.target_rate <= 11.0


async def test_aimd_self_heals_from_overaggressive_seed(vclock):
    # Seed claims r=50 but the real limit is r=5. AIMD's multiplicative decrease
    # should pull the operating rate far below the bogus seed all on its own
    # (this is why an explicit RECOVERY often isn't even needed).
    limiter = TokenBucketLimiter(capacity=5, refill_rate=5.0, clock=vclock.now)
    prober = InProcessProber(limiter, clock=vclock.now, sleep=vclock.sleep)
    cfg = make_config()
    seed = TokenBucketEstimate(capacity=200, refill_rate=50.0, confidence=0.1,
                               updated_at=time.time())
    monitor = Monitor(cfg, prober, seed_estimate=seed,
                      clock=vclock.now, sleep=vclock.sleep)

    await monitor.run(max_requests=600)

    assert monitor.metrics.rate_limited > 0          # it did hit the limit
    assert monitor.target_rate < 40.0                # ...and backed well off


async def test_recovery_flag_set_on_sustained_429_flood(vclock):
    # White-box: a full window of rate-limited responses must raise the
    # recovery flag (the safety net for floods faster than AIMD can absorb).
    limiter = TokenBucketLimiter(capacity=5, refill_rate=5.0, clock=vclock.now)
    prober = InProcessProber(limiter, clock=vclock.now, sleep=vclock.sleep)
    cfg = make_config(recovery_429_threshold=0.2, recovery_window=50)
    monitor = Monitor(cfg, prober, clock=vclock.now, sleep=vclock.sleep)
    monitor._seed_controller(TokenBucketEstimate(40, 10.0, 1.0, time.time()))
    monitor.state = State.STEADY_STATE

    for _ in range(50):
        await monitor._handle(RequestResult(Outcome.RATE_LIMITED, 429, 0.0, vclock.now()))

    assert monitor._recovery_needed.is_set()


async def test_recover_recalibrates_estimate(vclock):
    # White-box: invoking recovery against a low-rate endpoint must replace a
    # bogus high estimate with a realistic low one.
    limiter = TokenBucketLimiter(capacity=5, refill_rate=5.0, clock=vclock.now)
    prober = InProcessProber(limiter, clock=vclock.now, sleep=vclock.sleep)
    cfg = make_config()
    monitor = Monitor(cfg, prober, clock=vclock.now, sleep=vclock.sleep)
    bogus = TokenBucketEstimate(capacity=200, refill_rate=50.0, confidence=0.1,
                                updated_at=time.time())
    monitor.estimate = bogus
    monitor._seed_controller(bogus)
    monitor.state = State.STEADY_STATE
    monitor._recovery_needed.set()

    await monitor._recover()

    assert monitor.estimate.refill_rate < 40.0
    assert not monitor._recovery_needed.is_set()


async def test_success_callback_invoked_on_200(vclock):
    limiter = TokenBucketLimiter(capacity=20, refill_rate=10.0, clock=vclock.now)
    prober = InProcessProber(limiter, clock=vclock.now, sleep=vclock.sleep)
    cfg = make_config()
    seed = TokenBucketEstimate(capacity=20, refill_rate=10.0, confidence=1.0,
                               updated_at=time.time())
    seen = []

    def on_success(result):
        assert result.outcome is Outcome.OK
        seen.append(result)

    monitor = Monitor(cfg, prober, on_success=on_success, seed_estimate=seed,
                      clock=vclock.now, sleep=vclock.sleep)
    await monitor.run(max_requests=50)
    assert len(seen) == monitor.metrics.ok
    assert len(seen) > 0
