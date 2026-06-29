"""Integration tests for discovery against the in-process token-bucket limiter.

Everything runs on the shared virtual clock: the limiter, the prober timestamps,
and the discoverer's sleeps all read the same clock, so "waiting W seconds"
deterministically refills the bucket by r*W tokens with no real waiting.
"""

import pytest

from ratelimit_adjuster.client import InProcessProber
from ratelimit_adjuster.config import MonitorConfig
from ratelimit_adjuster.discovery import BannedError, Discoverer
from ratelimit_adjuster.simulator import TokenBucketLimiter


def make_config(**kw):
    base = dict(
        url="http://sim",
        min_interval=0.001,
        max_interval=30.0,
        safety_margin=0.85,
        discovery_refill_waits=(1.0, 2.0, 3.0),
        discovery_confirm_duration=5.0,
    )
    base.update(kw)
    return MonitorConfig(**base)


async def test_discovers_token_bucket_parameters(vclock):
    limiter = TokenBucketLimiter(capacity=40, refill_rate=10.0, clock=vclock.now)
    prober = InProcessProber(limiter, clock=vclock.now, sleep=vclock.sleep)
    cfg = make_config()
    disc = Discoverer(cfg, prober, clock=vclock.now, sleep=vclock.sleep)

    result = await disc.discover()
    est = result.estimate

    assert 9.0 <= est.refill_rate <= 11.0          # true r = 10
    assert 35.0 <= est.capacity <= 45.0            # true B = 40
    assert result.confirmed is True
    assert est.confidence > 0.5


async def test_discovers_lower_rate_bucket(vclock):
    limiter = TokenBucketLimiter(capacity=60, refill_rate=5.0, clock=vclock.now)
    prober = InProcessProber(limiter, clock=vclock.now, sleep=vclock.sleep)
    cfg = make_config(discovery_refill_waits=(2.0, 4.0, 6.0))  # keep r*W < B
    disc = Discoverer(cfg, prober, clock=vclock.now, sleep=vclock.sleep)

    est = (await disc.discover()).estimate
    assert 4.0 <= est.refill_rate <= 6.0


async def test_ban_detection_when_always_blocked(vclock):
    class AlwaysBlocked:
        def allow(self):
            return False

    prober = InProcessProber(AlwaysBlocked(), clock=vclock.now, sleep=vclock.sleep)
    cfg = make_config(ban_timeout=1.0, discovery_refill_waits=(1.0, 1.0, 1.0))
    disc = Discoverer(cfg, prober, clock=vclock.now, sleep=vclock.sleep)

    with pytest.raises(BannedError):
        await disc.discover()
