"""End-to-end test over real HTTP through the simulator server.

Exercises the actual httpx code path and socket plumbing. Skipped automatically
if httpx isn't installed. Uses small discovery waits so it runs in a few seconds
of real time.
"""

import pytest

pytest.importorskip("httpx")

from ratelimit_adjuster.client import HttpProber  # noqa: E402
from ratelimit_adjuster.config import MonitorConfig  # noqa: E402
from ratelimit_adjuster.discovery import Discoverer  # noqa: E402
from ratelimit_adjuster.simulator import SimulatorServer, TokenBucketLimiter  # noqa: E402


async def test_discovery_over_http():
    limiter = TokenBucketLimiter(capacity=30, refill_rate=30.0)
    server = SimulatorServer(limiter, port=0)
    url = server.start()
    try:
        cfg = MonitorConfig(
            url=url,
            min_interval=0.001,
            max_interval=10.0,
            discovery_refill_waits=(0.3, 0.6),
            discovery_confirm_duration=1.0,
        )
        prober = HttpProber(cfg)
        result = await Discoverer(cfg, prober).discover()
    finally:
        server.stop()

    est = result.estimate
    assert est.refill_rate > 0.0
    assert est.capacity >= 1.0
    # Very loose sanity band — real localhost timing is noisy.
    assert 10.0 <= est.refill_rate <= 80.0
