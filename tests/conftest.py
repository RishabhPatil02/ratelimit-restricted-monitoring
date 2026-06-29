"""Shared test fixtures, including a virtual clock.

The virtual clock lets us test timing-dependent logic (pacer, discovery, the
steady-state loop) deterministically and instantly: "sleeping" simply advances a
counter instead of waiting on the wall clock. This keeps the whole suite fast
while still exercising real interval arithmetic.
"""

from __future__ import annotations

import asyncio

import pytest


class VirtualClock:
    """A controllable monotonic clock + cooperative async sleep.

    ``sleep(d)`` advances the clock by ``d`` and yields control once so other
    tasks can run, which is enough for the single-stepping coroutines in these
    tests. ``now()`` returns the current virtual time.
    """

    def __init__(self) -> None:
        self.t = 0.0

    def now(self) -> float:
        return self.t

    async def sleep(self, duration: float) -> None:
        if duration > 0:
            self.t += duration
        await asyncio.sleep(0)


@pytest.fixture
def vclock() -> VirtualClock:
    return VirtualClock()
