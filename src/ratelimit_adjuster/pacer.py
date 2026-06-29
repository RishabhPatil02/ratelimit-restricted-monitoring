"""A leaky-bucket request pacer.

The pacer emits "go" signals at a target rate (req/s) on a **monotonic** clock.
It is the client-side throttle that turns the controller's desired rate into
actual request timing. The target rate can be changed on the fly via
:meth:`set_rate` (the AIMD controller does this continuously).

``clock`` and ``sleep`` are injectable so the pacer can be driven by a virtual
clock in tests without real waiting.
"""

from __future__ import annotations

import asyncio
import time
from typing import Awaitable, Callable


class Pacer:
    def __init__(
        self,
        rate: float,
        *,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ):
        self._rate = max(rate, 1e-9)
        self._clock = clock
        self._sleep = sleep
        self._next_time = clock()

    @property
    def rate(self) -> float:
        return self._rate

    @property
    def interval(self) -> float:
        return 1.0 / self._rate

    def set_rate(self, rate: float) -> None:
        self._rate = max(rate, 1e-9)

    async def acquire(self) -> None:
        """Block until the next request is permitted under the current rate."""
        now = self._clock()
        if self._next_time <= now:
            # We are at or behind schedule: emit immediately and rebase the
            # schedule on *now* so we don't accumulate a backlog that would
            # produce a burst once the system catches up.
            self._next_time = now + self.interval
            return
        await self._sleep(self._next_time - now)
        self._next_time += self.interval
