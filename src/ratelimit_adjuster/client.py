"""Request execution and outcome classification.

The rest of the system depends only on the :class:`Prober` protocol — it asks
for a probe and gets back a classified :class:`RequestResult`. This keeps the
control logic (discovery, controller, orchestrator) completely decoupled from
``httpx`` and lets tests drive everything through a fast in-process fake.

Three outcomes matter:

* ``OK``            – a normal success; counts toward the rate model.
* ``RATE_LIMITED``  – the server pushed back (429); the signal we learn from.
* ``TRANSIENT``     – network error / timeout / 5xx; retried with backoff and
  deliberately **excluded** from the rate model so a flaky network can't be
  mistaken for a rate limit.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from enum import Enum
from typing import Awaitable, Callable, Optional, Protocol, runtime_checkable


class Outcome(str, Enum):
    OK = "ok"
    RATE_LIMITED = "rate_limited"
    TRANSIENT = "transient"


@dataclass(frozen=True)
class RequestResult:
    outcome: Outcome
    status: Optional[int]
    latency: float          # seconds
    timestamp: float        # monotonic clock reading at completion
    error: Optional[str] = None


@runtime_checkable
class Prober(Protocol):
    """Anything that can perform one classified request against the target."""

    async def probe(self) -> RequestResult: ...

    async def aclose(self) -> None: ...


class HttpProber:
    """Real HTTP prober backed by ``httpx.AsyncClient``.

    ``httpx`` is imported lazily so the package (and its pure-logic unit tests)
    can be imported in an environment that doesn't have it installed.
    """

    def __init__(self, config, *, clock: Callable[[], float] = time.monotonic):
        import httpx  # lazy import

        self._config = config
        self._clock = clock
        self._client = httpx.AsyncClient(
            timeout=config.request_timeout,
            headers=dict(config.headers),
            follow_redirects=True,
        )

    async def probe(self) -> RequestResult:
        import httpx

        start = self._clock()
        try:
            resp = await self._client.request(self._config.method, self._config.url)
        except httpx.HTTPError as exc:
            now = self._clock()
            return RequestResult(Outcome.TRANSIENT, None, now - start, now, repr(exc))

        now = self._clock()
        latency = now - start
        status = resp.status_code
        if status in self._config.rate_limit_statuses:
            return RequestResult(Outcome.RATE_LIMITED, status, latency, now)
        if status >= 500:
            return RequestResult(Outcome.TRANSIENT, status, latency, now)
        return RequestResult(Outcome.OK, status, latency, now)

    async def aclose(self) -> None:
        await self._client.aclose()


class InProcessProber:
    """In-process prober that calls a limiter's ``allow()`` directly.

    Used by the test-suite and the CLI self-test to exercise the full control
    loop deterministically and quickly, without sockets. ``limiter`` is any
    object exposing ``allow() -> bool`` (see :mod:`ratelimit_adjuster.simulator`).
    An optional ``latency`` simulates round-trip time so concurrency behaviour
    can be tested too.
    """

    def __init__(
        self,
        limiter,
        *,
        latency: float = 0.0,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = None,  # type: ignore[assignment]
    ):
        import asyncio

        self._limiter = limiter
        self._latency = latency
        self._clock = clock
        self._sleep = sleep or asyncio.sleep
        self.calls = 0

    async def probe(self) -> RequestResult:
        if self._latency:
            await self._sleep(self._latency)
        self.calls += 1
        now = self._clock()
        if self._limiter.allow():
            return RequestResult(Outcome.OK, 200, self._latency, now)
        return RequestResult(Outcome.RATE_LIMITED, 429, self._latency, now)

    async def aclose(self) -> None:  # pragma: no cover - nothing to release
        return None
