"""Active discovery of an unknown, black-box rate limit.

Three phases (see PLAN.md for the rationale):

1. **Drain** the (assumed full) bucket back-to-back until the first 429. The
   success count, corrected for refill during the drain, estimates capacity ``B``.
2. **Measure refill**: from empty, wait ``W`` seconds then drain again counting
   successes ``S``. ``S ≈ r·W``. Repeat for a few ``W`` and fit the slope ``r``.
3. **Confirm**: run at ``r·margin`` for a sustained window; if any 429 appears we
   over-estimated, so lower ``r`` and retry (bounded attempts).

Safety throughout: transient errors are retried with jittered exponential
backoff and never counted; if no request succeeds within ``ban_timeout`` while we
expect tokens, we assume a block/ban and raise :class:`BannedError` instead of
hammering.
"""

from __future__ import annotations

import asyncio
import logging
import random
import time
from dataclasses import dataclass, replace
from typing import Awaitable, Callable

from .client import Outcome, Prober, RequestResult
from .config import MonitorConfig
from .model import (
    TokenBucketEstimate,
    estimate_capacity,
    estimate_confidence,
    estimate_refill_rate,
)
from .pacer import Pacer

log = logging.getLogger("ratelimit_adjuster.discovery")


class BannedError(RuntimeError):
    """Raised when the endpoint appears to be blocking us outright."""


@dataclass
class DiscoveryResult:
    estimate: TokenBucketEstimate
    drain_count: int
    drain_duration: float
    refill_samples: list[tuple[float, int]]
    confirmed: bool


class Discoverer:
    def __init__(
        self,
        config: MonitorConfig,
        prober: Prober,
        *,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ):
        self._config = config
        self._prober = prober
        self._clock = clock
        self._sleep = sleep

    # -- public ------------------------------------------------------------
    async def discover(self, *, confirm: bool = True) -> DiscoveryResult:
        cfg = self._config
        if cfg.discovery_fill_wait > 0:
            await self._sleep(cfg.discovery_fill_wait)

        # Phase 1: drain full bucket -> capacity.
        drain_count, drain_dur = await self._drain()
        log.info("discovery: drained %d successes in %.3fs", drain_count, drain_dur)

        # Phase 2: refill samples -> rate.
        samples: list[tuple[float, int]] = []
        last_success = self._clock()
        for wait in cfg.discovery_refill_waits:
            await self._sleep(wait)
            successes, _ = await self._drain()
            samples.append((wait, successes))
            if successes > 0:
                last_success = self._clock()
            elif self._clock() - last_success > cfg.ban_timeout:
                raise BannedError("no successful request within ban_timeout during discovery")
            log.info("discovery: refill wait=%.2fs -> %d successes", wait, successes)

        # Drop saturated samples: if we waited long enough that the bucket
        # capped out (S reached the full drain count), that sample understates
        # the true rate (S < r·W no longer holds). Prefer unsaturated samples.
        usable = [(w, s) for (w, s) in samples if 0 < s < drain_count] or samples
        rate = estimate_refill_rate(usable)
        if rate <= 0:
            # Could not observe any refill — fall back to the most conservative
            # rate the operator allows rather than guessing.
            rate = cfg.min_rate
        capacity = estimate_capacity(drain_count, drain_dur, rate)
        confidence = estimate_confidence(samples)
        estimate = TokenBucketEstimate(capacity, rate, confidence, time.time())
        log.info(
            "discovery: initial estimate B=%.1f r=%.3f req/s (confidence=%.2f)",
            estimate.capacity, estimate.refill_rate, estimate.confidence,
        )

        confirmed = False
        if confirm:
            estimate, confirmed = await self._confirm(estimate)

        return DiscoveryResult(
            estimate=estimate,
            drain_count=drain_count,
            drain_duration=drain_dur,
            refill_samples=samples,
            confirmed=confirmed,
        )

    # -- phases ------------------------------------------------------------
    async def _drain(self) -> tuple[int, float]:
        """Send back-to-back requests until the first 429. Returns (successes, secs)."""
        start = self._clock()
        successes = 0
        while successes < self._config.discovery_burst_cap:
            result = await self._request_with_retry()
            if result.outcome is Outcome.OK:
                successes += 1
            elif result.outcome is Outcome.RATE_LIMITED:
                return successes, self._clock() - start
            else:
                # Persistent transient error: stop draining, report what we have.
                log.warning("discovery: drain aborted on persistent transient error")
                break
        return successes, self._clock() - start

    async def _confirm(self, estimate: TokenBucketEstimate) -> tuple[TokenBucketEstimate, bool]:
        cfg = self._config
        attempts = 0
        while attempts < cfg.discovery_max_confirm_attempts:
            attempts += 1
            rate = max(cfg.min_rate, estimate.refill_rate * cfg.safety_margin)
            pacer = Pacer(rate, clock=self._clock, sleep=self._sleep)
            deadline = self._clock() + cfg.discovery_confirm_duration
            limited = sent = 0
            while self._clock() < deadline:
                await pacer.acquire()
                result = await self._request_with_retry()
                sent += 1
                if result.outcome is Outcome.RATE_LIMITED:
                    limited += 1
            fraction = limited / sent if sent else 1.0
            if fraction <= cfg.discovery_confirm_max_429_fraction:
                log.info(
                    "discovery: confirmed %.3f req/s over %.0fs (%d requests, %d limited, %.1f%%)",
                    rate, cfg.discovery_confirm_duration, sent, limited, fraction * 100,
                )
                return replace(estimate, confidence=min(1.0, estimate.confidence + 0.2)), True
            log.info(
                "discovery: confirm attempt %d saw %d/%d 429s; lowering estimate",
                attempts, limited, sent,
            )
            estimate = replace(
                estimate, refill_rate=estimate.refill_rate * cfg.aimd_decrease_factor
            )
        return estimate, False

    # -- helpers -----------------------------------------------------------
    async def _request_with_retry(self) -> RequestResult:
        """Probe, retrying transient errors with jittered exponential backoff.

        Returns the first OK/RATE_LIMITED result, or the last transient result if
        retries are exhausted (the caller treats that as a drain-stopping error).
        """
        attempt = 0
        while True:
            result = await self._prober.probe()
            if result.outcome is not Outcome.TRANSIENT:
                return result
            attempt += 1
            if attempt > self._config.backoff_max_retries:
                return result
            await self._sleep(self._backoff(attempt))

    def _backoff(self, attempt: int) -> float:
        base = min(self._config.backoff_max, self._config.backoff_base * (2 ** (attempt - 1)))
        return base * (0.5 + random.random() * 0.5)  # full-ish jitter
