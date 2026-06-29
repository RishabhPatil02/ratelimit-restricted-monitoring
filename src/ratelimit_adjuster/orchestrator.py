"""Top-level orchestrator: the state machine that ties everything together.

States::

    COLD_START ──> (fresh persisted estimate?) ──yes──> STEADY_STATE
                                  │no
                                  └──> DISCOVERY ──> STEADY_STATE
    STEADY_STATE ──(recent 429 fraction too high)──> RECOVERY ──> STEADY_STATE

In STEADY_STATE the pacer releases "go" signals at the controller's current
rate; each release dispatches a request through a bounded concurrency pool
(``max_concurrency``) so the achievable rate isn't capped by round-trip latency.
Completed requests feed the AIMD controller (under a lock) which re-tunes the
pacer. A user callback runs on every successful (200) response — that's where
the actual "monitoring" of the endpoint happens.
"""

from __future__ import annotations

import asyncio
import logging
import time
from enum import Enum
from typing import Awaitable, Callable, Optional, Union

from .client import Outcome, Prober, RequestResult
from .config import MonitorConfig
from .controller import AIMDController
from .discovery import BannedError, Discoverer
from .metrics import Metrics
from .model import TokenBucketEstimate
from .pacer import Pacer
from .store import load_estimate, save_estimate

log = logging.getLogger("ratelimit_adjuster.orchestrator")

SuccessCallback = Callable[[RequestResult], Union[None, Awaitable[None]]]


class State(str, Enum):
    COLD_START = "cold_start"
    DISCOVERY = "discovery"
    STEADY_STATE = "steady_state"
    RECOVERY = "recovery"
    STOPPED = "stopped"


class Monitor:
    def __init__(
        self,
        config: MonitorConfig,
        prober: Prober,
        *,
        on_success: Optional[SuccessCallback] = None,
        seed_estimate: Optional[TokenBucketEstimate] = None,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ):
        self._config = config
        self._prober = prober
        self._on_success = on_success
        self._seed_estimate = seed_estimate
        self._clock = clock
        self._sleep = sleep

        self.metrics = Metrics(window=config.recovery_window)
        self.state = State.COLD_START
        self.estimate: Optional[TokenBucketEstimate] = None

        self._controller: Optional[AIMDController] = None
        self._pacer: Optional[Pacer] = None
        self._lock = asyncio.Lock()
        self._sem = asyncio.Semaphore(config.max_concurrency)
        self._inflight: set[asyncio.Future] = set()
        self._stop = asyncio.Event()
        self._recovery_needed = asyncio.Event()

    # -- public ------------------------------------------------------------
    def stop(self) -> None:
        self._stop.set()

    @property
    def target_rate(self) -> float:
        return self._controller.rate if self._controller else 0.0

    async def run(
        self,
        *,
        max_requests: Optional[int] = None,
        max_duration: Optional[float] = None,
    ) -> Metrics:
        """Run discovery (if needed) then steady-state monitoring until stopped."""
        try:
            await self._cold_start()
            deadline = self._clock() + max_duration if max_duration else None
            while not self._stop.is_set():
                if self._recovery_needed.is_set():
                    await self._recover()
                    continue
                stop = await self._steady_state(max_requests, deadline)
                if stop:
                    break
        finally:
            await self._drain_inflight()
            await self._prober.aclose()
            self.state = State.STOPPED
        return self.metrics

    # -- states ------------------------------------------------------------
    async def _cold_start(self) -> None:
        cfg = self._config
        estimate = self._seed_estimate or load_estimate(cfg.state_path, cfg.state_ttl)
        if estimate is not None:
            log.info("cold start: seeding from estimate r=%.3f req/s", estimate.refill_rate)
            self.estimate = estimate
        else:
            self.state = State.DISCOVERY
            log.info("cold start: no usable estimate, running discovery")
            discoverer = Discoverer(cfg, self._prober, clock=self._clock, sleep=self._sleep)
            result = await discoverer.discover()
            self.estimate = result.estimate
            save_estimate(cfg.state_path, self.estimate)
        self._seed_controller(self.estimate)
        self.state = State.STEADY_STATE

    async def _steady_state(
        self, max_requests: Optional[int], deadline: Optional[float]
    ) -> bool:
        """Dispatch paced requests until a stop/limit/recovery condition. Returns
        True if the overall run should terminate."""
        assert self._pacer is not None
        while not self._stop.is_set() and not self._recovery_needed.is_set():
            if max_requests is not None and self.metrics.total >= max_requests:
                return True
            if deadline is not None and self._clock() >= deadline:
                return True
            await self._pacer.acquire()
            await self._sem.acquire()
            task = asyncio.ensure_future(self._dispatch())
            self._inflight.add(task)
            task.add_done_callback(self._inflight.discard)
        return False

    async def _recover(self) -> None:
        """Limit appears to have changed: pause, recalibrate, resume."""
        self.state = State.RECOVERY
        log.warning(
            "RECOVERY: recent 429 fraction %.2f exceeded threshold; recalibrating",
            self.metrics.recent_rate_limited_fraction(),
        )
        await self._drain_inflight()
        self._recovery_needed.clear()
        self.metrics.reset_recent()

        discoverer = Discoverer(self._config, self._prober, clock=self._clock, sleep=self._sleep)
        try:
            # Skip the long confirm step during recovery — speed matters here.
            result = await discoverer.discover(confirm=False)
            self.estimate = result.estimate
            save_estimate(self._config.state_path, self.estimate)
            self._seed_controller(self.estimate)
        except BannedError:
            log.error("RECOVERY: endpoint appears to be blocking us; backing off hard")
            # Keep the previous estimate but drop to the floor rate for a while.
            assert self._controller is not None and self._pacer is not None
            self._controller = AIMDController(
                self._config, self._config.min_rate, self._controller.ceiling
            )
            self._pacer.set_rate(self._config.min_rate)
        self.state = State.STEADY_STATE

    # -- request handling --------------------------------------------------
    async def _dispatch(self) -> None:
        try:
            result = await self._prober.probe()
            await self._handle(result)
        finally:
            self._sem.release()

    async def _handle(self, result: RequestResult) -> None:
        async with self._lock:
            assert self._controller is not None and self._pacer is not None
            self.metrics.record(result.outcome)
            self._controller.on_result(result.outcome)
            self._pacer.set_rate(self._controller.rate)

            if (
                self.state is State.STEADY_STATE
                and self.metrics.recent_full()
                and self.metrics.recent_rate_limited_fraction()
                > self._config.recovery_429_threshold
            ):
                self._recovery_needed.set()

            if result.outcome is Outcome.OK and self._on_success is not None:
                maybe = self._on_success(result)
                if asyncio.iscoroutine(maybe):
                    await maybe

    # -- helpers -----------------------------------------------------------
    def _seed_controller(self, estimate: TokenBucketEstimate) -> None:
        ceiling = estimate.refill_rate
        target = self._config.clamp_rate(ceiling * self._config.safety_margin)
        self._controller = AIMDController(self._config, target, ceiling)
        if self._pacer is None:
            self._pacer = Pacer(target, clock=self._clock, sleep=self._sleep)
        else:
            self._pacer.set_rate(target)
        log.info(
            "controller seeded: ceiling=%.3f req/s, target=%.3f req/s (interval=%.3fs)",
            ceiling, target, 1.0 / target,
        )

    async def _drain_inflight(self) -> None:
        if self._inflight:
            await asyncio.gather(*list(self._inflight), return_exceptions=True)
