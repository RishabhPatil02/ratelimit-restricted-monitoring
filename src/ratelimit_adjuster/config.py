"""Configuration for the adaptive rate-limit monitor.

Everything tunable lives here in a single frozen dataclass so the behaviour of
discovery, the steady-state controller and the orchestrator is fully declarative
and easy to reason about (and to serialise for experiments).

Rates are expressed in requests/second internally; the public knobs are given as
*intervals* (seconds between requests) because that is how operators usually
think about polling ("poll every N seconds").
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Mapping, Optional


@dataclass(frozen=True)
class MonitorConfig:
    """Immutable configuration for a single monitored endpoint."""

    url: str
    method: str = "GET"
    headers: Mapping[str, str] = field(default_factory=dict)
    request_timeout: float = 10.0

    # Which HTTP status codes mean "you are being rate limited". 429 is the
    # standard; some APIs use 503. Anything else >= 500 is treated as a
    # transient error (retried, not fed into the rate model).
    rate_limit_statuses: frozenset[int] = field(default_factory=lambda: frozenset({429}))

    # --- Operating bounds -------------------------------------------------
    # The controller is never allowed outside this interval band. These guard
    # against both hammering (min_interval) and going dormant (max_interval).
    min_interval: float = 0.005  # fastest allowed: 200 req/s
    max_interval: float = 60.0   # slowest allowed poll

    # Fraction of the discovered ceiling we actually operate at in steady
    # state. 0.85 => run at 85% of the estimated sustainable rate. This is the
    # primary "aggressiveness" knob (closer to 1.0 = greedier, more 429 risk).
    safety_margin: float = 0.85

    # --- AIMD steady-state controller ------------------------------------
    aimd_success_streak: int = 8        # clean successes before an increase
    aimd_increase_factor: float = 0.05  # additive step as a fraction of ceiling
    aimd_decrease_factor: float = 0.6   # multiplicative cut applied on a 429
    aimd_probe_ceiling_factor: float = 1.05  # may probe slightly past the ceiling

    # --- Discovery --------------------------------------------------------
    discovery_fill_wait: float = 0.0          # wait before draining (let bucket fill)
    discovery_burst_cap: int = 1000           # safety cap on a single drain
    discovery_refill_waits: tuple[float, ...] = (1.0, 2.0, 3.0)  # W samples
    discovery_confirm_duration: float = 20.0  # sustained clean-run window
    discovery_max_confirm_attempts: int = 3
    # The bucket is empty right after the drain phase, so the first few paced
    # requests can legitimately 429 while it refills. Accept the confirm run if
    # the 429 fraction stays under this small threshold rather than requiring
    # exactly zero (which would reject correct estimates on the warm-up blip).
    discovery_confirm_max_429_fraction: float = 0.05

    # --- Transient-error backoff (network blips / 5xx) -------------------
    backoff_base: float = 0.5
    backoff_max: float = 30.0
    backoff_max_retries: int = 5

    # If no request succeeds within this many seconds while we expect tokens,
    # assume we have been blocked/banned and abort rather than hammer.
    ban_timeout: float = 120.0

    # --- Recovery ---------------------------------------------------------
    # Enter RECOVERY when the fraction of rate-limited responses in the recent
    # window exceeds this threshold (signals the server limit changed/dropped).
    recovery_429_threshold: float = 0.2
    recovery_window: int = 50

    # --- Concurrency ------------------------------------------------------
    # Sequential requests cap throughput at 1/RTT. Allow this many in flight so
    # the achievable rate is decoupled from round-trip latency.
    max_concurrency: int = 8

    # --- Persistence ------------------------------------------------------
    state_path: Optional[Path] = None  # JSON file to persist the learned estimate
    state_ttl: float = 3600.0          # ignore persisted estimate older than this

    # --- Derived helpers --------------------------------------------------
    @property
    def max_rate(self) -> float:
        """Fastest permitted rate (req/s)."""
        return 1.0 / self.min_interval

    @property
    def min_rate(self) -> float:
        """Slowest permitted rate (req/s)."""
        return 1.0 / self.max_interval

    def clamp_rate(self, rate: float) -> float:
        """Clamp a candidate rate into the configured operating band."""
        return max(self.min_rate, min(self.max_rate, rate))

    def __post_init__(self) -> None:
        if self.min_interval <= 0 or self.max_interval <= 0:
            raise ValueError("intervals must be positive")
        if self.min_interval > self.max_interval:
            raise ValueError("min_interval must be <= max_interval")
        if not 0.0 < self.safety_margin <= 1.0:
            raise ValueError("safety_margin must be in (0, 1]")
        if not 0.0 < self.aimd_decrease_factor < 1.0:
            raise ValueError("aimd_decrease_factor must be in (0, 1)")
