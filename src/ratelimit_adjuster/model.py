"""The token-bucket model and its (pure) estimators.

We model the endpoint's limiter as a token bucket with capacity ``B`` (the burst
size) and refill rate ``r`` (the sustainable requests/second). The quantity we
ultimately care about for steady-state monitoring is ``r`` — the sweet-spot rate
is ``r``, and the sweet-spot interval is ``1/r`` (scaled by a safety margin).

All functions here are pure and side-effect free so they can be unit-tested with
synthetic data, independent of any I/O or timing.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Sequence


@dataclass(frozen=True)
class TokenBucketEstimate:
    capacity: float        # B  (tokens)
    refill_rate: float     # r  (tokens/second == sustainable req/s)
    confidence: float = 0.0  # 0..1, how much we trust this estimate
    updated_at: float = 0.0  # wall-clock (time.time()) for TTL checks

    def safe_rate(self, margin: float) -> float:
        """Target steady-state rate = refill rate scaled by the safety margin."""
        return self.refill_rate * margin

    def safe_interval(self, margin: float) -> float:
        rate = self.safe_rate(margin)
        return 1.0 / rate if rate > 0 else math.inf


def estimate_capacity(
    successes_before_limit: int,
    burst_duration: float,
    refill_rate: float,
) -> float:
    """Estimate bucket capacity ``B`` from a drain of a (assumed full) bucket.

    While we were draining for ``burst_duration`` seconds the bucket also kept
    refilling at ``refill_rate``, so the raw success count overstates capacity by
    ``refill_rate * burst_duration``. Subtract that back out. Never returns < 1.
    """
    corrected = successes_before_limit - refill_rate * burst_duration
    return max(1.0, corrected)


def estimate_refill_rate(samples: Sequence[tuple[float, int]]) -> float:
    """Estimate refill rate ``r`` from (wait, successes) drain samples.

    After draining the bucket to empty we wait ``W`` seconds and drain again; the
    number of successes ``S`` equals the tokens that refilled, so ``S ≈ r * W``
    (valid while ``S < B``). With several samples we fit the slope ``r`` via a
    least-squares line through the origin: ``r = Σ(W·S) / Σ(W²)``.
    """
    numerator = sum(w * s for w, s in samples)
    denominator = sum(w * w for w, s in samples)
    if denominator <= 0:
        return 0.0
    return numerator / denominator


def estimate_confidence(samples: Sequence[tuple[float, int]]) -> float:
    """Confidence in [0, 1] from the consistency of per-sample implied rates.

    Each sample implies a rate ``S/W``; if they agree (low coefficient of
    variation) we are confident. Few/degenerate samples get a modest default.
    """
    implied = [s / w for w, s in samples if w > 0 and s > 0]
    if len(implied) < 2:
        return 0.3
    mean = sum(implied) / len(implied)
    if mean <= 0:
        return 0.3
    variance = sum((x - mean) ** 2 for x in implied) / len(implied)
    cv = math.sqrt(variance) / mean
    return max(0.0, min(1.0, 1.0 - cv))
