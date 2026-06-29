"""AIMD steady-state rate controller.

Borrowed straight from TCP congestion control: **A**dditive **I**ncrease,
**M**ultiplicative **D**ecrease.

* After a streak of clean successes we nudge the rate *up* (greedy probing toward
  the ceiling). The step shrinks as we approach the learned ceiling so we rarely
  overshoot it — most of the time we hover just below it.
* On a rate-limit response we cut the rate *multiplicatively* (e.g. ×0.6) and
  immediately back off.

The net behaviour is the classic sawtooth that tracks the true limit even as it
drifts, while keeping 429s rare in steady state. Transient errors are ignored
for rate control (they aren't a capacity signal).
"""

from __future__ import annotations

from .client import Outcome
from .config import MonitorConfig


class AIMDController:
    def __init__(self, config: MonitorConfig, initial_rate: float, ceiling: float):
        self._config = config
        self._ceiling = max(ceiling, config.min_rate)
        self._rate = config.clamp_rate(initial_rate)
        self._streak = 0

    @property
    def rate(self) -> float:
        return self._rate

    @property
    def ceiling(self) -> float:
        return self._ceiling

    def update_ceiling(self, ceiling: float) -> None:
        """Reseed the learned ceiling (e.g. after a recovery recalibration)."""
        self._ceiling = max(ceiling, self._config.min_rate)

    def on_result(self, outcome: Outcome) -> None:
        if outcome is Outcome.OK:
            self._on_success()
        elif outcome is Outcome.RATE_LIMITED:
            self._on_rate_limited()
        # TRANSIENT: not a capacity signal; leave the rate unchanged.

    def _on_success(self) -> None:
        self._streak += 1
        if self._streak >= self._config.aimd_success_streak:
            self._streak = 0
            self._increase()

    def _increase(self) -> None:
        cap = self._ceiling * self._config.aimd_probe_ceiling_factor
        base_step = self._config.aimd_increase_factor * self._ceiling
        # Scale the step by remaining headroom so increases get gentle near the
        # ceiling (asymptotic approach) but stay brisk when we're well below it.
        headroom = max(0.0, (cap - self._rate) / cap) if cap > 0 else 0.0
        step = base_step * (0.2 + 0.8 * headroom)
        self._rate = self._config.clamp_rate(min(cap, self._rate + step))

    def _on_rate_limited(self) -> None:
        self._streak = 0
        self._rate = self._config.clamp_rate(self._rate * self._config.aimd_decrease_factor)
