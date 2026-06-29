"""Lightweight counters + structured logging for the monitor.

Tracks lifetime totals plus a sliding window of recent outcomes. The recent
window powers the RECOVERY trigger (if too many of the last N requests were rate
limited, the server's limit likely changed and we should recalibrate).
"""

from __future__ import annotations

import logging
from collections import deque

from .client import Outcome

log = logging.getLogger("ratelimit_adjuster")


class Metrics:
    def __init__(self, window: int = 50):
        self.window = window
        self.total = 0
        self.ok = 0
        self.rate_limited = 0
        self.transient = 0
        self._recent: deque[Outcome] = deque(maxlen=window)

    def record(self, outcome: Outcome) -> None:
        self.total += 1
        if outcome is Outcome.OK:
            self.ok += 1
        elif outcome is Outcome.RATE_LIMITED:
            self.rate_limited += 1
        else:
            self.transient += 1
        self._recent.append(outcome)

    def recent_rate_limited_fraction(self) -> float:
        if not self._recent:
            return 0.0
        limited = sum(1 for o in self._recent if o is Outcome.RATE_LIMITED)
        return limited / len(self._recent)

    def recent_full(self) -> bool:
        return len(self._recent) >= self.window

    def reset_recent(self) -> None:
        self._recent.clear()

    def snapshot(self) -> dict:
        return {
            "total": self.total,
            "ok": self.ok,
            "rate_limited": self.rate_limited,
            "transient": self.transient,
            "recent_429_fraction": round(self.recent_rate_limited_fraction(), 4),
        }
