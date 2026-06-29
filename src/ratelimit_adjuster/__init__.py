"""Adaptive rate-limit discovery and monitoring.

Public API surface — import the pieces you need:

    from ratelimit_adjuster import MonitorConfig, Monitor, HttpProber

See ``README.md`` for the conceptual model (token bucket + AIMD) and ``cli.py``
for a runnable entry point.
"""

from .config import MonitorConfig
from .client import HttpProber, InProcessProber, Outcome, Prober, RequestResult
from .model import (
    TokenBucketEstimate,
    estimate_capacity,
    estimate_refill_rate,
)
from .controller import AIMDController
from .discovery import BannedError, Discoverer, DiscoveryResult
from .orchestrator import Monitor, State
from .metrics import Metrics

__all__ = [
    "MonitorConfig",
    "HttpProber",
    "InProcessProber",
    "Outcome",
    "Prober",
    "RequestResult",
    "TokenBucketEstimate",
    "estimate_capacity",
    "estimate_refill_rate",
    "AIMDController",
    "BannedError",
    "Discoverer",
    "DiscoveryResult",
    "Monitor",
    "State",
    "Metrics",
]

__version__ = "0.1.0"
