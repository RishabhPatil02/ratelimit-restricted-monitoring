"""JSON persistence for the learned token-bucket estimate.

Persisting ``(B, r)`` lets a restart resume "warm" — seeding the steady-state
controller directly instead of re-running the (429-spending) discovery phase.
An estimate older than ``ttl`` seconds is treated as stale and ignored.
"""

from __future__ import annotations

import json
import logging
import time
from pathlib import Path
from typing import Optional, Union

from .model import TokenBucketEstimate

log = logging.getLogger("ratelimit_adjuster.store")

PathLike = Union[str, Path, None]


def load_estimate(path: PathLike, ttl: Optional[float]) -> Optional[TokenBucketEstimate]:
    if path is None:
        return None
    p = Path(path)
    if not p.exists():
        return None
    try:
        data = json.loads(p.read_text())
        est = TokenBucketEstimate(
            capacity=float(data["capacity"]),
            refill_rate=float(data["refill_rate"]),
            confidence=float(data.get("confidence", 0.0)),
            updated_at=float(data.get("updated_at", 0.0)),
        )
    except (OSError, ValueError, KeyError, json.JSONDecodeError) as exc:
        log.warning("ignoring unreadable state file %s: %s", p, exc)
        return None

    if ttl is not None and (time.time() - est.updated_at) > ttl:
        log.info("persisted estimate at %s is stale (> %.0fs), ignoring", p, ttl)
        return None
    return est


def save_estimate(path: PathLike, est: TokenBucketEstimate) -> None:
    if path is None:
        return
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "capacity": est.capacity,
        "refill_rate": est.refill_rate,
        "confidence": est.confidence,
        "updated_at": est.updated_at,
    }
    # Atomic-ish write: write to a temp sibling then replace.
    tmp = p.with_suffix(p.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, indent=2))
    tmp.replace(p)
