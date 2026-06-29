# ratelimit-adjuster

Adaptively discover an HTTP endpoint's **unknown** rate limit and then poll it at
the fastest rate that stays under that limit — even as the limit drifts.

The endpoint is treated as a black box: every request returns either `200 OK` or
a rate-limit error (`429`). No rate-limit headers are assumed.

See [`PLAN.md`](PLAN.md) for the full design rationale.

## The idea in one paragraph

We model the server's limiter as a **token bucket**: capacity `B` (burst size)
and refill rate `r` (the sustainable requests/second). The sweet-spot polling
rate is `r`. We **discover** `(B, r)` with a short experiment, then run a
steady-state **AIMD controller** (TCP-congestion-control style: additive
increase, multiplicative decrease) that hugs the ceiling and self-corrects.

```
COLD_START ──> DISCOVERY ──> STEADY_STATE ──(429 flood)──> RECOVERY ──┐
                  │                ▲                                   │
                  └── persist ─────┴───────────────────────────────────┘
```

## Install

Requires Python 3.10+.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
```

## Try it with zero setup

`selftest` starts a local simulated rate-limited endpoint with a known limit and
shows the controller converging on it:

```bash
ratelimit-adjuster selftest --capacity 20 --rate 5 --max-duration 30 -v
```

Run a standalone mock endpoint (token bucket or fixed window):

```bash
ratelimit-adjuster simulate --capacity 20 --rate 5          # token bucket
ratelimit-adjuster simulate --capacity 100 --window 60      # 100 req / 60s
```

## Use it on a real endpoint

```bash
# Just figure out the limit:
ratelimit-adjuster discover --url https://api.example.com/ping -v

# Discover + keep monitoring at the safe rate, persisting what it learns:
ratelimit-adjuster monitor  --url https://api.example.com/ping \
    --margin 0.85 --state ./ratelimit.json -v
```

## Use it as a library

```python
import asyncio
from ratelimit_adjuster import MonitorConfig, Monitor, HttpProber

async def main():
    cfg = MonitorConfig(url="https://api.example.com/ping", safety_margin=0.85)
    monitor = Monitor(cfg, HttpProber(cfg), on_success=lambda r: print("200", r.latency))
    await monitor.run(max_duration=300)

asyncio.run(main())
```

## Key tuning knobs (`MonitorConfig`)

| Knob | Meaning |
|---|---|
| `safety_margin` | Fraction of the discovered ceiling to operate at (0.85 = 85%). Higher = greedier, more 429 risk. |
| `min_interval` / `max_interval` | Hard bounds on polling speed. |
| `max_concurrency` | In-flight requests, so throughput isn't capped by round-trip latency. |
| `aimd_*` | Steady-state increase/decrease behaviour. |
| `discovery_*` | Drain/refill/confirm experiment parameters. |
| `state_path` / `state_ttl` | Persist the learned estimate so restarts resume warm. |

## Tests

```bash
pytest
```

Pure logic (model, controller, pacer) is unit-tested; discovery and the full
state machine are integration-tested against the in-process simulator under a
virtual clock (fast, deterministic). `test_http_integration.py` exercises the
real httpx + socket path.
