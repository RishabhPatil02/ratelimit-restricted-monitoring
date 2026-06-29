# Adaptive Rate-Limit Discovery & Monitoring System

## Context

We need to poll an HTTP GET endpoint as frequently as possible **without tripping its rate
limit**. The limit is unknown and the endpoint is a black box: every request returns either
`200 OK` or a rate-limit error (`429`). A fixed interval (e.g. 5s) either wastes capacity or
gets throttled after a few turns once the server's burst allowance is exhausted.

The system must:
1. **Discover** the endpoint's effective rate limit via controlled trial-and-error.
2. **Operate greedily** at the fastest *consistent* request rate that stays under that limit.
3. **Self-correct** if the limit changes or our estimate drifts.

Confirmed constraints: **Python + asyncio**, **strictly black-box (status code only, no
header parsing)**, **single endpoint** (designed to extend to many later), goal is **maximum
sustained throughput without ongoing rate-limiting**.

### The core tension (explicit design decision)
"Greedy / fastest possible" and "never get rate-limited" are in fundamental conflict: you
cannot *find* a ceiling in a black box without occasionally touching it. We resolve this by:
- Spending the rate-limit hits in a bounded **discovery phase**, then
- Running steady-state at a configurable **safety margin** below the learned ceiling, with a
  congestion-control loop that probes upward only rarely and backs off instantly on a 429.

So: bursts of 429s are tolerated *during discovery*; steady-state aims for ~zero 429s while
hugging the ceiling. The margin (e.g. operate at 90% of discovered limit) is the tuning knob
between "absolute max throughput" and "never throttled."

## Mental model: token bucket

Almost all real rate limiters (token bucket, leaky bucket, and — for sustained rates — fixed
and sliding windows) are well-approximated by a **token bucket**:
- `B` = bucket capacity (burst size): how many back-to-back requests succeed from a full bucket.
- `r` = refill rate (req/sec): the **sustainable** request rate.

The "sweet spot" we want is `r`. Sweet-spot interval = `1/r`, then scaled by a safety margin.
A fixed-window limiter of "N per W seconds" maps to `B≈N`, `r≈N/W`; targeting `r` keeps us safe
even if we don't perfectly exploit window-boundary bursts. So estimating `(B, r)` is the whole game.

## Architecture (Python package `ratelimit_adjuster`)

A top-level orchestrator runs a state machine over a few focused modules:

| Module | Responsibility |
|---|---|
| `config.py` | Frozen dataclass: `url`, method/headers, `rl_status_codes={429}` (configurable, e.g. add 503), min/max interval bounds, safety margin, AIMD params, discovery params, max-concurrency, persistence path. |
| `client.py` | `httpx.AsyncClient` wrapper. Classifies each response into `Outcome`: `OK` / `RATE_LIMITED` / `TRANSIENT` (5xx, timeouts, connection errors). Only OK/RATE_LIMITED feed the rate model; TRANSIENT → backoff+retry, excluded from estimation so it can't corrupt it. |
| `pacer.py` | Client-side token-bucket scheduler using a **monotonic clock**. Emits "go" tokens at the controller's target rate and supports controlled bursts for discovery. Decoupled from RTT (see Concurrency). |
| `model.py` | `TokenBucketEstimate(B, r, confidence, updated_at)` + the fitting functions (pure, unit-testable). |
| `discovery.py` | Discovery state machine: drain → measure-refill → confirm. Produces the initial estimate. Bounded number of deliberate 429s; exponential backoff + jitter between probes. |
| `controller.py` | Steady-state **AIMD** controller (additive-increase / multiplicative-decrease). Hugs the ceiling, backs off on 429, respects bounds + margin. |
| `orchestrator.py` | Top-level state machine + main loop; loads/saves persisted estimate; invokes the user's monitoring callback on each `200`. |
| `store.py` | JSON persistence of learned `(B, r)` so a restart doesn't re-probe from scratch (with staleness TTL). |
| `metrics.py` | Structured logging + counters (requests, 429s, current rate, current estimate). Prometheus export is a later add-on. |
| `simulator.py` | Local mock server implementing a configurable token-bucket **and** fixed-window limiter. Lets us validate discovery accuracy and steady-state safety **without abusing real endpoints**. |
| `cli.py` | `python -m ratelimit_adjuster monitor --url ... [--discover-only] ...` |

## Algorithms

### Discovery (`discovery.py`)
1. **Burst-to-limit (estimate B):** from an assumed-full bucket, fire requests at minimal
   spacing until the first `429`. Successes ≈ `B`. Correct for refill during the burst:
   `B ≈ N - r·T_burst`.
2. **Measure refill (estimate r):** bucket now drained. Wait `W`, then burst-drain again and
   count successes `S`; the bucket refilled ≈ `S` tokens over `W`, so `r ≈ S/W`. Take 2–3
   samples at different `W` to reduce noise and fit `r` (and refine `B`).
3. **Confirm:** run at `r·(1 − margin)` for a window `T ≫ B/r` (long enough to burn through any
   burst slack). Zero 429s → commit and persist. Any 429 → lower `r`, repeat (bounded iterations).

Safety: cap total/consecutive 429s; exponential backoff + jitter; if a 429 persists far longer
than the expected refill time, classify as a **ban/long block**, abort discovery, and surface it.

### Steady state (`controller.py`) — AIMD
Seeded with the discovered `r`:
- **Additive increase:** after a streak of `S` clean successes, nudge the rate up by a small
  step — greedy probing toward the ceiling. Increase becomes asymptotically cautious near the
  learned ceiling so it rarely overshoots.
- **Multiplicative decrease:** on a `429`, cut rate by factor `β` (e.g. 0.5–0.7) and apply
  backoff with jitter before resuming.
- Result: a sawtooth that hovers just under the true limit = maximum *consistent* throughput,
  and it automatically tracks a limit that changes over time.

### Concurrency (important)
Sequential GETs cap throughput at `1/RTT` (RTT=200ms ⇒ only 5 req/s), which would mask a higher
real limit. The pacer therefore **releases tokens at the target rate independent of RTT**, and a
bounded worker pool (`max_concurrency`) runs requests in flight concurrently. This lets us reach
and sustain rates above `1/RTT` while still being paced.

### Orchestrator state machine (`orchestrator.py`)
`COLD_START` → (fresh persisted estimate? seed `STEADY_STATE` : `DISCOVERY`) → `STEADY_STATE`
→ `RECOVERY` (entered when the 429 rate exceeds a threshold ⇒ limit changed / estimate stale:
multiplicative drop + short re-discovery) → back to `STEADY_STATE`.

## Edge cases handled
- Network/5xx vs 429 disambiguation (only 429 drives the model).
- Penalty escalation / bans: bounded deliberate 429s, jittered backoff, ban detection + abort.
- Server-side limit drift: AIMD + `RECOVERY`.
- Monotonic clock for all timing; persistence with TTL so restarts resume warm.
- Single in-flight vs concurrent: explicit `max_concurrency` cap.

## Implementation roadmap (milestones)
- **M0 — Skeleton:** package layout, `config`, async `client` + classifier, `pacer`, `cli`,
  logging. A fixed-interval monitor runs end-to-end.
- **M1 — Simulator + test harness:** token-bucket and fixed-window mock servers; pytest setup.
- **M2 — Discovery engine:** drain/measure/confirm; validated against the simulator to within a
  target tolerance of known `(B, r)`.
- **M3 — Steady state:** AIMD controller + orchestrator state machine + persistence.
- **M4 — Hardening:** concurrency pool for high rates, `RECOVERY` state, metrics, README/docs.

## Verification
- **Unit:** estimator math on synthetic data; AIMD state transitions; response classifier.
- **Integration (against `simulator.py`):** assert discovery converges to the simulator's known
  `(B, r)` within tolerance for both token-bucket and fixed-window modes; run steady-state for
  N minutes and assert the observed 429 rate stays below a threshold while throughput is within
  Y% of the true ceiling.
- **Manual:** `python -m ratelimit_adjuster monitor --url <simulator>` and inspect logs/metrics
  (current rate, estimate, 429 count) converging to the sweet spot.

## Suggested dependencies
`httpx` (async client), `pytest` + `pytest-asyncio` (tests). Simulator can use stdlib
`asyncio`/`aiohttp` or `fastapi+uvicorn` — stdlib keeps deps minimal.
