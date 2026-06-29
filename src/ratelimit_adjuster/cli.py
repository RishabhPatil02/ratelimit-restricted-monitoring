"""Command-line entry point.

    ratelimit-adjuster monitor  --url URL [...]   # discover + monitor a real endpoint
    ratelimit-adjuster discover --url URL [...]   # just discover and print the estimate
    ratelimit-adjuster simulate --capacity B --rate R [...]   # run a mock endpoint
    ratelimit-adjuster selftest [...]             # spin up a sim + monitor it locally

``selftest`` is the zero-setup demo: it starts an in-process simulator with a
known limit and shows the controller converging on it.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys
from pathlib import Path

from .client import HttpProber, InProcessProber, Outcome, RequestResult
from .config import MonitorConfig
from .orchestrator import Monitor


def _add_common(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--url", help="Target endpoint URL")
    parser.add_argument("--margin", type=float, default=0.85, help="Safety margin (0-1]")
    parser.add_argument("--min-interval", type=float, default=0.005)
    parser.add_argument("--max-interval", type=float, default=60.0)
    parser.add_argument("--max-concurrency", type=int, default=8)
    parser.add_argument("--state", type=Path, default=None, help="Path to persist the estimate")
    parser.add_argument("--max-requests", type=int, default=None)
    parser.add_argument("--max-duration", type=float, default=None, help="Seconds")
    parser.add_argument("-v", "--verbose", action="count", default=0)


def _config_from_args(args, **overrides) -> MonitorConfig:
    return MonitorConfig(
        url=args.url,
        safety_margin=args.margin,
        min_interval=args.min_interval,
        max_interval=args.max_interval,
        max_concurrency=args.max_concurrency,
        state_path=args.state,
        **overrides,
    )


def _setup_logging(verbosity: int) -> None:
    level = logging.WARNING
    if verbosity == 1:
        level = logging.INFO
    elif verbosity >= 2:
        level = logging.DEBUG
    logging.basicConfig(level=level, format="%(asctime)s %(name)s %(levelname)s %(message)s")


def _print_success(prefix: str = "") -> "callable":
    def _cb(result: RequestResult) -> None:
        print(f"{prefix}200 OK  latency={result.latency * 1000:.1f}ms")
    return _cb


async def _run_monitor(config: MonitorConfig, args, prober=None) -> None:
    prober = prober or HttpProber(config)
    monitor = Monitor(config, prober, on_success=_print_success())

    async def _ticker() -> None:
        while True:
            await asyncio.sleep(2.0)
            snap = monitor.metrics.snapshot()
            print(
                f"[{monitor.state.value}] rate={monitor.target_rate:.2f} req/s "
                f"ok={snap['ok']} 429={snap['rate_limited']} "
                f"recent429={snap['recent_429_fraction']:.2f}",
                file=sys.stderr,
            )

    ticker = asyncio.ensure_future(_ticker())
    try:
        await monitor.run(max_requests=args.max_requests, max_duration=args.max_duration)
    finally:
        ticker.cancel()
    snap = monitor.metrics.snapshot()
    est = monitor.estimate
    print("\n=== summary ===")
    if est:
        print(f"estimate: capacity={est.capacity:.1f} rate={est.refill_rate:.3f} req/s "
              f"(confidence={est.confidence:.2f})")
    print(f"totals: {snap}")


async def _run_discover(config: MonitorConfig, args, prober=None) -> None:
    from .discovery import Discoverer

    prober = prober or HttpProber(config)
    try:
        result = await Discoverer(config, prober).discover()
    finally:
        await prober.aclose()
    est = result.estimate
    print("=== discovery result ===")
    print(f"capacity (B):   {est.capacity:.2f} tokens")
    print(f"refill rate (r): {est.refill_rate:.3f} req/s")
    print(f"sweet-spot interval (margin {config.safety_margin}): "
          f"{est.safe_interval(config.safety_margin):.3f}s")
    print(f"confidence:     {est.confidence:.2f}   confirmed={result.confirmed}")


def _cmd_monitor(args) -> int:
    if not args.url:
        print("error: --url is required", file=sys.stderr)
        return 2
    asyncio.run(_run_monitor(_config_from_args(args), args))
    return 0


def _cmd_discover(args) -> int:
    if not args.url:
        print("error: --url is required", file=sys.stderr)
        return 2
    asyncio.run(_run_discover(_config_from_args(args), args))
    return 0


def _cmd_simulate(args) -> int:
    from .simulator import FixedWindowLimiter, SimulatorServer, TokenBucketLimiter

    if args.window:
        limiter = FixedWindowLimiter(int(args.capacity), args.window)
        desc = f"fixed-window limit={int(args.capacity)} per {args.window}s"
    else:
        limiter = TokenBucketLimiter(args.capacity, args.rate)
        desc = f"token-bucket capacity={args.capacity} rate={args.rate} req/s"
    server = SimulatorServer(limiter, port=args.port)
    url = server.start()
    print(f"simulator ({desc}) listening at {url}")
    print("press Ctrl-C to stop")
    try:
        import time
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        pass
    finally:
        server.stop()
    return 0


def _cmd_selftest(args) -> int:
    from .simulator import SimulatorServer, TokenBucketLimiter

    limiter = TokenBucketLimiter(args.capacity, args.rate)
    server = SimulatorServer(limiter, port=0)
    url = server.start()
    print(f"selftest: simulator token-bucket B={args.capacity} r={args.rate} req/s at {url}")
    print(f"(ideal sweet-spot interval at margin {args.margin}: {1.0/(args.rate*args.margin):.3f}s)\n")
    args.url = url
    config = _config_from_args(args)
    try:
        asyncio.run(_run_monitor(config, args))
    finally:
        server.stop()
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="ratelimit-adjuster", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    p_monitor = sub.add_parser("monitor", help="discover + monitor a real endpoint")
    _add_common(p_monitor)
    p_monitor.set_defaults(func=_cmd_monitor)

    p_discover = sub.add_parser("discover", help="discover the limit and print the estimate")
    _add_common(p_discover)
    p_discover.set_defaults(func=_cmd_discover)

    p_sim = sub.add_parser("simulate", help="run a local mock rate-limited endpoint")
    p_sim.add_argument("--capacity", type=float, default=20, help="bucket capacity / window limit")
    p_sim.add_argument("--rate", type=float, default=5.0, help="token-bucket refill rate (req/s)")
    p_sim.add_argument("--window", type=float, default=None, help="if set, use fixed-window of this many seconds")
    p_sim.add_argument("--port", type=int, default=0)
    p_sim.set_defaults(func=_cmd_simulate)

    p_self = sub.add_parser("selftest", help="run a simulator and monitor it locally")
    _add_common(p_self)
    p_self.add_argument("--capacity", type=float, default=20)
    p_self.add_argument("--rate", type=float, default=5.0)
    p_self.set_defaults(func=_cmd_selftest, max_duration=p_self.get_default("max_duration") or 30.0)
    return parser


def main(argv=None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    _setup_logging(getattr(args, "verbose", 0))
    return args.func(args)


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
