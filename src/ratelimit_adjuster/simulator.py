"""A local, configurable rate-limited endpoint for testing and demos.

Two parts, deliberately separated:

* The **limiters** (:class:`TokenBucketLimiter`, :class:`FixedWindowLimiter`) are
  pure, thread-safe ``allow()`` predicates. Tests drive these directly through
  :class:`~ratelimit_adjuster.client.InProcessProber` for fast, deterministic
  runs with no sockets.
* :class:`SimulatorServer` wraps a limiter in a real ``ThreadingHTTPServer`` so
  the HTTP path (and :class:`~ratelimit_adjuster.client.HttpProber`) can be
  exercised end-to-end via the CLI — without abusing a real third-party API.

Only the standard library is used, so the simulator adds no dependencies.
"""

from __future__ import annotations

import abc
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Callable


class RateLimiter(abc.ABC):
    @abc.abstractmethod
    def allow(self) -> bool:
        """Return True if a request is permitted now (and consume its budget)."""


class TokenBucketLimiter(RateLimiter):
    """Classic token bucket: capacity ``B``, refilling at ``r`` tokens/sec."""

    def __init__(self, capacity: float, refill_rate: float, *, clock: Callable[[], float] = time.monotonic):
        self.capacity = float(capacity)
        self.refill_rate = float(refill_rate)
        self._tokens = float(capacity)
        self._clock = clock
        self._last = clock()
        self._lock = threading.Lock()

    def allow(self) -> bool:
        with self._lock:
            now = self._clock()
            self._tokens = min(self.capacity, self._tokens + (now - self._last) * self.refill_rate)
            self._last = now
            if self._tokens >= 1.0:
                self._tokens -= 1.0
                return True
            return False


class FixedWindowLimiter(RateLimiter):
    """Fixed-window limiter: at most ``limit`` requests per ``window`` seconds."""

    def __init__(self, limit: int, window: float, *, clock: Callable[[], float] = time.monotonic):
        self.limit = int(limit)
        self.window = float(window)
        self._clock = clock
        self._count = 0
        self._start = clock()
        self._lock = threading.Lock()

    def allow(self) -> bool:
        with self._lock:
            now = self._clock()
            if now - self._start >= self.window:
                self._start = now
                self._count = 0
            if self._count < self.limit:
                self._count += 1
                return True
            return False


def _make_handler(limiter: RateLimiter):
    class _Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_GET(self):  # noqa: N802 (stdlib naming)
            if limiter.allow():
                self._respond(200, b'{"status":"ok"}')
            else:
                self._respond(429, b'{"error":"rate_limited"}')

        def _respond(self, code: int, body: bytes) -> None:
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args) -> None:  # silence per-request logging
            return

    return _Handler


class SimulatorServer:
    """Runs a limiter behind HTTP on a background thread."""

    def __init__(self, limiter: RateLimiter, host: str = "127.0.0.1", port: int = 0):
        self.limiter = limiter
        self._server = ThreadingHTTPServer((host, port), _make_handler(limiter))
        self._thread: threading.Thread | None = None

    @property
    def url(self) -> str:
        host, port = self._server.server_address[:2]
        return f"http://{host}:{port}/"

    def start(self) -> str:
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        return self.url

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        if self._thread is not None:
            self._thread.join(timeout=2)

    def __enter__(self) -> "SimulatorServer":
        self.start()
        return self

    def __exit__(self, *exc) -> None:
        self.stop()
