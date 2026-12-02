"""
Thin, thread-safe façade over the SmartConnect REST client.

* Token-bucket rate limiting per endpoint class (SmartAPI enforces per-second quotas; getting throttled
  mid-order is worse than waiting a few ms).  Limits are conservative defaults - tune to your account.
* Idempotency classes:
      NON-idempotent (place_order, cancel_order) : exactly ONE attempt, never retried here.
          A timeout does not mean "not placed"; the OrderManager reconciles against the order book instead.
      Idempotent reads (order_book, ltp, positions, rms) : bounded retries with backoff.
* Per-call latency recorded so the numbers in docs/ can be reproduced on your own machine.

No lock is held across a network call; each limiter only guards its own few arithmetic operations.
"""
import logging
import threading
import time
from typing import Callable, Dict, Optional

from core.concurrency import LatencyStats

log = logging.getLogger("TRADING_SYSTEM.gateway")


class RateLimiter:
    """Token bucket: `rate` tokens/s, up to `burst` stored."""

    def __init__(self, rate: float, burst: Optional[int] = None):
        self.rate = float(rate)
        self.burst = float(burst if burst is not None else max(1, int(rate)))
        self._tokens = self.burst
        self._t = time.monotonic()
        self._lock = threading.Lock()

    def acquire(self, timeout: float = 2.0) -> bool:
        end = time.monotonic() + timeout
        while True:
            with self._lock:
                now = time.monotonic()
                self._tokens = min(self.burst, self._tokens + (now - self._t) * self.rate)
                self._t = now
                if self._tokens >= 1.0:
                    self._tokens -= 1.0
                    return True
                wait = (1.0 - self._tokens) / self.rate
            if time.monotonic() + wait > end:
                return False
            time.sleep(wait)                       # sleep OUTSIDE the lock


DEFAULT_LIMITS = {          # (rate/s, burst)  - conservative; documented place-order quota is higher
    "order": (10, 5),
    "order_book": (3, 2),
    "ltp": (5, 3),
    "positions": (1, 1),
    "other": (2, 2),
}


class BrokerGateway:
    def __init__(self, smart_api, limits: Optional[Dict[str, tuple]] = None):
        self.smart_api = smart_api
        lim = dict(DEFAULT_LIMITS)
        if limits:
            lim.update(limits)
        self._lim = {k: RateLimiter(*v) for k, v in lim.items()}
        self.stats: Dict[str, LatencyStats] = {k: LatencyStats(1024) for k in lim}

    def _call(self, cls: str, fn: Callable, *a, retries: int = 0, **kw):
        lim = self._lim[cls]
        delay = 0.2
        for attempt in range(retries + 1):
            if not lim.acquire():
                raise TimeoutError(f"rate limiter timeout for {cls}")
            t0 = time.perf_counter_ns()
            try:
                return fn(*a, **kw)
            except Exception:
                if attempt >= retries:
                    raise
                log.warning("%s failed (attempt %d/%d), retrying in %.1fs", cls, attempt + 1, retries + 1, delay)
                time.sleep(delay)
                delay *= 2
            finally:
                self.stats[cls].record(time.perf_counter_ns() - t0)

    # -------- NON-idempotent: single attempt
    def place_order(self, params: dict):
        return self._call("order", self.smart_api.placeOrder, params)

    def cancel_order(self, order_id: str, variety: str = "NORMAL"):
        return self._call("order", self.smart_api.cancelOrder, order_id, variety)

    # -------- idempotent reads
    def order_book(self):
        return self._call("order_book", self.smart_api.orderBook)

    def ltp(self, exchange: str, symbol: str, token: str):
        return self._call("ltp", self.smart_api.ltpData, exchange=exchange, tradingsymbol=symbol,
                          symboltoken=token, retries=2)

    def positions(self):
        return self._call("positions", self.smart_api.position, retries=2)

    def rms(self):
        return self._call("other", self.smart_api.rmsLimit, retries=2)

    # -------- keep one TLS connection warm (idle connections are dropped by load balancers)
    def start_keepalive(self, interval_s: float = 20.0, active=lambda: True):
        def loop():
            while not self._ka_stop.wait(interval_s):
                if not active():
                    continue
                try:
                    self._call("other", self.smart_api.rmsLimit)
                except Exception as e:
                    log.debug("keepalive ping failed: %r", e)
        self._ka_stop = threading.Event()
        t = threading.Thread(target=loop, name="http-keepalive", daemon=True)
        t.start()
        return t

    def stop_keepalive(self):
        ev = getattr(self, "_ka_stop", None)
        if ev:
            ev.set()

    def latency_summary(self) -> dict:
        return {k: v.summary() for k, v in self.stats.items() if v._n}
