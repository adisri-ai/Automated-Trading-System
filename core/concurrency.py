"""
Small, dependency-free concurrency primitives used by the hot path.

Design rule for this whole system:  *no blocking I/O while holding a lock, no lock held across a callback.*
"""
import threading
import time
from typing import Dict, Iterable, List, Optional, Tuple

monotonic_ns = time.monotonic_ns


class TickMailbox:
    """Multi-producer / single-consumer, **conflating** latest-value mailbox.

    Producer (websocket thread):  publish(token, ltp_paise, exch_ts, recv_ns)   -> O(1), never blocks on I/O
    Consumer (engine thread)   :  drain() -> [(token, (ltp_paise, exch_ts, recv_ns)), ...]

    Why conflate instead of queueing every tick?
      A trading decision depends on the *current* price.  If the strategy is busy for 50 ms (say, placing
      an order) and 200 ticks pile up in a FIFO, it would process 200 stale prices before seeing the live
      one - queueing delay turns into trading-on-the-past.  Conflation bounds staleness to one tick
      and bounds memory to one slot per token (this is the same idea as a "latest value" register
      in a lock-free market-data handler).

    The lock protects two dict operations (nanoseconds); it is never held across I/O or callbacks.
    `wake` is shared with the engine so one Event.wait() covers both ticks and control events.
    """

    def __init__(self, wake: Optional[threading.Event] = None):
        self._lock = threading.Lock()
        self._latest: Dict[str, Tuple[int, int, int]] = {}
        self._dirty: Dict[str, None] = {}            # insertion-ordered set
        self.wake = wake or threading.Event()
        self.published = 0
        self.conflated = 0

    def publish(self, token: str, ltp_paise: int, exch_ts: int = 0, recv_ns: Optional[int] = None) -> None:
        tick = (ltp_paise, exch_ts, recv_ns if recv_ns is not None else monotonic_ns())
        with self._lock:
            if token in self._dirty:
                self.conflated += 1
            self._latest[token] = tick
            self._dirty[token] = None
            self.published += 1
        self.wake.set()

    def drain(self) -> List[Tuple[str, Tuple[int, int, int]]]:
        with self._lock:
            if not self._dirty:
                return []
            dirty, self._dirty = self._dirty, {}
            return [(t, self._latest[t]) for t in dirty]

    def latest(self, token: str) -> Optional[Tuple[int, int, int]]:
        # A tuple is immutable and dict.get is atomic under the GIL: safe lock-free read from any thread.
        return self._latest.get(token)

    def fresh_ltp_paise(self, token: str, max_age_ms: float = 1000.0) -> Optional[int]:
        t = self._latest.get(token)
        if t is None:
            return None
        if (monotonic_ns() - t[2]) / 1e6 > max_age_ms:
            return None
        return t[0]


class LatencyStats:
    """Fixed-size ring of nanosecond samples; O(1) record, percentiles on demand."""

    def __init__(self, size: int = 8192):
        self._buf = [0] * size
        self._n = 0
        self._size = size
        self.max_ns = 0

    def record(self, ns: int) -> None:                # single writer (engine thread)
        self._buf[self._n % self._size] = ns
        self._n += 1
        if ns > self.max_ns:
            self.max_ns = ns

    def summary(self) -> dict:
        n = min(self._n, self._size)
        if n == 0:
            return {"count": 0}
        s = sorted(self._buf[:n])
        pick = lambda q: s[min(n - 1, int(q * n))]
        return {"count": self._n, "p50_us": pick(0.50) / 1e3, "p99_us": pick(0.99) / 1e3,
                "p999_us": pick(0.999) / 1e3, "max_us": self.max_ns / 1e3}
