"""
WebSocketManager - market-data ingress.  Its ONLY jobs: stay connected, stay subscribed, publish ticks.

Original problems (all in the pre-change file):
  * on_data took an RLock and called strategy.evaluate_tick() ON the websocket thread; if that placed an order,
    the feed thread blocked for as long as the order path took (minutes, with the old retry/sleep loops).
  * on_data built `datetime.now(pytz.timezone(...))` on EVERY tick just to test the 15:18 cut-off.
  * on_error/on_close called sys.exit()/raise SystemExit.  In a non-main thread that only kills THAT thread:
    the process stayed "running" with positions open and no price feed.  (Zombie failure mode.)
  * connect() blocked forever, so TradingSystem's shutdown loop after it was unreachable.
  * subscribe_token() mutated a set that on_open iterated (`list(self.subscribed_tokens)`) from another thread
    => "Set changed size during iteration" / lost subscriptions.  Two on_error definitions; the first was dead code.
  * the SDK's own _on_error does time.sleep(retry_delay=10) and recursively reconnects INSIDE the callback.

Now:
  * on_data = parse -> TickMailbox.publish (O(1), no strategy call, no I/O, no pytz).
  * A supervisor thread owns the connection lifecycle: fresh SDK object per attempt (max_retry_attempt=0 so the SDK
    never sleeps/recurses in its callback), exponential backoff with jitter, resubscribe from the desired-set.
  * Subscription race closed: `connected` flag and the snapshot of `desired` are taken under ONE lock, and
    subscribe_token adds+checks under the same lock, so a token is either in on_open's snapshot or sent directly.
  * Stale-feed watchdog: connected but silent for stale_after_s during market hours => force reconnect.
  * Nothing here ever raises SystemExit / exits the process.
"""
import logging
import random
import threading
import time
from typing import Callable, Iterable, Optional, Set, Tuple

from core.concurrency import TickMailbox, monotonic_ns

log = logging.getLogger("TRADING_SYSTEM.ws")


def _default_factory(creds):
    from SmartApi.smartWebSocketV2 import SmartWebSocketV2          # imported lazily: keeps the module testable without the SDK
    return SmartWebSocketV2(*creds, max_retry_attempt=0)           # 0 => SDK hands failures to us instead of sleeping+recursing


class WebSocketManager:
    def __init__(self, auth_token, api_key, client_code, feed_token, mailbox: TickMailbox, *,
                 ws_factory: Optional[Callable] = None, exchange_type: int = 2, stale_after_s: float = 20.0,
                 expect_ticks: Callable[[], bool] = lambda: True, backoff: Iterable[float] = (1, 2, 4, 8, 15, 30),
                 credentials_provider: Optional[Callable[[], tuple]] = None, journal=None):
        self._creds = (auth_token, api_key, client_code, feed_token)
        self._creds_provider = credentials_provider            # e.g. re-login on reconnect if the session expired
        self._factory = ws_factory or _default_factory
        self.mailbox = mailbox
        self.exchange_type = exchange_type
        self.stale_after_s = stale_after_s
        self._expect_ticks = expect_ticks
        self._backoff = tuple(backoff)
        self.journal = journal

        self._lock = threading.Lock()
        self._desired: Set[Tuple[int, str]] = set()
        self._connected = False
        self._sws = None
        self._connected_ns = 0
        self._stop = threading.Event()
        self._connected_evt = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._watchdog: Optional[threading.Thread] = None
        self._corr = 0
        self.last_tick_ns = 0
        self.metrics = {"ticks": 0, "bad_messages": 0, "reconnects": 0, "stale_reconnects": 0}

    # ------------------------------------------------------------------ subscriptions
    def subscribe_token(self, token, exchange_type: Optional[int] = None) -> None:
        pair = (exchange_type or self.exchange_type, str(token))
        with self._lock:
            if pair in self._desired:
                return
            self._desired.add(pair)
            sws = self._sws if self._connected else None       # decided under the SAME lock on_open uses
        if sws is not None:
            self._send_subscribe(sws, [pair])                  # network send outside the lock
        else:
            log.info("token %s queued until websocket opens", pair[1])

    def subscribe_tokens(self, tokens: Iterable, exchange_type: Optional[int] = None) -> None:
        for t in tokens:
            self.subscribe_token(t, exchange_type)

    def subscribed_tokens(self) -> Set[str]:
        with self._lock:
            return {t for _, t in self._desired}

    def _send_subscribe(self, sws, pairs) -> None:
        by_exch = {}
        for e, t in pairs:
            by_exch.setdefault(e, []).append(t)
        token_list = [{"exchangeType": e, "tokens": ts} for e, ts in by_exch.items()]
        self._corr += 1
        try:
            sws.subscribe(f"ts{self._corr}", 1, token_list)
        except Exception as e:
            log.error("subscribe failed (%r) - forcing reconnect so the full set is re-sent", e)
            self._force_reconnect()

    # ------------------------------------------------------------------ callbacks (run on the SDK's thread)
    def _on_open(self, wsapp=None):
        with self._lock:
            sws = self._sws
            self._connected = True
            self._connected_ns = monotonic_ns()
            snapshot = list(self._desired)                     # copy taken atomically with `connected = True`
        log.info("WebSocket opened; subscribing %d tokens", len(snapshot))
        if self.journal:
            self.journal.append("WS_OPEN", {"tokens": len(snapshot)})
        if snapshot and sws is not None:
            self._send_subscribe(sws, snapshot)
        self._connected_evt.set()

    def _on_data(self, wsapp, message):
        try:
            token = message["token"]
            if token.__class__ is not str:
                token = str(token)
            now = monotonic_ns()
            self.last_tick_ns = now
            self.mailbox.publish(token, message["last_traded_price"], message.get("exchange_timestamp", 0), now)
            self.metrics["ticks"] += 1
        except Exception:
            self.metrics["bad_messages"] += 1
            if self.metrics["bad_messages"] <= 5 or self.metrics["bad_messages"] % 1000 == 0:
                log.exception("malformed tick (count=%d)", self.metrics["bad_messages"])

    def _on_error(self, wsapp, error=None):
        log.error("WebSocket error: %s", error)                # recovery is the supervisor's job; never exit here

    def _on_close(self, wsapp=None, *args):
        with self._lock:
            self._connected = False
            self._connected_evt.clear()
        log.warning("WebSocket closed")
        if self.journal:
            self.journal.append("WS_CLOSE", {})

    # ------------------------------------------------------------------ lifecycle
    def connect(self, wait: float = 0.0) -> bool:
        """Non-blocking: start the supervisor (the original blocked here forever). Optionally wait for first open."""
        if self._thread is None or not self._thread.is_alive():
            self._stop.clear()
            self._thread = threading.Thread(target=self._supervise, name="ws-supervisor", daemon=True)
            self._thread.start()
            self._watchdog = threading.Thread(target=self._watch, name="ws-watchdog", daemon=True)
            self._watchdog.start()
        return self._connected_evt.wait(wait) if wait else True

    def _supervise(self):
        attempt = 0
        while not self._stop.is_set():
            try:
                creds = self._creds_provider() if self._creds_provider else self._creds
                sws = self._factory(creds)
                sws.on_open, sws.on_data = self._on_open, self._on_data
                sws.on_error, sws.on_close = self._on_error, self._on_close
                with self._lock:
                    self._sws = sws
                started = time.monotonic()
                sws.connect()                                  # blocks until the connection ends (run_forever)
                if time.monotonic() - started > 30:
                    attempt = 0                                # it was healthy for a while: reset the backoff
            except Exception:
                log.exception("websocket connection attempt failed")
            finally:
                with self._lock:
                    self._connected = False
                    self._connected_evt.clear()
                    self._sws = None
            if self._stop.is_set():
                break
            delay = self._backoff[min(attempt, len(self._backoff) - 1)] * (0.75 + random.random() / 2)
            attempt += 1
            self.metrics["reconnects"] += 1
            log.warning("websocket disconnected; reconnecting in %.1fs (attempt %d)", delay, attempt)
            self._stop.wait(delay)

    def _watch(self):
        while not self._stop.wait(1.0):
            with self._lock:
                connected, since = self._connected, self._connected_ns
            if not connected or not self._expect_ticks():
                continue
            last = max(self.last_tick_ns, since)
            if (monotonic_ns() - last) / 1e9 > self.stale_after_s:
                self.metrics["stale_reconnects"] += 1
                log.error("feed stale for >%.0fs while market is open - forcing reconnect", self.stale_after_s)
                self._force_reconnect()

    def _force_reconnect(self):
        with self._lock:
            sws = self._sws
        if sws is not None:
            try:
                sws.close_connection()                         # makes run_forever() return; supervisor reconnects
            except Exception:
                log.exception("close_connection failed")

    def is_connected(self) -> bool:
        return self._connected

    def close(self) -> None:
        """Idempotent; never raises; does not exit the process."""
        self._stop.set()
        with self._lock:
            sws = self._sws
        if sws is not None:
            try:
                sws.close_connection()
            except Exception as e:
                log.error("WebSocket close failed: %r", e)
        for t in (self._thread, self._watchdog):
            if t and t is not threading.current_thread():
                t.join(3)
