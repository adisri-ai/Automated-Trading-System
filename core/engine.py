"""
Engine: the single-writer "actor" that owns all strategy state.

Problem in the original design
------------------------------
`WebSocketManager.on_data` took an RLock and called `strategy.evaluate_tick()` *on the websocket thread*.
Meanwhile `OrderManager` monitor threads called `strategy.on_order_complete()` and
`strategy.serialize()` from other threads.  Three threads mutated/read the same strategy object with no
common lock (the RLocks were per-manager, so they excluded nothing).  And because evaluate_tick could place
an order - whose retry loop `sleep(60)`s - the *feed thread itself* blocked for minutes with the lock held.

Design here
-----------
                 ┌─ websocket thread ──► TickMailbox (conflating, O(1)) ─┐
                 │                                                        ▼
  broker/UI/tracker threads ──► Engine.post(fn) ──► control inbox ──►  ENGINE THREAD  ──► strategy.*
                                                                         (the ONLY thread that
                                                                          touches strategy state)

* Single-writer principle: strategy callbacks (evaluate_tick, on_order_placed, on_order_complete,
  serialize ...) all run on one thread => no data races *by construction*, nothing to lock.
* Control events (fills, UI commands) are drained before ticks: state changes outrank price changes.
* `pump()` lets the engine thread wait for an order to finish *without* deadlocking itself
  (it keeps servicing control events while it waits).
* Failure policy is fail-safe: repeated strategy exceptions HALT trading (orders refused, ticks no
  longer evaluated) instead of silently looping or exiting the process with live positions.
"""
import collections
import logging
import threading
import time
from concurrent.futures import Future
from typing import Callable, Optional

from core.concurrency import LatencyStats, TickMailbox, monotonic_ns
from core.rt import apply_thread_tuning

log = logging.getLogger("TRADING_SYSTEM.engine")


class Engine:
    IDLE_TIMEOUT = 0.25          # wake periodically only to check deadline/stop - zero CPU otherwise

    def __init__(self, strategy, *, session_deadline_epoch: Optional[float] = None,
                 max_consecutive_errors: int = 5, on_halt: Optional[Callable[[str], None]] = None):
        self.strategy = strategy
        self.wake = threading.Event()
        self.mailbox = TickMailbox(self.wake)
        self.market_data = {}                       # token -> ltp (rupees). Written ONLY by the engine thread.
        self._inbox = collections.deque()           # deque.append/popleft are atomic under the GIL
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._tid: Optional[int] = None
        self.session_deadline = session_deadline_epoch
        self.session_over = threading.Event()
        self.halted = threading.Event()
        self.halt_reason: Optional[str] = None
        self.crashed = threading.Event()
        self._max_err = max_consecutive_errors
        self._errors = 0
        self._on_halt = on_halt
        self.ticks_dispatched = 0
        self.tick_to_dispatch = LatencyStats()      # websocket-callback -> strategy.evaluate_tick entry
        self.strategy_time = LatencyStats()
        self.last_loop_ns = monotonic_ns()

    # ------------------------------------------------------------------ lifecycle
    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, name="engine", daemon=True)
        self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        self.wake.set()
        t = self._thread
        if t and t is not threading.current_thread():
            t.join(timeout)

    def is_alive(self) -> bool:
        return bool(self._thread and self._thread.is_alive())

    def on_engine_thread(self) -> bool:
        return threading.get_ident() == self._tid

    # ------------------------------------------------------------------ policy
    def trading_allowed(self) -> bool:
        return not (self.halted.is_set() or self.session_over.is_set() or self.crashed.is_set())

    def halt(self, reason: str) -> None:
        if self.halted.is_set():
            return
        self.halt_reason = reason
        self.halted.set()
        log.critical("ENGINE HALTED: %s  (orders refused, ticks no longer evaluated; fills still applied)", reason)
        if self._on_halt:
            try:
                self._on_halt(reason)
            except Exception:
                log.exception("on_halt hook failed")

    # ------------------------------------------------------------------ cross-thread entry points
    def post(self, fn: Callable, *args, **kwargs) -> None:
        """Run fn(*args, **kwargs) on the engine thread, soon, in FIFO order. Never blocks."""
        self._inbox.append((fn, args, kwargs))
        self.wake.set()

    def call(self, fn: Callable, *args, timeout: Optional[float] = 10.0, **kwargs):
        """Run on the engine thread and return the result (inline if already on it)."""
        if self.on_engine_thread():
            return fn(*args, **kwargs)
        fut: Future = Future()

        def runner():
            try:
                fut.set_result(fn(*args, **kwargs))
            except BaseException as e:           # propagate to the caller, never kill the engine
                fut.set_exception(e)
        self.post(runner)
        return fut.result(timeout)

    def pump(self, predicate: Callable[[], bool], timeout: float) -> bool:
        """Engine-thread only.  Wait until predicate() is true while still servicing control events.

        This is what makes `wait_for_orders()` safe to call from inside evaluate_tick: the fill that
        will satisfy the predicate is delivered through the same inbox this loop drains.  A plain
        Condition.wait() here would self-deadlock.  Ticks stay conflated in the mailbox meanwhile."""
        assert self.on_engine_thread(), "pump() must be called on the engine thread"
        end = time.monotonic() + timeout
        while not predicate():
            remaining = end - time.monotonic()
            if remaining <= 0 or self._stop.is_set():
                return predicate()
            self.wake.clear()
            if self._drain_control():
                continue
            if predicate():
                break
            self.wake.wait(min(remaining, 0.05))
        return True

    # ------------------------------------------------------------------ the loop
    def _run(self) -> None:
        self._tid = threading.get_ident()
        apply_thread_tuning("ENGINE")
        try:
            while not self._stop.is_set():
                self.wake.clear()                        # clear BEFORE draining: a publish after this
                worked = self._drain_control()           # re-sets the flag, so no wakeup can be lost
                worked = self._drain_ticks() or worked
                self.last_loop_ns = monotonic_ns()
                if (self.session_deadline and not self.session_over.is_set()
                        and time.time() >= self.session_deadline):
                    log.info("session deadline reached - engine stops evaluating ticks")
                    self.session_over.set()
                if not worked:
                    self.wake.wait(self.IDLE_TIMEOUT)
            self._drain_control()                        # final drain so queued fills are not lost on stop
        except BaseException:
            log.critical("ENGINE THREAD CRASHED", exc_info=True)
            self.crashed.set()
            self.halt("engine thread crashed")

    def _drain_control(self) -> bool:
        did = False
        inbox = self._inbox
        while inbox:
            try:
                fn, args, kwargs = inbox.popleft()
            except IndexError:
                break
            did = True
            try:
                fn(*args, **kwargs)
            except Exception:
                log.exception("control event failed: %r", getattr(fn, "__name__", fn))
        return did

    def _drain_ticks(self) -> bool:
        batch = self.mailbox.drain()
        if not batch:
            return False
        md = self.market_data
        for token, tick in batch:                        # refresh ALL tokens first so the strategy sees one
            md[token] = tick[0] / 100                    # consistent snapshot, not a half-updated one
        if self.halted.is_set() or self.session_over.is_set():
            return True
        evaluate = self.strategy.evaluate_tick
        for token, (paise, _exch_ts, recv_ns) in batch:
            if self._inbox:                              # fills/commands outrank prices
                self._drain_control()
            if self.halted.is_set():
                break
            t0 = monotonic_ns()
            self.tick_to_dispatch.record(t0 - recv_ns)
            try:
                evaluate(token, paise / 100, md)
                self._errors = 0
            except Exception:
                self._errors += 1
                log.exception("evaluate_tick failed (%d/%d consecutive)", self._errors, self._max_err)
                if self._errors >= self._max_err:
                    self.halt(f"{self._errors} consecutive evaluate_tick failures")
            self.strategy_time.record(monotonic_ns() - t0)
            self.ticks_dispatched += 1
        return True

    def stats(self) -> dict:
        return {"ticks_dispatched": self.ticks_dispatched, "published": self.mailbox.published,
                "conflated": self.mailbox.conflated, "tick_to_dispatch": self.tick_to_dispatch.summary(),
                "strategy": self.strategy_time.summary(), "halted": self.halted.is_set()}
