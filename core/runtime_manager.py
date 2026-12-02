"""
RuntimeManager - ordered startup / shutdown of the whole system.

Original problems:
  * shutdown() ended with sys.exit().  Called from a worker thread that only kills that thread; called twice
    (manual stop racing the 15:18 timer) it ran the sequence twice.  It is now idempotent and never exits the process.
  * it saved state FIRST, then closed the websocket - ticks/fills arriving in between mutated state after the save.
  * it logged out with the literal string "CLIENT_CODE".

Shutdown order (each step isolated: a failure is logged, the rest still run):
    1. order manager stops accepting orders, briefly drains in-flight ones (anything unfinished is recovered on restart)
    2. websocket closed             -> no new ticks
    3. engine stopped (drains its control inbox, so queued fills reach the strategy)
    4. FINAL durable snapshot       -> taken only after every writer is quiet, so it is consistent
    5. journal SESSION_END marker (durable) + close   -> next start can tell a clean stop from a crash
    6. broker logout, release the single-instance lock
"""
import logging
import threading
import time
from typing import Optional

from core.recovery import recover
from core.rt import apply_process_tuning

log = logging.getLogger("TRADING_SYSTEM.runtime")


class RuntimeManager:
    def __init__(self, websocket_manager, repository, strategy, broker, *, engine=None, order_manager=None,
                 journal=None, instance_lock=None, drain_timeout_s: float = 20.0):
        self.websocket_manager = websocket_manager
        self.repository = repository
        self.strategy = strategy
        self.broker = broker
        self.engine = engine
        self.order_manager = order_manager
        self.journal = journal
        self.instance_lock = instance_lock
        self.drain_timeout_s = drain_timeout_s
        self._state_lock = threading.Lock()
        self._started = False
        self._shutdown_started = False
        self.shutdown_done = threading.Event()

    # ------------------------------------------------------------------ startup
    def start(self) -> dict:
        """Precondition: strategy.initialize() has already restored the strategy's own state."""
        with self._state_lock:
            if self._started:
                return {}
            self._started = True
        report = {}
        if self.order_manager is not None and self.journal is not None:
            report = recover(self.repository, self.journal, self.order_manager)
        apply_process_tuning()
        if self.engine is not None:
            self.engine.start()
        if self.order_manager is not None:
            self.order_manager.start()
        self.websocket_manager.connect()                  # non-blocking
        return report

    def watchdog_ok(self, stall_s: float = 60.0) -> bool:
        if self.engine is None:
            return True
        if not self.engine.is_alive():
            return False
        stalled = (time.monotonic_ns() - self.engine.last_loop_ns) / 1e9
        if stalled > stall_s:
            log.critical("engine loop has not progressed for %.0fs", stalled)
        return True

    # ------------------------------------------------------------------ shutdown
    def shutdown(self, reason: str = "requested") -> None:
        with self._state_lock:
            if self._shutdown_started:
                self.shutdown_done.wait(self.drain_timeout_s + 15)    # a concurrent caller just waits for the first
                return
            self._shutdown_started = True
        log.info("Initiating shutdown: %s", reason)

        def step(name, fn):
            try:
                fn()
            except Exception:
                log.exception("shutdown step failed: %s", name)

        if self.order_manager is not None:
            halted = self.order_manager.halted
            step("order manager close", lambda: self.order_manager.close(0 if halted else self.drain_timeout_s))
        step("websocket close", self.websocket_manager.close)
        gw = getattr(self.broker, "gateway", None)
        if gw is not None:
            step("http keepalive stop", gw.stop_keepalive)
        if self.engine is not None:
            step("engine stop", lambda: self.engine.stop(10))

        def final_snapshot():
            state = self.strategy.serialize() if self.strategy is not None else {}
            self.repository.save(state, wait=True)           # durable before we say goodbye
        step("final snapshot", final_snapshot)
        step("repository close", self.repository.close)

        if self.journal is not None:
            def close_journal():
                self.journal.append("SESSION_END", {"reason": reason}, durable=True)
                self.journal.close()
            step("journal close", close_journal)

        step("broker logout", self.broker.terminateSession)
        if self.instance_lock is not None:
            step("release instance lock", self.instance_lock.release)
        log.info("Shutdown complete")
        self.shutdown_done.set()
