"""
OrderManager - exactly-once, crash-recoverable order execution.

Public API is unchanged:  buy(symbol, token, qty, price=None) / sell(symbol, token, qty) -> order id | None,
wait_for_orders(timeout), `.strategy`, `.pending_orders`.

What was wrong before (all reproduced/derived from the original source):
  1. buy()/sell() held `self.lock` for the WHOLE retry loop including `time.sleep(60)` x5, and were called
     from the websocket thread => feed frozen for minutes with a lock held.
  2. `pending_orders` was a bare bool set in 6 places; any exception between set-True and the final
     set-False (e.g. strategy.on_order_placed raising) left it True forever => trading silently stopped.
  3. Blind retry of placeOrder (in SmartApiOrders) => a timeout after the broker accepted the order
     produced DUPLICATE orders.  Recovery then matched ANY order with the same symbol/qty (including
     stale completed ones), and the SELL path searched for transactiontype == "BUY" (copy-paste bug).
  4. monitor_order saved state BEFORE telling the strategy about the fill and cleared the pending flag
     BEFORE the strategy updated => a window in which a second order could be fired on stale state.
  5. Orders still live at the 300 s timeout were abandoned, not cancelled => untracked live exposure.
  6. One polling thread per order, orderBook every 5 s; `positions_manager.refresh_positions` did not exist.

Design now:
  * INTENT is journaled durably BEFORE the network call; the broker receives our client id as `ordertag`.
    After any ambiguity we reconcile against the broker's order book by tag - never guess, never double-send.
  * Admission gate = "orders that are live OR finished-but-not-yet-delivered-to-the-strategy".  It is derived
    from the order table, so it cannot leak: every order reaches a terminal state and is delivered exactly once.
  * Terminal outcomes are delivered to the strategy on the ENGINE thread (single writer); only after the strategy
    callback returns is the outcome marked applied, a snapshot written, and the gate released.
  * Lock discipline: self._lock is never held across network I/O or a strategy callback.
  * Fail-safe: ambiguous/inconsistent situations (unknown outcome, partial fill then cancel, strategy callback
    crash) HALT trading and log CRITICAL instead of guessing.
"""
import logging
import threading
import time
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional

from core.order_state import LIVE, Order, OrderTable, TERMINAL
from persistence.journal import NullJournal

log = logging.getLogger("TRADING_SYSTEM.orders")


@dataclass
class OrderConfig:
    max_inflight: int = 1               # original semantics: strictly sequential legs
    fill_timeout_s: float = 300.0       # same as the original 300 s monitor window ...
    cancel_grace_s: float = 30.0        # ... but we now CANCEL instead of abandoning
    poll_interval_s: float = 0.3
    reconcile_gap_s: float = 0.5
    reconcile_reads: int = 2            # consecutive order-book reads that must lack the tag before we call it "not placed"
    reconcile_window_s: float = 8.0
    place_attempts: int = 2
    price_max_age_ms: float = 1000.0
    unknown_halt_s: float = 300.0
    tick_paise: int = 5                 # NSE options tick = Rs 0.05
    buy_collar_pct: int = 1             # marketable limit: +1% / -1% (original behaviour)
    exchange: str = "NFO"
    producttype: str = "CARRYFORWARD"
    variety: str = "NORMAL"


def buy_limit_paise(ltp_paise: int, collar_pct: int = 1, tick: int = 5) -> int:
    """ceil(ltp*(1+c)) rounded UP to the tick - integer arithmetic only (no float drift)."""
    x = (ltp_paise * (100 + collar_pct) + 99) // 100
    return -(-x // tick) * tick


def sell_limit_paise(ltp_paise: int, collar_pct: int = 1, tick: int = 5) -> int:
    """floor(ltp*(1-c)) rounded DOWN to the tick. (Original float math lost a tick on e.g. 0.35 -> 0.30.)"""
    x = (ltp_paise * (100 - collar_pct)) // 100
    return max(tick, x // tick * tick)


class OrderManager:
    def __init__(self, broker_orders, repository, positions_manager, fund_manager, strategy=None, *,
                 journal=None, engine=None, gateway=None, ltp_source: Optional[Callable[[str], Optional[int]]] = None,
                 config: Optional[OrderConfig] = None):
        self.broker_orders = broker_orders
        self.repository = repository
        self.positions_manager = positions_manager
        self.fund_manager = fund_manager
        self.strategy = strategy
        self.journal = journal or NullJournal()
        self.engine = engine
        self.cfg = config or OrderConfig()
        if gateway is None:
            from broker.smartapi_utils.gateway import BrokerGateway
            gateway = BrokerGateway(broker_orders.smart_api)
        self.gw = gateway
        self.ltp_source = ltp_source

        self._lock = threading.RLock()
        self._cv = threading.Condition(self._lock)
        self.table = OrderTable()
        self._submitting = set()                 # cids currently inside _send (tracker must not touch them)
        self._place_started: Dict[str, bool] = {}   # cid -> a placeOrder call may have reached the broker
        self._baseline_ids = None                # broker order ids that existed before this process started
        self._counter = 0
        self._closing = False
        self._halted = False
        self._stop = threading.Event()
        self._tracker: Optional[threading.Thread] = None
        self._need_refresh = False
        self.metrics = {"placed": 0, "rejected": 0, "duplicates_prevented": 0, "reconciled": 0}

        if repository is not None and getattr(repository, "orders_provider", None) is None:
            repository.orders_provider = self.orders_snapshot

    # ================================================================== introspection
    def orders_snapshot(self):
        with self._lock:
            return self.journal.last_seq, self.table.to_dict()

    @property
    def pending_orders(self) -> bool:            # backwards-compatible read-only view of the old bool
        with self._lock:
            return bool(self.table.occupying())

    def has_pending(self) -> bool:
        return self.pending_orders

    def _idle(self) -> bool:
        with self._lock:
            return self._halted or not self.table.occupying()

    @property
    def halted(self) -> bool:
        return self._halted

    # ================================================================== lifecycle
    def start(self) -> None:
        if self._tracker and self._tracker.is_alive():
            return
        self._stop.clear()
        self._tracker = threading.Thread(target=self._track_loop, name="order-tracker", daemon=True)
        self._tracker.start()

    def close(self, drain_timeout: float = 0.0) -> None:
        """Stop accepting new orders; optionally wait for in-flight ones; stop the tracker."""
        with self._lock:
            self._closing = True
        if drain_timeout > 0 and not (self.engine and self.engine.on_engine_thread()):
            with self._cv:
                self._cv.wait_for(self._idle, drain_timeout)
        self._stop.set()
        with self._cv:
            self._cv.notify_all()
        if self._tracker and self._tracker is not threading.current_thread():
            self._tracker.join(5)

    # ================================================================== public API
    def buy(self, symbol, token, qty, price=None):
        return self._submit("BUY", symbol, str(token), int(qty))

    def sell(self, symbol, token, qty):
        return self._submit("SELL", symbol, str(token), int(qty))

    def wait_for_orders(self, timeout=300) -> bool:
        """Block until no order is live/undelivered.  Safe to call from inside evaluate_tick: on the engine thread
        it keeps servicing the engine inbox (where the fill that satisfies the wait is delivered)."""
        if self.engine is not None and self.engine.on_engine_thread():
            return self.engine.pump(self._idle, timeout)
        with self._cv:
            return self._cv.wait_for(self._idle, timeout)

    # ================================================================== journal + table (single choke point)
    def _emit(self, etype: str, data: dict, durable: bool = False) -> int:
        """Caller must hold self._lock.  Journal first, then apply the identical event to the table."""
        data = dict(data)
        data.setdefault("ts", time.time_ns())
        seq = self.journal.append(etype, data, durable=False)
        self.table.apply(etype, data)
        return seq

    def _new_cid(self) -> str:
        self._counter += 1
        return "TS" + format(int(time.time() * 1000), "x")[-9:] + format(self._counter, "02x")

    def _call_strategy(self, name: str, **kw):
        fn = getattr(self.strategy, name, None) if self.strategy is not None else None
        if fn is not None:
            return fn(**kw)

    def _on_engine(self, fn: Callable) -> None:
        """Run fn on the engine thread (inline if we already are on it); inline on the caller if there is no engine."""
        if self.engine is None or self.engine.on_engine_thread():
            fn()
        else:
            self.engine.post(fn)

    # ================================================================== submit
    def _submit(self, side: str, symbol: str, token: str, qty: int):
        with self._lock:
            if self._closing:
                log.warning("%s %s refused: shutting down", side, symbol)
                return None
            if self._halted or (self.engine is not None and not self.engine.trading_allowed()):
                log.warning("%s %s refused: trading halted/session over", side, symbol)
                return None
            if len(self.table.occupying()) >= self.cfg.max_inflight:
                log.info("Pending order exists: %s %s", side, symbol)
                return None
            cid = self._new_cid()
            seq = self._emit("ORDER_INTENT", {"cid": cid, "symbol": symbol, "token": token, "side": side, "qty": qty})
            self._submitting.add(cid)
            order = self.table.get(cid)
        # --- outside the lock: make the intent durable BEFORE anything can reach the broker
        self.journal.sync(seq)
        log.info("ORDER_INTENT %s %s %s x%d", cid, side, symbol, qty)
        try:
            return self._send(order)
        except BaseException as e:                           # never leak the gate, never lose track
            log.critical("unexpected error submitting %s: %r", cid, e, exc_info=True)
            with self._lock:
                if order.state == "INTENT":
                    if self._place_started.get(cid):
                        self._emit("ORDER_STATUS", {"cid": cid, "state": "UNKNOWN", "reason": f"exception after send: {e!r}"})
                    else:
                        self._emit("ORDER_STATUS", {"cid": cid, "state": "REJECTED", "reason": f"internal error: {e!r}"})
            if not isinstance(e, Exception):
                raise
            return None
        finally:
            with self._lock:
                self._submitting.discard(cid)
                self._place_started.pop(cid, None)
                terminal_undelivered = order.terminal and not order.applied
                self._cv.notify_all()
            if terminal_undelivered:
                self._schedule_delivery(cid)
            self._kick_tracker()

    def _limit_price(self, order: Order) -> Optional[int]:
        ltp = None
        if self.ltp_source is not None:
            ltp = self.ltp_source(order.token)             # fresh websocket price: no REST round-trip on the hot path
        if ltp is None:
            r = self.gw.ltp(self.cfg.exchange, order.symbol, order.token)
            data = (r or {}).get("data")
            if not data:
                return None
            ltp = int(round(float(data["ltp"]) * 100))
        if ltp <= 0:
            return None
        if order.side == "BUY":
            return buy_limit_paise(ltp, self.cfg.buy_collar_pct, self.cfg.tick_paise)
        return sell_limit_paise(ltp, self.cfg.buy_collar_pct, self.cfg.tick_paise)

    def _send(self, order: Order):
        cfg = self.cfg
        params = {"variety": cfg.variety, "tradingsymbol": order.symbol, "symboltoken": order.token,
                  "transactiontype": order.side, "exchange": cfg.exchange, "ordertype": "LIMIT",
                  "producttype": cfg.producttype, "duration": "DAY", "quantity": order.qty,
                  "ordertag": order.tag}
        for attempt in range(cfg.place_attempts):
            try:
                px = self._limit_price(order)
            except Exception as e:
                log.error("price lookup failed for %s: %r", order.symbol, e)
                px = None
            if px is None:
                self._finish(order, "REJECTED", "no usable price")
                return None
            params["price"] = f"{px / 100:.2f}"
            with self._lock:
                self._place_started[order.cid] = True
            try:
                broker_id = self.gw.place_order(params)
            except Exception as e:
                # AMBIGUOUS: the broker may or may not have the order. Reconcile - do NOT blindly resend.
                log.error("place_order raised for %s (%r) - reconciling against order book", order.cid, e)
                outcome = self._reconcile_by_tag(order)
                if outcome == "FOUND":
                    self.metrics["duplicates_prevented"] += 1
                    return order.broker_id
                if outcome == "UNKNOWN":
                    self._finish(order, "UNKNOWN", "place_order failed and order book unreadable")
                    return None
                with self._lock:
                    self._place_started.pop(order.cid, None)
                continue                                      # confirmed absent twice -> safe to retry
            if not broker_id:
                self._finish(order, "REJECTED", "broker returned no order id")
                return None
            self._acked(order, str(broker_id), px)
            return str(broker_id)
        self._finish(order, "REJECTED", f"place failed after {cfg.place_attempts} attempts (confirmed absent)")
        return None

    def _acked(self, order: Order, broker_id: str, px: int):
        self.metrics["placed"] += 1
        log.info("ORDER_ACKED %s broker_id=%s limit=%.2f", order.cid, broker_id, px / 100)
        # tell the strategy first (on the engine thread), then expose the live order to the tracker
        self._on_engine(lambda: self._call_strategy("on_order_placed", symbol=order.symbol, side=order.side,
                                                    order_id=broker_id))
        with self._lock:
            self._emit("ORDER_ACKED", {"cid": order.cid, "broker_id": broker_id, "limit_paise": px})
        self._on_engine(self._checkpoint)

    def _finish(self, order: Order, state: str, reason: str):
        with self._lock:
            self._emit("ORDER_STATUS", {"cid": order.cid, "state": state, "reason": reason}, durable=True)
        if state == "REJECTED":
            self.metrics["rejected"] += 1
        (log.critical if state == "UNKNOWN" else log.warning)("ORDER %s %s: %s", state, order.cid, reason)

    # ================================================================== reconciliation (broker = source of truth)
    def _book_rows(self) -> Optional[List[dict]]:
        try:
            book = self.gw.order_book()
        except Exception as e:
            log.warning("order book read failed: %r", e)
            return None
        if not book or book.get("data") is None:
            return [] if (book and book.get("status")) else None
        return book["data"]

    def _match(self, order: Order, rows: List[dict]) -> Optional[dict]:
        for r in rows:
            if r.get("ordertag") == order.tag:
                return r
        if self._baseline_ids is None:
            return None                                       # heuristic fallback disabled until a baseline exists
        known = {o.broker_id for o in self.table.orders.values() if o.broker_id}
        for r in rows:
            oid = r.get("orderid")
            if (not r.get("ordertag") and oid not in known and oid not in self._baseline_ids
                    and r.get("tradingsymbol") == order.symbol and r.get("transactiontype") == order.side
                    and int(float(r.get("quantity", 0))) == order.qty):
                return r
        return None

    def _reconcile_by_tag(self, order: Order) -> str:
        end = time.monotonic() + self.cfg.reconcile_window_s
        absent = 0
        while time.monotonic() < end:
            rows = self._book_rows()
            if rows is None:
                time.sleep(self.cfg.reconcile_gap_s)
                continue
            with self._lock:
                row = self._match(order, rows)
            if row is not None:
                self.metrics["reconciled"] += 1
                px = order.limit_paise
                with self._lock:
                    self._emit("ORDER_ACKED", {"cid": order.cid, "broker_id": str(row["orderid"]), "limit_paise": px})
                    self._apply_row(order, row)
                self._on_engine(lambda: self._call_strategy("on_order_placed", symbol=order.symbol, side=order.side,
                                                            order_id=str(row["orderid"])))
                self._on_engine(self._checkpoint)
                return "FOUND"
            absent += 1
            if absent >= self.cfg.reconcile_reads:
                return "ABSENT"
            time.sleep(self.cfg.reconcile_gap_s)
        return "UNKNOWN"

    def _apply_row(self, order: Order, row: dict) -> bool:
        """Map a broker order-book row onto the state machine.  Caller holds self._lock.  Emits only on change."""
        status = str(row.get("status") or row.get("orderstatus") or "").lower()
        try:
            filled = int(float(row.get("filledshares") or 0))
        except (TypeError, ValueError):
            filled = 0
        avg = row.get("averageprice")
        avg_paise = int(round(float(avg) * 100)) if avg not in (None, "", 0, "0") else 0
        if status == "complete":
            new, filled = "FILLED", (filled or order.qty)
        elif status == "rejected":
            new = "REJECTED"
        elif status == "cancelled":
            new = "CANCELLED"
        elif status == "expired":
            new = "EXPIRED"
        else:
            new = "PARTIAL" if 0 < filled < order.qty else "ACKED"
        if new == order.state and filled == order.filled_qty:
            return False
        data = {"cid": order.cid, "state": new, "filled_qty": filled, "avg_paise": avg_paise,
                "broker_id": str(row.get("orderid", "")) or None}
        if new in ("REJECTED", "CANCELLED", "EXPIRED"):
            data["reason"] = str(row.get("text") or status)
        before = order.state
        self._emit("ORDER_STATUS", data, durable=new in TERMINAL)
        if order.state in TERMINAL and before not in TERMINAL:
            log.info("ORDER_%s %s filled=%d avg=%.2f", order.state, order.cid, order.filled_qty, order.avg_paise / 100)
        return True

    # ================================================================== tracker thread (one for ALL orders)
    def _kick_tracker(self):
        with self._cv:
            self._cv.notify_all()

    def _track_loop(self):
        while not self._stop.is_set():
            with self._cv:
                while not self._stop.is_set() and not self._active_locked():
                    self._cv.wait(1.0)
            if self._stop.is_set():
                break
            try:
                self._poll_once()
            except Exception:
                log.exception("order tracker iteration failed")
            self._stop.wait(self.cfg.poll_interval_s)

    def _active_locked(self) -> List[Order]:
        return [o for o in self.table.live() if o.cid not in self._submitting]

    def _poll_once(self):
        with self._lock:
            active = self._active_locked()
        if not active:
            return
        rows = self._book_rows()
        if rows is None:
            return
        by_id = {str(r.get("orderid")): r for r in rows}
        deliver: List[str] = []
        cancels: List[Order] = []
        now = time.time_ns()
        with self._lock:
            for o in active:
                row = by_id.get(o.broker_id) if o.broker_id else self._match(o, rows)
                if row is not None:
                    if not o.broker_id and row.get("orderid"):
                        self._emit("ORDER_ACKED", {"cid": o.cid, "broker_id": str(row["orderid"]), "limit_paise": o.limit_paise})
                    self._apply_row(o, row)
                    if o.terminal and not o.applied:
                        deliver.append(o.cid)
                        continue
                elif o.state in ("INTENT", "UNKNOWN") and (now - o.created_ns) / 1e9 > self.cfg.unknown_halt_s:
                    self._halt_locked(f"order {o.cid} outcome unknown for {self.cfg.unknown_halt_s:.0f}s")
                    continue
                age = (now - o.created_ns) / 1e9
                if o.state in ("ACKED", "PARTIAL"):
                    if not o.cancel_requested_ns and age > self.cfg.fill_timeout_s:
                        cancels.append(o)
                    elif o.cancel_requested_ns and (now - o.cancel_requested_ns) / 1e9 > self.cfg.cancel_grace_s:
                        self._halt_locked(f"order {o.cid} still live {self.cfg.cancel_grace_s:.0f}s after cancel request")
        for o in cancels:                                       # network call: outside the lock
            log.warning("order %s unfilled after %.0fs - cancelling", o.cid, self.cfg.fill_timeout_s)
            with self._lock:
                self._emit("ORDER_CANCEL_REQ", {"cid": o.cid})
            try:
                self.gw.cancel_order(o.broker_id, self.cfg.variety)
            except Exception as e:
                log.error("cancel failed for %s: %r (will re-check next poll)", o.cid, e)
        for cid in deliver:
            self._schedule_delivery(cid)

    # ================================================================== delivery to the strategy (exactly once)
    def _schedule_delivery(self, cid: str):
        self._on_engine(lambda: self._deliver(cid))

    def _deliver(self, cid: str):
        with self._lock:
            o = self.table.get(cid)
            if o is None or o.applied or not o.terminal:
                return
            sym, side, state, filled, qty, avg, bid = o.symbol, o.side, o.state, o.filled_qty, o.qty, o.avg_paise, o.broker_id
        self.journal.sync()                                   # the outcome is durable BEFORE the strategy acts on it (no lock held)
        try:
            if state == "FILLED":
                self._call_strategy("on_order_complete", symbol=sym, side=side, average_price=avg / 100)
            else:
                self._call_strategy("on_order_failed", symbol=sym, side=side, order_id=bid, status=state, filled_qty=filled)
            if 0 < filled < qty:
                self._halt(f"order {cid} ended {state} with partial fill {filled}/{qty} - positions need manual review")
                self._need_refresh = True
        except Exception:
            log.critical("strategy callback failed delivering %s; NOT marking applied (will redeliver after restart)",
                         cid, exc_info=True)
            self._halt(f"strategy callback failed for order {cid}")
            with self._cv:
                self._cv.notify_all()
            return
        # `applied` is deliberately NOT replayable from the journal.  It is only meaningful together with the strategy
        # state it describes, and the two travel in ONE atomic snapshot.  If the journal could set it, a crash between
        # "strategy updated" and "snapshot durable" would restore an OLD strategy state next to applied=True => the fill
        # is lost (found by the kill -9 harness).  The journal gets an audit-only record instead.
        with self._lock:
            self.table.apply("ORDER_APPLIED", {"cid": cid})
            self.journal.append("AUDIT_APPLIED", {"cid": cid})
        self._checkpoint()                                    # strategy state + applied flag, one atomic snapshot
        self._need_refresh = True
        with self._cv:
            self._cv.notify_all()                             # gate opens only now, after the strategy has the fill
        threading.Thread(target=self._post_trade_refresh, name="post-trade-refresh", daemon=True).start()

    def _checkpoint(self):
        if self.repository is None:
            return
        try:
            state = self.strategy.serialize() if self.strategy is not None else {}
            self.repository.save(state, wait=False)
        except Exception:
            log.exception("checkpoint failed")

    def _post_trade_refresh(self):
        for name, obj, fn in (("holdings", self.positions_manager, "refresh_holdings"),
                              ("funds", self.fund_manager, "refresh_balance")):
            try:
                getattr(obj, fn)()
            except Exception as e:
                log.warning("post-trade %s refresh failed: %r", name, e)

    # ================================================================== halt
    def _halt(self, reason: str):
        with self._lock:
            self._halt_locked(reason)

    def _halt_locked(self, reason: str):
        if self._halted:
            return
        self._halted = True
        log.critical("ORDER MANAGER HALTED: %s", reason)
        try:
            self.journal.append("HALT", {"reason": reason}, durable=False)
        except Exception:
            pass
        if self.engine is not None:
            self.engine.halt(reason)
        self._cv.notify_all()

    # ================================================================== startup recovery hooks (see core/recovery.py)
    def restore(self, orders: dict) -> None:
        with self._lock:
            self.table = OrderTable.from_dict(orders)

    def replay(self, records) -> int:
        n = 0
        with self._lock:
            for r in records:
                if r.type.startswith("ORDER_") and self.table.apply(r.type, r.data):   # AUDIT_* records are ignored
                    n += 1
        return n

    def reconcile_at_startup(self) -> dict:
        """Resolve every non-terminal order against the broker and queue undelivered outcomes for the strategy."""
        report = {"resolved": [], "not_placed": [], "stale": [], "undelivered": [], "book_readable": True}
        rows = None
        for _ in range(5):
            rows = self._book_rows()
            if rows is not None:
                break
            time.sleep(1.0)
        today = time.strftime("%Y-%m-%d", time.gmtime(time.time() + 5.5 * 3600))
        with self._lock:
            if rows is None:
                report["book_readable"] = False
                if self.table.live():
                    self._halt_locked("startup: order book unreadable while orders are unresolved")
            else:
                self._baseline_ids = {str(r.get("orderid")) for r in rows}
                for o in list(self.table.live()):
                    row = None
                    if o.broker_id:
                        row = next((r for r in rows if str(r.get("orderid")) == o.broker_id), None)
                    else:
                        for r in rows:
                            if r.get("ordertag") == o.tag:
                                row = r
                                break
                    created_day = time.strftime("%Y-%m-%d", time.gmtime(o.created_ns / 1e9 + 5.5 * 3600))
                    if row is not None:
                        if not o.broker_id:
                            self._emit("ORDER_ACKED", {"cid": o.cid, "broker_id": str(row["orderid"]), "limit_paise": o.limit_paise})
                        self._apply_row(o, row)
                        report["resolved"].append((o.cid, o.state))
                    elif created_day != today:
                        self._emit("ORDER_STATUS", {"cid": o.cid, "state": "EXPIRED", "reason": "stale: previous session"})
                        report["stale"].append(o.cid)
                    elif o.state in ("INTENT", "UNKNOWN"):
                        self._emit("ORDER_STATUS", {"cid": o.cid, "state": "REJECTED", "reason": "never reached broker (absent after restart)"})
                        report["not_placed"].append(o.cid)
                    else:
                        self._halt_locked(f"order {o.cid} was acked ({o.broker_id}) but is absent from today's order book")
            todo = [o.cid for o in self.table.orders.values() if o.terminal and not o.applied]
        self.journal.sync()
        report["undelivered"] = todo
        for cid in todo:
            self._schedule_delivery(cid)
        if any(not o.terminal for o in self.table.orders.values()):
            self.start()
            self._kick_tracker()
        return report
