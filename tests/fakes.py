import copy
import threading
import time

from broker.smartapi_utils.gateway import BrokerGateway
from broker.smartapi_utils.order_manager import OrderConfig, OrderManager
from core.engine import Engine
from persistence.journal import Journal
from persistence.txt_repository import TxtRepository

FAST = {"order": (10000, 10000), "order_book": (10000, 10000), "ltp": (10000, 10000), "positions": (10000, 10000)}


class FakeSmart:
    """In-memory broker.  `modes` scripts successive placeOrder calls:
         ok | none (API-level reject) | timeout_before (raises, order NOT stored)
         timeout_after (order stored, then raises - the dangerous 'accepted but response lost' case)"""

    def __init__(self):
        self.lock = threading.Lock()
        self.orders = {}
        self._n = 1000
        self.place_calls = 0
        self.modes = []
        self.echo_tag = True
        self.book_failures = 0
        self.ltp = 100.0
        self.place_latency = 0.0
        self.cancel_calls = []

    def placeOrder(self, params):
        with self.lock:
            self.place_calls += 1
            mode = self.modes.pop(0) if self.modes else "ok"
        if self.place_latency:
            time.sleep(self.place_latency)
        if mode == "timeout_before":
            raise TimeoutError("network timeout")
        if mode == "none":
            return None
        with self.lock:
            self._n += 1
            oid = str(self._n)
            self.orders[oid] = {"orderid": oid, "status": "open", "tradingsymbol": params["tradingsymbol"],
                                "transactiontype": params["transactiontype"], "quantity": str(params["quantity"]),
                                "ordertag": params.get("ordertag", "") if self.echo_tag else "",
                                "filledshares": "0", "averageprice": 0.0, "price": params.get("price")}
        if mode == "timeout_after":
            raise TimeoutError("accepted by broker but response lost")
        return oid

    def orderBook(self):
        with self.lock:
            if self.book_failures > 0:
                self.book_failures -= 1
                raise ConnectionError("order book down")
            return {"status": True, "data": [dict(r) for r in self.orders.values()]}

    def cancelOrder(self, order_id, variety):
        with self.lock:
            self.cancel_calls.append(order_id)
            if self.orders[order_id]["status"] == "open":
                self.orders[order_id]["status"] = "cancelled"
        return {"status": True}

    def ltpData(self, exchange, tradingsymbol, symboltoken):
        return {"status": True, "data": {"ltp": self.ltp}}

    def fill(self, oid, avg=101.0, qty=None):
        with self.lock:
            r = self.orders[oid]
            r["status"], r["averageprice"], r["filledshares"] = "complete", avg, str(qty or r["quantity"])

    def reject(self, oid):
        with self.lock:
            self.orders[oid]["status"] = "rejected"

    def live_orders(self):
        with self.lock:
            return [o for o in self.orders.values() if o["status"] == "open"]


class FakeStrategy:
    def __init__(self):
        self.events = []
        self.state = {"positions": {}}
        self.tids = set()
        self.om = None
        self.lock = threading.Lock()
        self.fail_on_complete = False

    def _rec(self, name, **kw):
        with self.lock:
            self.tids.add(threading.get_ident())
            self.events.append((name, kw, self.om.has_pending() if self.om else None))

    def initialize(self):
        pass

    def evaluate_tick(self, token, ltp, md):
        self.last = (token, ltp)

    def on_order_placed(self, **kw):
        self._rec("placed", **kw)
        self.state["positions"].setdefault("pending", {})[kw["symbol"]] = kw["order_id"]

    def on_order_complete(self, **kw):
        if self.fail_on_complete:
            raise RuntimeError("strategy bug")
        self._rec("complete", **kw)
        self.state["positions"].setdefault("pending", {}).pop(kw["symbol"], None)
        self.state["positions"][kw["symbol"]] = {"side": kw["side"], "entry": kw["average_price"]}

    def on_order_failed(self, **kw):
        self._rec("failed", **kw)
        self.state["positions"].setdefault("pending", {}).pop(kw["symbol"], None)

    def serialize(self):
        with self.lock:
            return copy.deepcopy(self.state)

    def names(self):
        return [e[0] for e in self.events]


def wait_for(cond, t=5.0, step=0.005):
    end = time.time() + t
    while time.time() < end:
        if cond():
            return True
        time.sleep(step)
    return False


class Rig:
    def __init__(self, tmp, smart=None, with_engine=True, cfg=None, name=""):
        self.smart = smart or FakeSmart()
        self.dir = str(tmp)
        self.strategy = FakeStrategy()
        self.journal = Journal(self.dir + "/wal")
        self.repo = TxtRepository(self.dir + "/positions.json")
        self.repo.on_durable = self.journal.prune
        self.engine = Engine(self.strategy) if with_engine else None
        gw = BrokerGateway(self.smart, FAST)
        cfg = cfg or OrderConfig(poll_interval_s=0.02, reconcile_gap_s=0.02, reconcile_window_s=1.0)

        class BO:  # SmartApiOrders stand-in
            smart_api = self.smart
        self.om = OrderManager(BO(), self.repo, _Noop(), _Noop(), self.strategy,
                               journal=self.journal, engine=self.engine, gateway=gw, config=cfg)
        self.strategy.om = self.om

    def start(self):
        if self.engine:
            self.engine.start()
        self.om.start()
        return self

    def crash(self):
        """Simulate process death: no clean shutdown, no final checkpoint, file handles vanish."""
        self.om._stop.set()
        if self.engine:
            self.engine.stop()
        try:
            import os
            os.close(self.journal._fd)
        except OSError:
            pass


class _Noop:
    def refresh_holdings(self): pass
    def refresh_balance(self): pass
