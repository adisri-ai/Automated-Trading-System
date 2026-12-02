"""Child process for the kill -9 end-to-end test.  Runs the REAL stack against a file-backed broker that outlives it."""
import fcntl
import json
import os
import random
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tests"))
import conftest  # noqa  (stub config.settings)

from broker.smartapi_utils.gateway import BrokerGateway
from broker.smartapi_utils.order_manager import OrderConfig, OrderManager
from core.engine import Engine
from core.recovery import recover
from persistence.journal import Journal
from persistence.txt_repository import TxtRepository
from tests.fakes import FAST, FakeStrategy, _Noop

SYMBOL = "NIFTY26DEC24000CE"


class FileBroker:
    """Broker state lives in a file => survives the worker being SIGKILLed (like a real exchange would)."""

    def __init__(self, path):
        self.path = path

    def _txn(self, fn):
        fd = os.open(self.path + ".lock", os.O_RDWR | os.O_CREAT)
        fcntl.flock(fd, fcntl.LOCK_EX)
        try:
            doc = json.load(open(self.path)) if os.path.exists(self.path) else {"n": 1000, "orders": {}, "place_calls": 0}
            out = fn(doc)
            tmp = self.path + ".tmp"
            json.dump(doc, open(tmp, "w")); os.replace(tmp, self.path)
            return out
        finally:
            os.close(fd)

    def placeOrder(self, p):
        # Widen the windows a crash can land in: [INTENT durable .. broker records order] and
        # [broker recorded .. response reaches us] (the 'sent but unacknowledged' case).
        time.sleep(random.uniform(0, 0.04))
        def f(d):
            d["place_calls"] += 1
            d["n"] += 1
            oid = str(d["n"])
            d["orders"][oid] = {"orderid": oid, "status": "open", "tradingsymbol": p["tradingsymbol"],
                                "transactiontype": p["transactiontype"], "quantity": str(p["quantity"]),
                                "ordertag": p.get("ordertag", ""), "filledshares": "0", "averageprice": 0.0}
            return oid
        oid = self._txn(f)
        time.sleep(random.uniform(0, 0.04))
        return oid

    def orderBook(self):
        return self._txn(lambda d: {"status": True, "data": list(d["orders"].values())})

    def cancelOrder(self, oid, variety):
        return {"status": True}

    def ltpData(self, **kw):
        return {"status": True, "data": {"ltp": 100.0}}


class Strat(FakeStrategy):
    def evaluate_tick(self, token, ltp, md):
        st = self.state["positions"]
        if SYMBOL not in st and SYMBOL not in st.get("pending", {}) and not self.om.has_pending():
            self.om.buy(SYMBOL, "1", 75)


def main(d, run_seconds):
    broker = FileBroker(os.path.join(d, "broker.json"))
    strategy = Strat()
    journal = Journal(os.path.join(d, "wal"))
    repo = TxtRepository(os.path.join(d, "positions.json"))
    repo.on_durable = journal.prune
    engine = Engine(strategy)

    class BO:
        smart_api = broker
    om = OrderManager(BO(), repo, _Noop(), _Noop(), strategy, journal=journal, engine=engine,
                      gateway=BrokerGateway(broker, FAST),
                      config=OrderConfig(poll_interval_s=0.02, reconcile_gap_s=0.02, reconcile_window_s=1.0))
    strategy.om = om
    strategy.state = repo.load() or {"positions": {}}          # strategy.initialize(): restore own state
    report = recover(repo, journal, om)
    engine.start(); om.start()
    print("READY", flush=True)
    end = time.time() + run_seconds
    while time.time() < end:
        engine.mailbox.publish("1", 10000, 0)
        time.sleep(0.003)
    # orderly shutdown (only reached when the parent does not kill us)
    om.close(drain_timeout=2); engine.stop()
    repo.save(strategy.serialize(), wait=True); repo.close()
    journal.append("SESSION_END", {}, durable=True); journal.close()
    print("CLEAN", flush=True)


if __name__ == "__main__":
    main(sys.argv[1], float(sys.argv[2]))
