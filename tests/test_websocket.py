import threading
import time

from broker.smartapi_utils.websocket_manager import WebSocketManager
from core.concurrency import TickMailbox
from tests.fakes import wait_for


class FakeWS:
    instances = []

    def __init__(self, creds):
        self.subscribed = set()
        self.closed = threading.Event()
        self.opened = threading.Event()
        self.fail_connect = False
        FakeWS.instances.append(self)

    def subscribe(self, cid, mode, token_list):
        for g in token_list:
            self.subscribed.update(g["tokens"])

    def connect(self):
        if self.fail_connect:
            raise ConnectionError("dns")
        self.on_open(None)
        self.opened.set()
        self.closed.wait()

    def close_connection(self):
        self.closed.set()


def mk(**kw):
    FakeWS.instances = []
    mb = TickMailbox()
    ws = WebSocketManager("a", "k", "c", "f", mb, ws_factory=FakeWS, backoff=(0.01, 0.02), **kw)
    return ws, mb


def test_callbacks_never_exit_the_process_and_ticks_flow_without_strategy():
    ws, mb = mk()
    ws.connect(wait=2)
    inst = FakeWS.instances[0]
    inst.on_data(None, {"token": "26000", "last_traded_price": 2345050, "exchange_timestamp": 5})
    assert mb.latest("26000")[0] == 2345050
    for cb in (lambda: inst.on_error(None, "boom"), lambda: inst.on_close(None)):
        cb()                                                  # the original raised SystemExit / called sys.exit() here
    ws.close()


def test_malformed_messages_are_counted_not_fatal():
    ws, mb = mk()
    ws.connect(wait=2)
    inst = FakeWS.instances[0]
    for bad in ({}, {"token": "1"}, None, {"token": "1", "last_traded_price": "x"}):
        try:
            inst.on_data(None, bad)
        except BaseException as e:
            raise AssertionError(f"on_data leaked {e!r}")
    assert ws.metrics["bad_messages"] >= 3
    ws.close()


def test_reconnects_after_drop_and_resubscribes_everything():
    ws, mb = mk()
    ws.subscribe_tokens(["1", "2", "3"])                      # queued before the socket exists
    ws.connect(wait=2)
    first = FakeWS.instances[0]
    assert first.opened.wait(2) and first.subscribed == {"1", "2", "3"}
    first.closed.set()                                        # connection drops
    assert wait_for(lambda: len(FakeWS.instances) >= 2 and FakeWS.instances[-1].opened.is_set(), 3)
    assert FakeWS.instances[-1].subscribed == {"1", "2", "3"}
    assert ws.metrics["reconnects"] >= 1
    ws.close()


def test_connect_failures_back_off_and_retry_instead_of_dying():
    ws, mb = mk()
    orig = FakeWS.__init__

    def flaky(self, creds):
        orig(self, creds)
        self.fail_connect = len(FakeWS.instances) < 3
    FakeWS.__init__ = flaky
    try:
        ws.connect()
        assert wait_for(lambda: ws.is_connected(), 3)
    finally:
        FakeWS.__init__ = orig
        ws.close()


def test_subscription_race_no_token_is_ever_lost_across_reconnect_storm():
    """Subscribers run CONTINUOUSLY while the connection is dropped and re-opened 40 times.  After every re-open,
    every token whose subscribe_token() call has already returned must be present on the new connection - whether it
    arrived before on_open's snapshot (resent by on_open) or after (sent directly).  A token that arrives in the gap
    between 'snapshot taken' and 'connected=True' is lost if those two steps are not one critical section."""
    ws, mb = mk()
    ws.connect(wait=2)
    stop = threading.Event()
    issued, ilock = [], threading.Lock()
    counter = iter(range(10**9))

    def subscriber():
        while not stop.is_set():
            t = str(next(counter))
            ws.subscribe_token(t)
            with ilock:
                issued.append(t)                              # recorded only AFTER subscribe_token returned
            time.sleep(0.00005)
    subs = [threading.Thread(target=subscriber) for _ in range(3)]
    [t.start() for t in subs]
    try:
        for _ in range(40):
            prev = FakeWS.instances[-1]
            prev.closed.set()
            assert wait_for(lambda: FakeWS.instances[-1] is not prev and FakeWS.instances[-1].opened.is_set(), 3)
            cur = FakeWS.instances[-1]
            time.sleep(0.01)
            with ilock:
                must_have = set(issued)
            # tokens issued up to now were all fully processed; those that straddled cur's open must be on cur
            missing = must_have - cur.subscribed
            # allow only tokens that were issued BEFORE cur existed AND resent by on_open (always true) -> none missing
            assert not missing, f"{len(missing)} subscriptions lost across reconnect, e.g. {sorted(missing)[:3]}"
    finally:
        stop.set(); [t.join() for t in subs]
        ws.close()


def test_stale_feed_forces_reconnect():
    ws, mb = mk(stale_after_s=0.2)
    ws.connect(wait=2)
    n = len(FakeWS.instances)
    assert wait_for(lambda: len(FakeWS.instances) > n, 4), "silent feed was never detected"
    assert ws.metrics["stale_reconnects"] >= 1
    ws.close()


def test_close_is_idempotent_and_stops_threads():
    ws, mb = mk()
    ws.connect(wait=2)
    ws.close(); ws.close()
    assert not ws._thread.is_alive()
