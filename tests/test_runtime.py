import os
import threading

from broker.smartapi_utils.websocket_manager import WebSocketManager
from core import rt
from core.recovery import recover
from core.runtime_manager import RuntimeManager
from tests.fakes import FakeSmart, Rig, wait_for
from tests.test_websocket import FakeWS


class Broker:
    def __init__(self):
        self.terminated = 0
        self.order = []

    def terminateSession(self, *a):
        self.terminated += 1


def build(tmp):
    r = Rig(tmp)
    FakeWS.instances = []
    ws = WebSocketManager("a", "k", "c", "f", r.engine.mailbox, ws_factory=FakeWS, backoff=(0.01,))
    br = Broker()
    rm = RuntimeManager(ws, r.repo, r.strategy, br, engine=r.engine, order_manager=r.om, journal=r.journal,
                        drain_timeout_s=1.0)
    return r, ws, br, rm


def test_start_then_concurrent_shutdowns_run_the_sequence_exactly_once(tmp_path):
    r, ws, br, rm = build(tmp_path)
    rm.start()
    assert wait_for(ws.is_connected, 2)
    r.strategy.state["positions"]["X"] = {"side": "BUY", "entry": 1.0}
    errors = []

    def go():
        try:
            rm.shutdown("test")
        except BaseException as e:            # the original called sys.exit() here
            errors.append(e)
    ts = [threading.Thread(target=go) for _ in range(6)]
    [t.start() for t in ts]; [t.join() for t in ts]
    assert not errors
    assert br.terminated == 1, "logout ran more than once"
    assert not ws._thread.is_alive() and not r.engine.is_alive()
    # final snapshot holds the strategy state, and the journal ends with a durable clean-shutdown marker
    assert r.repo.load()["positions"]["X"]["entry"] == 1.0
    from persistence.journal import Journal
    assert [x.type for x in Journal(str(tmp_path / "wal")).replay()][-1] == "SESSION_END"


def test_next_start_after_clean_shutdown_knows_it_was_clean(tmp_path):
    r, ws, br, rm = build(tmp_path)
    rm.start(); rm.shutdown("test")
    r2 = Rig(tmp_path)
    rep = recover(r2.repo, r2.journal, r2.om)
    assert rep["previous_shutdown_clean"] is True


def test_os_tuning_degrades_gracefully_without_privileges(monkeypatch):
    monkeypatch.setenv("TS_RT", "1")
    monkeypatch.setenv("TS_CPU_ENGINE", "0")
    monkeypatch.setenv("TS_RT_PRIO", "10")
    proc = rt.apply_process_tuning()          # must never raise, whatever the container allows
    thr = rt.apply_thread_tuning("ENGINE")
    assert set(proc) == {"gc", "mlockall"} and isinstance(thr, dict)
    monkeypatch.setenv("TS_RT", "0")
    assert rt.apply_process_tuning() == {} and rt.apply_thread_tuning("ENGINE") == {}


def test_keepalive_shim_routes_request_through_a_pooled_session_and_forwards_the_rest():
    import types
    import requests
    from broker.smartapi_utils.fast_http import install_keepalive
    mod = types.SimpleNamespace(requests=requests)
    session = install_keepalive(module=mod)
    assert mod.requests.request == session.request             # SDK's `requests.request(...)` now pools connections
    assert mod.requests.get is requests.get                    # everything else is forwarded untouched
    assert install_keepalive(module=mod) is session            # idempotent
