import threading
import time

import pytest

from broker.smartapi_utils.order_manager import OrderConfig, buy_limit_paise, sell_limit_paise
from core.recovery import recover
from tests.fakes import FakeSmart, Rig, wait_for


def test_tick_math_is_exact_integer_arithmetic():
    import math
    # the original float formula lost a tick on SELL for these exact-tick prices
    for p in (0.35, 1.15, 2.30):
        assert math.floor(p / 0.05) * 0.05 != p
    assert sell_limit_paise(35, 0, 5) == 35 and sell_limit_paise(115, 0, 5) == 115 and sell_limit_paise(230, 0, 5) == 230
    assert buy_limit_paise(1005) % 5 == 0 and buy_limit_paise(1005) >= 1005 * 1.01 - 1e-9
    assert sell_limit_paise(1005) % 5 == 0 and sell_limit_paise(1005) <= 1005 * 0.99 + 1e-9
    for ltp in range(5, 40000, 7):
        b, s = buy_limit_paise(ltp), sell_limit_paise(ltp)
        assert b % 5 == 0 and s % 5 == 0 and b >= ltp and 5 <= s <= ltp


def test_concurrent_submitters_produce_exactly_one_broker_order(tmp_path):
    r = Rig(tmp_path).start()
    results, barrier = [], threading.Barrier(12)

    def go():
        barrier.wait()
        results.append(r.om.buy("NIFTY24DEC24000CE", "1", 75))
    ts = [threading.Thread(target=go) for _ in range(12)]
    [t.start() for t in ts]; [t.join() for t in ts]
    assert r.smart.place_calls == 1, "gate admitted more than one order"
    assert sum(1 for x in results if x) == 1


def test_timeout_after_broker_accepted_does_not_duplicate(tmp_path):
    s = FakeSmart(); s.modes = ["timeout_after"]
    r = Rig(tmp_path, s).start()
    oid = r.om.buy("NIFTY24DEC24000CE", "1", 75)
    assert s.place_calls == 1 and len(s.orders) == 1, "blind retry would have placed a second order"
    assert oid == list(s.orders)[0]
    assert r.om.metrics["duplicates_prevented"] == 1
    assert wait_for(lambda: r.strategy.names() == ["placed"])


def test_timeout_before_broker_saw_it_is_retried_once_and_only_once(tmp_path):
    s = FakeSmart(); s.modes = ["timeout_before", "ok"]
    r = Rig(tmp_path, s).start()
    oid = r.om.buy("NIFTY24DEC24000CE", "1", 75)
    assert oid and s.place_calls == 2 and len(s.orders) == 1


def test_stale_completed_order_is_never_mistaken_for_ours(tmp_path):
    """Original recovery matched ANY order with same symbol/side/qty, including earlier completed ones."""
    s = FakeSmart()
    s.orders["500"] = {"orderid": "500", "status": "complete", "tradingsymbol": "NIFTY24DEC24000CE",
                       "transactiontype": "BUY", "quantity": "75", "ordertag": "", "filledshares": "75", "averageprice": 90.0}
    s.echo_tag = False                       # even if broker does not echo our tag back
    s.modes = ["timeout_before", "ok"]
    r = Rig(tmp_path, s).start()
    r.om._baseline_ids = {"500"}             # what recovery.prime would have captured
    oid = r.om.buy("NIFTY24DEC24000CE", "1", 75)
    assert oid and oid != "500"
    assert s.place_calls == 2


def test_api_level_reject_releases_gate_and_notifies_strategy(tmp_path):
    s = FakeSmart(); s.modes = ["none"]
    r = Rig(tmp_path, s).start()
    assert r.om.buy("X", "1", 75) is None
    assert wait_for(lambda: not r.om.has_pending())
    assert "failed" in r.strategy.names()
    assert r.om.buy("X", "1", 75)            # gate is free again


def test_fill_is_delivered_on_engine_thread_and_gate_opens_only_after_strategy_has_it(tmp_path):
    r = Rig(tmp_path).start()
    oid = r.om.buy("NIFTY24DEC24000CE", "1", 75)
    assert r.om.has_pending()
    r.smart.fill(oid, avg=101.25)
    assert wait_for(lambda: "complete" in r.strategy.names())
    name, kw, pending_during_callback = [e for e in r.strategy.events if e[0] == "complete"][0]
    assert kw["average_price"] == 101.25
    assert pending_during_callback is True, "gate was released BEFORE the strategy processed the fill (original bug 4)"
    assert wait_for(lambda: not r.om.has_pending())
    assert r.strategy.tids == {r.engine._tid} or len(r.strategy.tids) <= 2
    # callbacks that mutate strategy state all ran on ONE thread
    cb_threads = {t for t in r.strategy.tids}
    assert len(cb_threads) == 1
    # snapshot carries strategy state AND applied=True atomically
    r.repo.flush()
    doc = r.repo.load_full()
    assert doc["strategy"]["positions"]["NIFTY24DEC24000CE"]["entry"] == 101.25
    assert all(o["applied"] for o in doc["orders"].values())


def test_wait_for_orders_inside_a_tick_does_not_deadlock(tmp_path):
    r = Rig(tmp_path).start()
    out = {}

    def evaluate(token, ltp, md):
        oid = r.om.buy("LEG1", "1", 75)
        threading.Timer(0.05, lambda: r.smart.fill(oid)).start()
        out["done"] = r.om.wait_for_orders(timeout=3)
        out["second"] = r.om.buy("LEG2", "2", 75)            # sequential second leg after the first completed
        out["thread_ok"] = r.engine.on_engine_thread()
    r.strategy.evaluate_tick = evaluate
    r.engine.mailbox.publish("1", 10000, 0)
    assert wait_for(lambda: "second" in out, 5)
    assert out["done"] is True and out["second"] and out["thread_ok"]
    assert r.strategy.names().index("complete") < len(r.strategy.names())


def test_unfilled_order_is_cancelled_not_abandoned(tmp_path):
    cfg = OrderConfig(poll_interval_s=0.02, reconcile_gap_s=0.02, fill_timeout_s=0.2, cancel_grace_s=2)
    r = Rig(tmp_path, cfg=cfg).start()
    oid = r.om.buy("X", "1", 75)
    assert wait_for(lambda: oid in r.smart.cancel_calls, 3), "original code abandoned live orders at timeout"
    assert wait_for(lambda: "failed" in r.strategy.names(), 3)
    assert wait_for(lambda: not r.om.has_pending(), 3)
    assert r.smart.live_orders() == []


def test_partial_fill_then_cancel_halts_trading_instead_of_guessing(tmp_path):
    cfg = OrderConfig(poll_interval_s=0.02, fill_timeout_s=0.2, cancel_grace_s=2)
    r = Rig(tmp_path, cfg=cfg).start()
    oid = r.om.buy("X", "1", 75)
    with r.smart.lock:
        r.smart.orders[oid]["filledshares"] = "25"
    assert wait_for(lambda: r.om.halted, 4)
    assert r.om.buy("X", "1", 75) is None


def test_strategy_callback_crash_halts_and_does_not_mark_applied(tmp_path):
    r = Rig(tmp_path).start()
    r.strategy.fail_on_complete = True
    oid = r.om.buy("X", "1", 75)
    r.smart.fill(oid)
    assert wait_for(lambda: r.om.halted, 3)
    assert not [o for o in r.om.table.orders.values() if o.applied]


# ---------------------------------------------------------------- crash recovery
def test_crash_after_ack_fill_happens_while_down_is_applied_exactly_once(tmp_path):
    smart = FakeSmart()
    r1 = Rig(tmp_path, smart).start()
    oid = r1.om.buy("NIFTY24DEC24000CE", "1", 75)
    assert oid
    r1.repo.flush()
    r1.crash()                                    # process dies with the order live at the broker
    smart.fill(oid, avg=99.5)                     # ... and it fills while we are down

    # ---- restart #1
    r2 = Rig(tmp_path, smart)
    r2.strategy.state = r2.repo.load() or {"positions": {}}      # strategy.initialize() restoring from repository
    report = recover(r2.repo, r2.journal, r2.om)
    r2.engine.start(); r2.om.start()
    assert wait_for(lambda: "complete" in r2.strategy.names(), 3), report
    assert r2.strategy.state["positions"]["NIFTY24DEC24000CE"]["entry"] == 99.5
    assert wait_for(lambda: not r2.om.has_pending())
    r2.repo.flush()
    r2.engine.stop(); r2.om._stop.set()

    # ---- restart #2: must NOT redeliver (exactly-once)
    r3 = Rig(tmp_path, smart)
    r3.strategy.state = r3.repo.load() or {"positions": {}}
    recover(r3.repo, r3.journal, r3.om)
    r3.engine.start(); r3.om.start()
    time.sleep(0.3)
    assert "complete" not in r3.strategy.names()
    assert r3.strategy.state["positions"]["NIFTY24DEC24000CE"]["entry"] == 99.5
    assert len(smart.orders) == 1


def test_crash_between_intent_and_send_means_order_is_marked_not_placed(tmp_path):
    smart = FakeSmart()
    r1 = Rig(tmp_path, smart)
    with r1.om._lock:                              # INTENT durable, process dies before the network call
        seq = r1.om._emit("ORDER_INTENT", {"cid": "TSdead01", "symbol": "X", "token": "1", "side": "BUY", "qty": 75})
    r1.journal.sync(seq)
    r1.crash()
    r2 = Rig(tmp_path, smart)
    rep = recover(r2.repo, r2.journal, r2.om)
    assert rep["not_placed"] == ["TSdead01"]
    r2.engine.start(); r2.om.start()
    assert wait_for(lambda: not r2.om.has_pending())
    assert smart.place_calls == 0


def test_crash_between_send_and_ack_adopts_the_order_by_tag_instead_of_resending(tmp_path):
    smart = FakeSmart()
    r1 = Rig(tmp_path, smart)
    with r1.om._lock:
        seq = r1.om._emit("ORDER_INTENT", {"cid": "TSlive01", "symbol": "X", "token": "1", "side": "BUY", "qty": 75})
    r1.journal.sync(seq)
    smart.placeOrder({"tradingsymbol": "X", "transactiontype": "BUY", "quantity": 75, "ordertag": "TSlive01"})  # reached broker
    r1.crash()                                     # ... but we died before journaling the ACK
    r2 = Rig(tmp_path, smart)
    rep = recover(r2.repo, r2.journal, r2.om)
    assert rep["resolved"] == [("TSlive01", "ACKED")]
    assert smart.place_calls == 1
    assert r2.om.table.get("TSlive01").broker_id == list(smart.orders)[0]


def test_torn_journal_tail_after_crash_still_recovers(tmp_path):
    smart = FakeSmart()
    r1 = Rig(tmp_path, smart).start()
    oid = r1.om.buy("X", "1", 75)
    r1.journal.sync()
    seg = r1.journal._segments()[0]; end = r1.journal._off
    r1.crash()
    with open(seg, "r+b") as f:                    # tear the last record
        f.seek(end - 3); f.write(b"\xde\xad\xbe")
    r2 = Rig(tmp_path, smart)
    rep = recover(r2.repo, r2.journal, r2.om)
    assert r2.journal.torn_tail_bytes > 0
    smart.fill(oid)
    r2.engine.start(); r2.om.start()
    assert wait_for(lambda: "complete" in r2.strategy.names(), 3)


def test_fill_applied_but_snapshot_not_yet_durable_is_redelivered_not_lost(tmp_path):
    """Regression for a real bug found by the kill -9 harness: ORDER_APPLIED was replayed from the journal even when
    the snapshot holding the matching strategy state never reached disk -> table said 'applied', strategy had no fill."""
    smart = FakeSmart()
    r1 = Rig(tmp_path, smart).start()
    oid = r1.om.buy("NIFTY24DEC24000CE", "1", 75)
    r1.repo.flush()                                       # snapshot: strategy has 'pending', order ACKED, applied=False
    r1.repo._write = lambda *a, **k: None                 # from now on snapshots never reach disk ("crash before write")
    smart.fill(oid, avg=99.0)
    assert wait_for(lambda: "complete" in r1.strategy.names(), 3)     # strategy applied it in memory
    assert wait_for(lambda: all(o.applied for o in r1.om.table.orders.values()), 3)
    r1.journal.sync()
    r1.crash()

    r2 = Rig(tmp_path, smart)
    r2.strategy.state = r2.repo.load() or {"positions": {}}
    assert "NIFTY24DEC24000CE" not in r2.strategy.state["positions"]      # old snapshot really lacks the fill
    recover(r2.repo, r2.journal, r2.om)
    r2.engine.start(); r2.om.start()
    assert wait_for(lambda: "complete" in r2.strategy.names(), 3), "fill was lost across the crash"
    assert r2.strategy.state["positions"]["NIFTY24DEC24000CE"]["entry"] == 99.0
