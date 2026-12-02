import random
import threading
import time

from core.engine import Engine


class RecStrategy:
    def __init__(self):
        self.tids = set()
        self.last = {}
        self.calls = 0
        self.fail = False
        self.delay = 0.0

    def evaluate_tick(self, token, ltp, md):
        self.tids.add(threading.get_ident())
        if self.fail:
            raise RuntimeError("boom")
        if self.delay:
            time.sleep(self.delay)
        self.last[token] = ltp
        self.calls += 1


def wait_for(cond, t=5.0):
    end = time.time() + t
    while time.time() < end:
        if cond():
            return True
        time.sleep(0.005)
    return False


def test_strategy_only_ever_runs_on_one_thread_and_never_loses_final_price():
    s = RecStrategy()
    e = Engine(s)
    e.start()
    tokens = [str(t) for t in range(20)]
    final = {}
    flock = threading.Lock()

    def producer(pid):
        for i in range(3000):
            tok = random.choice(tokens)
            px = pid * 1_000_000 + i
            e.mailbox.publish(tok, px, 0)
            with flock:
                final.setdefault(tok, []).append(px)

    ts = [threading.Thread(target=producer, args=(p,)) for p in range(6)]
    [t.start() for t in ts]; [t.join() for t in ts]
    # quiescence: every token's LAST dispatched price must be one that was actually the last published
    assert wait_for(lambda: e.mailbox._dirty == {} and e.ticks_dispatched > 0)
    time.sleep(0.1)
    e.stop()
    assert len(s.tids) == 1, "strategy ran on more than one thread"
    for tok, v in s.last.items():
        assert round(v * 100) == e.mailbox.latest(tok)[0]   # last dispatched == last published (no lost final update)
    assert s.calls <= e.mailbox.published


def test_conflation_bounds_staleness_when_strategy_is_slow():
    s = RecStrategy(); s.delay = 0.002
    e = Engine(s); e.start()
    for i in range(2000):
        e.mailbox.publish("T", 10_000 + i, 0)
    assert wait_for(lambda: s.last.get("T") == (10_000 + 1999) / 100)
    e.stop()
    assert s.calls < 2000 and e.mailbox.conflated > 0     # skipped stale prices instead of replaying them


def test_repeated_strategy_failures_halt_instead_of_spinning_or_dying():
    s = RecStrategy(); s.fail = True
    halted = []
    e = Engine(s, max_consecutive_errors=3, on_halt=halted.append)
    e.start()
    for i in range(10):
        e.mailbox.publish("T", i + 1, 0); time.sleep(0.01)
    assert wait_for(e.halted.is_set)
    assert not e.trading_allowed() and halted
    ran = []
    e.post(lambda: ran.append(1))                           # control events are still serviced when halted
    assert wait_for(lambda: ran)
    assert e.is_alive()
    e.stop()


def test_pump_services_control_events_so_waiting_inside_a_tick_cannot_deadlock():
    s = RecStrategy()
    e = Engine(s)
    result = {}
    done = threading.Event()

    class Waiter(RecStrategy):
        def evaluate_tick(self, token, ltp, md):
            flag = []
            threading.Timer(0.05, lambda: e.post(lambda: flag.append(1))).start()   # "fill" arrives later
            result["ok"] = e.pump(lambda: bool(flag), timeout=2.0)
            result["tid_is_engine"] = e.on_engine_thread()
            done.set()
    e.strategy = Waiter()
    e.start()
    e.mailbox.publish("T", 100, 0)
    assert done.wait(3)
    assert result == {"ok": True, "tid_is_engine": True}
    e.stop()


def test_call_runs_on_engine_thread_and_propagates_exceptions():
    e = Engine(RecStrategy()); e.start()
    assert e.call(lambda: threading.get_ident()) == e._tid
    try:
        e.call(lambda: 1 / 0)
        assert False
    except ZeroDivisionError:
        pass
    assert e.is_alive()
    e.stop()
