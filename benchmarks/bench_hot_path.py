"""
Reproducible micro-benchmarks:  python benchmarks/bench_hot_path.py
The 'original' columns re-create the pre-change code path verbatim (copied from `git show HEAD:...`); the 'new' columns
call the real new modules.  Numbers depend on the machine - run it on yours before quoting any of them.
"""
import datetime
import logging
import logging.handlers
import os
import queue
import statistics
import sys
import tempfile
import threading
import time

import pytz

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT); sys.path.insert(0, os.path.join(ROOT, "tests"))
os.environ.setdefault("TS_LOG_CONSOLE", "0")
import conftest  # noqa

from broker.smartapi_utils.websocket_manager import WebSocketManager
from core.concurrency import TickMailbox
from core.engine import Engine
from persistence.journal import Journal
from persistence.snapshot import write_snapshot


def pct(xs, q):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(q * len(xs)))]


def fmt(xs, unit=1e3):
    return f"p50={pct(xs,.5)/unit:8.2f}  p99={pct(xs,.99)/unit:9.2f}  max={max(xs)/unit:10.2f}"


# ---------------------------------------------------------------------------------------------------------------
print("\n[1] Per-tick work on the websocket thread (strategy excluded), microseconds")
class OriginalOnData:                                  # verbatim logic of the pre-change on_data, strategy stubbed out
    def __init__(self):
        self.lock = threading.RLock(); self.market_data = {}
    def on_data(self, wsapp, message):
        with self.lock:
            if (datetime.datetime.now(pytz.timezone('Asia/Kolkata')).time() >= datetime.time(15, 18)):
                return
            token = str(message["token"])
            ltp = message["last_traded_price"] / 100
            self.market_data[token] = ltp
msg = {"token": "26000", "last_traded_price": 2345050, "exchange_timestamp": 1}
o = OriginalOnData(); mb = TickMailbox()
ws = WebSocketManager("a", "k", "c", "f", mb)
N = 200000
def timeit(fn):
    xs = []
    for _ in range(N):
        t = time.perf_counter_ns(); fn(None, msg); xs.append(time.perf_counter_ns() - t)
    return xs
a = timeit(o.on_data); b = timeit(ws._on_data)
print("  original (RLock + pytz now() per tick) :", fmt(a))
print("  new      (parse + mailbox.publish)     :", fmt(b))
print(f"  median speed-up: {statistics.median(a)/statistics.median(b):.1f}x")

# ---------------------------------------------------------------------------------------------------------------
print("\n[2] Websocket-thread stall when the strategy is busy (strategy takes 20 ms per tick), milliseconds per tick")
class Slow:
    def evaluate_tick(self, token, ltp, md): time.sleep(0.020)
slow = Slow()
orig = OriginalOnData(); xs_o = []
orig_on = lambda m: (orig.lock.acquire(), slow.evaluate_tick(m["token"], 1, {}), orig.lock.release())
for _ in range(40):
    t = time.perf_counter_ns(); orig_on(msg); xs_o.append(time.perf_counter_ns() - t)
eng = Engine(slow); eng.start(); ws2 = WebSocketManager("a", "k", "c", "f", eng.mailbox); xs_n = []
for _ in range(4000):
    t = time.perf_counter_ns(); ws2._on_data(None, msg); xs_n.append(time.perf_counter_ns() - t); time.sleep(0.0002)
eng.stop()
print("  original (strategy runs INSIDE on_data, lock held):", fmt(xs_o, 1e6), "ms")
print("  new      (strategy on engine thread)               :", fmt(xs_n, 1e6), "ms")

# ---------------------------------------------------------------------------------------------------------------
print("\n[3] Tick -> strategy.evaluate_tick latency through the engine (20k ticks/s offered, 5 tokens), microseconds")
class Fast:
    def evaluate_tick(self, token, ltp, md): pass
eng = Engine(Fast()); eng.start()
end = time.time() + 3; sent = 0
while time.time() < end:
    for tok in ("1", "2", "3", "4", "5"):
        eng.mailbox.publish(tok, 10000 + sent % 100, 0); sent += 1
    time.sleep(0.00025)
time.sleep(0.2); eng.stop()
s = eng.stats()
print(f"  offered={s['published']:,}  evaluated={s['ticks_dispatched']:,}  conflated(stale skipped)={s['conflated']:,}")
t = s["tick_to_dispatch"]; print(f"  tick->dispatch: p50={t['p50_us']:.1f}  p99={t['p99_us']:.1f}  p99.9={t['p999_us']:.1f}  max={t['max_us']:.1f} us")

# ---------------------------------------------------------------------------------------------------------------
print("\n[4] Durability costs on THIS filesystem (" + tempfile.gettempdir() + "), microseconds")
d = tempfile.mkdtemp(); j = Journal(d)
xs = []
for i in range(2000):
    t = time.perf_counter_ns(); j.append("EV", {"i": i}); xs.append(time.perf_counter_ns() - t)
print("  journal.append (buffered, no fsync)   :", fmt(xs))
xs = []
for i in range(300):
    t = time.perf_counter_ns(); j.append("EV", {"i": i}, durable=True); xs.append(time.perf_counter_ns() - t)
print("  journal.append(durable=True) fdatasync:", fmt(xs))
j2 = Journal(tempfile.mkdtemp()); N_T, PER = 16, 50
def w():
    for i in range(PER): j2.append("EV", {"i": i}, durable=True)
t0 = time.perf_counter(); ts = [threading.Thread(target=w) for _ in range(N_T)]; [x.start() for x in ts]; [x.join() for x in ts]
dt = time.perf_counter() - t0
print(f"  group commit: {N_T*PER} durable appends from {N_T} threads in {dt*1e3:.0f} ms using {j2.sync_count} fdatasyncs "
      f"({N_T*PER/j2.sync_count:.1f} records/flush)")
p = os.path.join(tempfile.mkdtemp(), "s.json"); body = b"x" * 4000; xs = []
for i in range(200):
    t = time.perf_counter_ns(); write_snapshot(p, body, i); xs.append(time.perf_counter_ns() - t)
print("  atomic snapshot (tmp+fsync+rename+dirfsync, 4KB):", fmt(xs))

# ---------------------------------------------------------------------------------------------------------------
print("\n[5] Logging: caller-thread cost when the sink is slow (5 ms per record), milliseconds per call")
class SlowSink(logging.Handler):
    def emit(self, record): time.sleep(0.005)
sync_log = logging.getLogger("bench.sync"); sync_log.propagate = False; sync_log.addHandler(SlowSink())
q = queue.Queue(maxsize=20000)
async_log = logging.getLogger("bench.async"); async_log.propagate = False
from utils.logger import NonBlockingQueueHandler
async_log.addHandler(NonBlockingQueueHandler(q)); lis = logging.handlers.QueueListener(q, SlowSink()); lis.start()
sync_log.setLevel(logging.INFO); async_log.setLevel(logging.INFO)
def lat(lg):
    xs = []
    for i in range(100):
        t = time.perf_counter_ns(); lg.info("tick %d", i); xs.append(time.perf_counter_ns() - t)
    return xs
print("  synchronous handler (original style):", fmt(lat(sync_log), 1e6), "ms")
print("  queue handler (new)                  :", fmt(lat(async_log), 1e6), "ms")
lis.stop()
