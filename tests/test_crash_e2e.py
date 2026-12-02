"""
End-to-end crash test: real processes, real SIGKILL, real files.

Per iteration:  run#1 killed at a random instant  ->  maybe the broker fills the order while we are down  ->
run#2 (recovery) killed at a random instant too  ->  broker fills anything still open  ->  run#3 runs to completion.

Invariants that must hold for EVERY kill timing:
   (1) the broker never receives a duplicate order        (idempotent submission)
   (2) the strategy ends with the position exactly once   (exactly-once delivery of the fill)
   (3) nothing is left pending / un-applied               (gate cannot leak)
"""
import json
import os
import random
import subprocess
import sys
import time

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WORKER = os.path.join(ROOT, "tests", "crash_worker.py")
SYMBOL = "NIFTY26DEC24000CE"


def spawn(d, secs):
    return subprocess.Popen([sys.executable, WORKER, d, str(secs)], stdout=subprocess.PIPE, text=True)


def wait_ready(p):
    line = p.stdout.readline()
    return line.strip() == "READY"


def broker(d):
    path = os.path.join(d, "broker.json")
    return json.load(open(path)) if os.path.exists(path) else {"orders": {}, "place_calls": 0}


def fill_all(d, avg=101.0):
    b = broker(d)
    for o in b["orders"].values():
        if o["status"] == "open":
            o["status"], o["averageprice"], o["filledshares"] = "complete", avg, o["quantity"]
    json.dump(b, open(os.path.join(d, "broker.json"), "w"))


@pytest.mark.parametrize("seed", range(40))
def test_kill9_at_random_points_never_duplicates_never_loses_a_fill(tmp_path, seed):
    rnd = random.Random(seed)
    d = str(tmp_path)

    p = spawn(d, 5)
    wait_ready(p)
    time.sleep(rnd.uniform(0.0, 0.10))                     # crash somewhere around INTENT / send / ACK
    p.kill(); p.wait()
    if rnd.random() < 0.5:
        fill_all(d)                                         # order fills while we are down

    p = spawn(d, 5)                                         # recovery run, itself crashed at a random instant
    wait_ready(p)
    time.sleep(rnd.uniform(0.0, 0.10))
    p.kill(); p.wait()
    fill_all(d)

    p = spawn(d, 0.8)                                       # run #3: recover and finish cleanly (it may have to place
    out, _ = p.communicate(timeout=30)                      # the order itself if both earlier runs died before the send)
    assert p.returncode == 0 and "CLEAN" in out
    fill_all(d)                                             # fill whatever is open at the broker ...
    p = spawn(d, 0.8)                                       # ... and let a last run settle it
    out, _ = p.communicate(timeout=30)
    assert p.returncode == 0 and "CLEAN" in out

    b = broker(d)
    assert len(b["orders"]) == 1, f"duplicate/missing broker orders: {len(b['orders'])} (place_calls={b['place_calls']})"
    snap = json.loads(open(os.path.join(d, "positions.json"), "rb").read().split(b"\n", 1)[1])
    strat = snap["strategy"]["positions"]
    assert strat.get(SYMBOL, {}).get("entry") == 101.0, f"strategy missing the fill: {strat}"
    assert not strat.get("pending"), f"strategy still thinks an order is pending: {strat}"
    orders = snap["orders"].values()
    filled = [o for o in orders if o["state"] == "FILLED"]
    others = [o for o in orders if o["state"] != "FILLED"]
    assert len(filled) == 1 and filled[0]["applied"], orders
    # an attempt that died between INTENT and the send is correctly recorded as REJECTED(never reached broker)
    assert all(o["state"] == "REJECTED" and o["applied"] for o in others), others
