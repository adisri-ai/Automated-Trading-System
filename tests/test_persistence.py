import json
import os
import random
import subprocess
import sys
import textwrap
import threading
import time

import pytest

from persistence.journal import Journal, JournalCorrupt
from persistence.snapshot import read_snapshot, write_snapshot

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def test_journal_roundtrip_across_reopen(tmp_path):
    j = Journal(str(tmp_path))
    for i in range(100):
        j.append("EV", {"i": i}, durable=(i % 10 == 0))
    j.close()
    j2 = Journal(str(tmp_path))
    recs = list(j2.replay())
    assert [r.seq for r in recs] == list(range(1, 101))
    assert recs[57].data == {"i": 57}
    assert j2.append("EV", {"i": 100}) == 101            # numbering continues


def test_torn_tail_is_discarded_and_log_stays_appendable(tmp_path):
    j = Journal(str(tmp_path), segment_bytes=1 << 20)
    for i in range(10):
        j.append("EV", {"i": i})
    j.sync()
    seg = j._segments()[0]
    end = j._off
    j.close()
    # simulate a torn write: flip bytes inside the last record's payload
    with open(seg, "r+b") as f:
        f.seek(end - 5)
        f.write(b"\xff\xff\xff\xff\xff")
    j2 = Journal(str(tmp_path), segment_bytes=1 << 20)
    assert [r.seq for r in j2.replay()] == list(range(1, 10))   # record 10 dropped, 1..9 intact
    assert j2.torn_tail_bytes > 0
    assert j2.append("EV", {"after": 1}) == 10
    assert [r.seq for r in j2.replay()][-1] == 10


def test_corruption_in_non_final_segment_is_fatal_not_guessed(tmp_path):
    j = Journal(str(tmp_path), segment_bytes=512)
    for i in range(60):
        j.append("EV", {"i": i, "pad": "x" * 20})
    j.close()
    segs = sorted(p for p in os.listdir(tmp_path) if p.startswith("wal-"))
    assert len(segs) > 2
    with open(os.path.join(tmp_path, segs[0]), "r+b") as f:
        f.seek(12)
        f.write(b"\x00\xff\x00\xff")
    with pytest.raises(JournalCorrupt):
        Journal(str(tmp_path), segment_bytes=512)


def test_rotation_and_prune(tmp_path):
    j = Journal(str(tmp_path), segment_bytes=512)
    for i in range(80):
        j.append("EV", {"i": i, "pad": "x" * 20})
    n_before = len(j._segments())
    assert n_before > 3
    removed = j.prune(upto_seq=60)
    assert removed >= 1
    left = [r.seq for r in j.replay()]
    assert left[-1] == 80 and all(s >= 1 for s in left)
    assert 61 in left and 80 in left                      # nothing > 60 was pruned
    j.close()


def test_group_commit_shares_fsyncs_and_loses_nothing(tmp_path):
    j = Journal(str(tmp_path))
    N_THREADS, PER = 16, 60
    seqs = []
    lock = threading.Lock()

    def worker(t):
        for k in range(PER):
            s = j.append("EV", {"t": t, "k": k}, durable=True)
            with lock:
                seqs.append(s)
    ts = [threading.Thread(target=worker, args=(t,)) for t in range(N_THREADS)]
    [t.start() for t in ts]; [t.join() for t in ts]
    total = N_THREADS * PER
    assert sorted(seqs) == list(range(1, total + 1))      # unique, contiguous
    assert j.durable_seq == total
    assert j.sync_count < total                           # group commit actually batched
    j.close()
    assert len(list(Journal(str(tmp_path)).replay())) == total


def test_snapshot_atomic_prev_generation_and_legacy(tmp_path):
    p = str(tmp_path / "state.json")
    write_snapshot(p, b'{"a":1}', 5)
    write_snapshot(p, b'{"a":2}', 9)
    assert read_snapshot(p)[:2] == (9, b'{"a":2}')
    with open(p, "r+b") as f:                              # corrupt the current generation
        f.seek(-2, os.SEEK_END); f.write(b"zz")
    seq, body, which = read_snapshot(p)
    assert (seq, body, which) == (5, b'{"a":1}', "prev")   # falls back to last good one
    legacy = str(tmp_path / "old.json")
    open(legacy, "w").write('{"positions": {}}')
    assert read_snapshot(legacy)[2] == "legacy"


_SNAP_WRITER = textwrap.dedent("""
    import sys; sys.path.insert(0, {root!r})
    from persistence.snapshot import write_snapshot
    import json
    state = {{"positions": {{f"leg{{i}}": {{"qty": 75, "pad": "x"*200}} for i in range(400)}}}}
    i = 0
    while True:
        state["n"] = i
        write_snapshot({path!r}, json.dumps(state).encode(), i)
        i += 1
""")


def test_snapshot_survives_kill_9_every_time(tmp_path):
    """Same harness that left the ORIGINAL TxtRepository unreadable in 58/60 runs."""
    path = str(tmp_path / "positions.json")
    script = tmp_path / "w.py"
    script.write_text(_SNAP_WRITER.format(root=ROOT, path=path))
    bad = 0
    for _ in range(40):
        p = subprocess.Popen([sys.executable, str(script)])
        time.sleep(random.uniform(0.05, 0.25))
        p.kill(); p.wait()
        got = read_snapshot(path)
        if got is None:
            # allowed only if the very first write had not completed yet
            continue
        try:
            json.loads(got[1])
        except ValueError:
            bad += 1
    assert bad == 0


_JOURNAL_WRITER = textwrap.dedent("""
    import sys, os; sys.path.insert(0, {root!r})
    from persistence.journal import Journal
    j = Journal({d!r}, segment_bytes=64*1024)
    ack = os.open({ack!r}, os.O_WRONLY|os.O_CREAT|os.O_APPEND)
    i = 0
    while True:
        s = j.append("EV", {{"i": i, "pad": "y"*100}}, durable=True)
        os.write(ack, f"{{s}}\\n".encode())      # we only print AFTER append() reported durability
        i += 1
""")


def test_every_acknowledged_durable_record_survives_kill_9(tmp_path):
    d, ack = str(tmp_path / "wal"), str(tmp_path / "ack.txt")
    script = tmp_path / "jw.py"
    script.write_text(_JOURNAL_WRITER.format(root=ROOT, d=d, ack=ack))
    for round_ in range(15):
        p = subprocess.Popen([sys.executable, str(script)])
        time.sleep(random.uniform(0.1, 0.35))
        p.kill(); p.wait()
        acked = [int(x) for x in open(ack).read().split()] if os.path.exists(ack) else []
        j = Journal(d, segment_bytes=64 * 1024)
        have = [r.seq for r in j.replay()]
        assert have == list(range(1, len(have) + 1)), "gap or reorder in recovered log"
        if acked:
            assert max(acked) <= have[-1], "an acknowledged-durable record was lost"
        j.close()
        os.remove(ack) if os.path.exists(ack) else None
        # next round continues the same journal (resume after crash)
