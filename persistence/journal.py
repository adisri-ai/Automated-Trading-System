"""
Write-ahead journal (WAL) - the durable, ordered event log of the trading system.

Why it exists (and why a text log is NOT enough)
------------------------------------------------
logger output answers "what happened?" for a human.  The journal answers "what is the
state of the world?" for a *program* after a crash.  Rule of the system:

        record the INTENT durably  ->  perform the side effect  ->  record the OUTCOME

so after a crash we can always tell "was this order possibly sent?" and reconcile it against the broker.

On-disk format (one segment = one file, pre-allocated, append-only)
-------------------------------------------------------------------
    record := u32 payload_len | u32 crc32(payload) | payload (compact JSON)
    payload = {"s": seq, "t": wall_ns, "y": type, "d": data}

* A zero header (len == 0) marks end-of-log in a pre-allocated segment.
* A CRC mismatch marks a torn write.  Everything before it is intact because fdatasync()
  flushes *all* earlier dirty pages of the file, so a durable record implies all
  earlier records are durable.  Torn tail => truncate, continue.
* Corruption in a NON-final segment cannot be a torn tail => JournalCorrupt (never guess).

Group commit
------------
Many threads may ask for durability at once.  One fdatasync() satisfies every record written
before it started, so concurrent durable appends share a single disk flush (the same
leader/follower trick PostgreSQL and InnoDB use).

Lock order (never reversed):   _wlock  ->  _slock
"""
import json
import logging
import os
import re
import struct
import threading
import time
import zlib
from typing import Iterator, List, NamedTuple, Optional

from persistence.fsutil import fdatasync, fsync_dir, preallocate

log = logging.getLogger("TRADING_SYSTEM.journal")

_HDR = struct.Struct("<II")
_SEG_RE = re.compile(r"^wal-(\d{16})\.log$")


class JournalCorrupt(Exception):
    pass


class Record(NamedTuple):
    seq: int
    ts_ns: int
    type: str
    data: dict


def _frame(payload: bytes) -> bytes:
    return _HDR.pack(len(payload), zlib.crc32(payload) & 0xFFFFFFFF) + payload


def _scan(buf: bytes):
    """Yield (Record, end_offset) for each valid record; stop at first invalid/zero header.
    Returns via StopIteration value the offset where scanning stopped and whether it was clean."""
    off, n = 0, len(buf)
    while off + _HDR.size <= n:
        length, crc = _HDR.unpack_from(buf, off)
        if length == 0:
            return off, True                                  # end-of-log marker (zeroed space)
        end = off + _HDR.size + length
        if end > n:
            return off, False                                 # torn: header says more than exists
        payload = buf[off + _HDR.size:end]
        if (zlib.crc32(payload) & 0xFFFFFFFF) != crc:
            return off, False                                 # torn / corrupt
        try:
            d = json.loads(payload)
            rec = Record(d["s"], d["t"], d["y"], d["d"])
        except (ValueError, KeyError):
            return off, False
        yield_val = (rec, end)
        off = end
        yield yield_val
    return off, True


class Journal:
    def __init__(self, directory: str, *, segment_bytes: int = 8 * 1024 * 1024,
                 preallocate_segments: bool = True, start_seq: int = 1):
        self.dir = directory
        self.segment_bytes = segment_bytes
        self._prealloc = preallocate_segments
        os.makedirs(directory, exist_ok=True)

        self._wlock = threading.Lock()      # serialises writers + rotation
        self._slock = threading.Lock()      # serialises fdatasync (group commit leader)
        self._closed = False
        self._fd: Optional[int] = None
        self._off = 0
        self._last_seq = 0
        self._written = 0
        self._durable = 0
        self.sync_count = 0
        self.sync_ns = 0
        self.torn_tail_bytes = 0

        self._open_existing(start_seq)

    # ------------------------------------------------------------------ open / recovery
    def _segments(self) -> List[str]:
        names = sorted(n for n in os.listdir(self.dir) if _SEG_RE.match(n))
        return [os.path.join(self.dir, n) for n in names]

    @staticmethod
    def _first_seq(path: str) -> int:
        return int(_SEG_RE.match(os.path.basename(path)).group(1))

    def _open_existing(self, start_seq: int) -> None:
        segs = self._segments()
        if not segs:
            self._new_segment(start_seq)
            self._last_seq = start_seq - 1
            self._written = self._durable = self._last_seq
            return

        last_seq = None
        for i, path in enumerate(segs):
            with open(path, "rb") as f:
                buf = f.read()
            is_last = i == len(segs) - 1
            gen = _scan(buf)
            end_off, clean = 0, True
            try:
                while True:
                    rec, end_off = next(gen)
                    if last_seq is not None and rec.seq != last_seq + 1:
                        raise JournalCorrupt(f"sequence gap in {path}: {last_seq} -> {rec.seq}")
                    last_seq = rec.seq
            except StopIteration as stop:
                if stop.value is not None:
                    end_off, clean = stop.value
            if not clean and not is_last:
                raise JournalCorrupt(f"corruption inside non-final segment {path} at offset {end_off}")
            if is_last:
                # Reopen the final segment for appending, discarding any torn tail.
                fd = os.open(path, os.O_RDWR)
                self.torn_tail_bytes = max(0, len(buf.rstrip(b"\x00")) - end_off) if not clean else 0
                if not clean:
                    log.warning("journal: discarding torn tail (%d bytes) in %s", self.torn_tail_bytes, path)
                os.ftruncate(fd, end_off)                 # drop torn bytes ...
                if self._prealloc:
                    preallocate(fd, self.segment_bytes)   # ... and re-extend with zeros
                self._fd, self._off = fd, end_off
        self._last_seq = last_seq if last_seq is not None else self._first_seq(segs[-1]) - 1
        self._written = self._durable = self._last_seq
        fsync_dir(self.dir)

    def _new_segment(self, first_seq: int) -> None:
        path = os.path.join(self.dir, f"wal-{first_seq:016d}.log")
        fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_TRUNC, 0o644)
        if self._prealloc:
            preallocate(fd, self.segment_bytes)
        fsync_dir(self.dir)
        self._fd, self._off = fd, 0

    def ensure_floor(self, seq: int) -> None:
        """Guarantee the next appended seq is > `seq` (used when a snapshot is newer than the surviving WAL)."""
        with self._wlock:
            if self._last_seq >= seq:
                return
            with self._slock:
                fdatasync(self._fd)
                os.close(self._fd)
                self._last_seq = self._written = self._durable = seq
                self._new_segment(seq + 1)

    # ------------------------------------------------------------------ append / sync
    def append(self, etype: str, data: Optional[dict] = None, *, durable: bool = False) -> int:
        data_json = json.dumps(data if data is not None else {}, separators=(",", ":"), default=str)
        type_json = json.dumps(etype)
        ts = time.time_ns()
        with self._wlock:
            if self._closed:
                raise RuntimeError("journal closed")
            seq = self._last_seq + 1
            payload = f'{{"s":{seq},"t":{ts},"y":{type_json},"d":{data_json}}}'.encode()
            rec = _frame(payload)
            if len(rec) > self.segment_bytes:
                raise ValueError("record larger than a segment")
            if self._off + len(rec) + _HDR.size > self.segment_bytes:
                self._rotate_locked(seq)
            os.lseek(self._fd, self._off, os.SEEK_SET)
            view = memoryview(rec)
            while view:
                n = os.write(self._fd, view)
                view = view[n:]
            self._off += len(rec)
            self._last_seq = seq
            self._written = seq
        if durable:
            self._sync_to(seq)
        return seq

    def _rotate_locked(self, next_first_seq: int) -> None:
        with self._slock:
            fdatasync(self._fd)
            self._durable = self._written
            os.close(self._fd)
            self._new_segment(next_first_seq)

    def sync(self, seq: Optional[int] = None) -> None:
        self._sync_to(self._written if seq is None else seq)

    def _sync_to(self, seq: int) -> None:
        if self._durable >= seq:
            return                                           # someone else's fdatasync already covered us
        with self._slock:
            if self._durable >= seq:
                return
            target = self._written                           # everything written so far rides this flush
            t0 = time.perf_counter_ns()
            fdatasync(self._fd)
            self.sync_ns += time.perf_counter_ns() - t0
            self.sync_count += 1
            self._durable = target

    # ------------------------------------------------------------------ read side
    @property
    def last_seq(self) -> int:
        return self._last_seq

    @property
    def durable_seq(self) -> int:
        return self._durable

    def replay(self, after_seq: int = 0) -> Iterator[Record]:
        for path in self._segments():
            with open(path, "rb") as f:
                buf = f.read()
            gen = _scan(buf)
            try:
                while True:
                    rec, _ = next(gen)
                    if rec.seq > after_seq:
                        yield rec
            except StopIteration:
                pass

    def prune(self, upto_seq: int) -> int:
        """Delete segments whose every record has seq <= upto_seq (i.e. covered by a durable snapshot)."""
        removed = 0
        with self._wlock:
            segs = self._segments()
            for cur, nxt in zip(segs, segs[1:]):
                if self._first_seq(nxt) <= upto_seq + 1:
                    os.unlink(cur)
                    removed += 1
            if removed:
                fsync_dir(self.dir)
        return removed

    def close(self) -> None:
        with self._wlock:
            if self._closed:
                return
            self._closed = True
            with self._slock:
                try:
                    fdatasync(self._fd)
                    self._durable = self._written
                finally:
                    os.close(self._fd)
                    self._fd = None


class NullJournal:
    """Same interface, no durability. Used when the OrderManager is built without a journal (unit tests, legacy wiring)."""
    last_seq = 0
    durable_seq = 0
    sync_count = 0
    torn_tail_bytes = 0

    def __init__(self):
        self._n = 0

    def append(self, etype, data=None, *, durable=False):
        self._n += 1
        self.last_seq = self._n
        return self._n

    def sync(self, seq=None):
        pass

    def replay(self, after_seq=0):
        return iter(())

    def prune(self, upto_seq):
        return 0

    def ensure_floor(self, seq):
        self._n = max(self._n, seq)
        self.last_seq = self._n

    def close(self):
        pass
