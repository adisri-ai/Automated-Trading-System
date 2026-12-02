"""
Strategy-state repository (drop-in replacement for the original TxtRepository).

API compatibility
-----------------
    repo.save(strategy_state_dict)      # unchanged; durable when it returns (wait=True default)
    repo.load() -> strategy_state_dict  # unchanged; None if nothing saved yet

What changed underneath
-----------------------
* Original: open(path,"w") + json.dump  -> the file is truncated *before* the new bytes exist.
  A crash mid-write left an empty/partial file => total loss of strategy state
  (reproduced: 58/60 kill -9 runs).  Now: atomic temp+fsync+rename with a CRC and a
  last-good `.prev` generation (see persistence/snapshot.py).
* The snapshot also carries the order table and the journal sequence number it is consistent
  with, so recovery = snapshot + journal-tail replay.
* Writes can be handed to a background writer (wait=False) so disk latency never lands on the
  trading thread; the writer *conflates*: if 5 snapshots queue up only the newest is written.
"""
import json
import logging
import os
import threading
from typing import Callable, Optional, Tuple

from persistence.snapshot import read_snapshot, write_snapshot

try:
    from config.settings import POSITIONS_FILE
except ImportError:                                   # config is deliberately not in the public repo
    POSITIONS_FILE = os.environ.get("POSITIONS_FILE", "positions.json")

log = logging.getLogger("TRADING_SYSTEM.repository")

# () -> (journal_seq, orders_dict) captured atomically w.r.t. the order table
OrdersProvider = Callable[[], Tuple[int, dict]]


class TxtRepository:
    def __init__(self, path: Optional[str] = None, orders_provider: Optional[OrdersProvider] = None,
                 on_durable: Optional[Callable[[int], None]] = None):
        self.path = path or POSITIONS_FILE
        self.orders_provider = orders_provider
        self.on_durable = on_durable                     # e.g. journal.prune(seq) once a snapshot covers it
        self._cv = threading.Condition()
        self._pending: Optional[Tuple[int, bytes]] = None  # (ticket, body) - newest wins
        self._ticket = 0
        self._done = 0
        self._last_seq = 0
        self._stop = False
        self._thread: Optional[threading.Thread] = None
        self._write_lock = threading.Lock()              # serialises all writers (sync path + bg thread)
        self.write_errors = 0

    # ------------------------------------------------------------------ write path
    def _encode(self, strategy_state) -> Tuple[int, bytes]:
        seq, orders = self.orders_provider() if self.orders_provider else (self._last_seq, {})
        body = json.dumps({"strategy": strategy_state, "orders": orders},
                          default=str, separators=(",", ":")).encode()
        return seq, body

    def save(self, data, wait: bool = True) -> int:
        """Persist `data` (the strategy's serialize() output).

        wait=True  : returns after the snapshot is durable (original semantics).
        wait=False : returns a ticket immediately; background thread writes the newest pending
                     snapshot.  Use flush(ticket) if you later need durability."""
        seq, body = self._encode(data)                   # serialisation happens on the caller's thread:
                                                         # it must be consistent with the caller's view of state
        if wait:
            with self._cv:
                self._ticket += 1
                ticket = self._ticket
            self._write(seq, body)
            with self._cv:
                self._done = max(self._done, ticket)
                self._cv.notify_all()
            return ticket
        with self._cv:
            self._ticket += 1
            ticket = self._ticket
            self._pending = (ticket, body, seq)
            self._ensure_thread()
            self._cv.notify_all()
        return ticket

    def _write(self, seq: int, body: bytes) -> None:
        with self._write_lock:
            write_snapshot(self.path, body, seq)
            self._last_seq = max(self._last_seq, seq)
        if self.on_durable:
            try:
                self.on_durable(seq)
            except Exception:
                log.exception("on_durable hook failed")

    def _ensure_thread(self) -> None:
        if self._thread is None or not self._thread.is_alive():
            self._stop = False
            self._thread = threading.Thread(target=self._run, name="snapshot-writer", daemon=True)
            self._thread.start()

    def _run(self) -> None:
        while True:
            with self._cv:
                while self._pending is None and not self._stop:
                    self._cv.wait()
                if self._pending is None and self._stop:
                    return
                ticket, body, seq = self._pending
                self._pending = None                      # conflation: older queued snapshots are superseded
            try:
                self._write(seq, body)
            except Exception:
                self.write_errors += 1
                log.exception("snapshot write failed")
            with self._cv:
                self._done = max(self._done, ticket)
                self._cv.notify_all()

    def flush(self, ticket: Optional[int] = None, timeout: float = 10.0) -> bool:
        with self._cv:
            target = self._ticket if ticket is None else ticket
            return self._cv.wait_for(lambda: self._done >= target, timeout)

    def close(self) -> None:
        self.flush()
        with self._cv:
            self._stop = True
            self._cv.notify_all()
        if self._thread:
            self._thread.join(timeout=5)

    # ------------------------------------------------------------------ read path
    def load_full(self) -> Optional[dict]:
        got = read_snapshot(self.path)
        if got is None:
            return None
        seq, body, which = got
        try:
            doc = json.loads(body)
        except ValueError:
            return None
        if which == "legacy" or "strategy" not in doc:   # pre-WAL file: the whole doc IS the strategy state
            doc = {"strategy": doc, "orders": {}}
        if which == "prev":
            log.warning("repository: current snapshot unreadable, recovered from previous generation")
        doc["seq"] = seq
        doc["source"] = which
        return doc

    def load(self):
        doc = self.load_full()
        if not doc:
            return None
        return doc["strategy"] or None
