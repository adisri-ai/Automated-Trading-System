"""
Crash recovery:   snapshot  +  journal tail  +  broker reconciliation.

Order of operations at startup (the caller must follow it):

    1. repository / journal / order manager constructed
    2. strategy.initialize()          -> strategy restores ITS state from repository.load()
    3. recover(...)                   -> this module
    4. engine.start(); ws.connect()   -> ticks only flow once state is consistent

Algorithm
---------
  a. Load the newest valid snapshot (atomic file, CRC-checked, falls back to the previous generation).
     It holds {strategy state, order table, journal seq it is consistent with}.
  b. Replay journal records with seq > snapshot.seq into the order table (same `apply()` as live code).
  c. Reconcile every non-terminal order against the broker's order book (the broker is the source of truth):
        found by tag/id      -> adopt its real status (fills that happened while we were down are applied)
        INTENT, absent       -> it never reached the broker: REJECTED
        previous-day leftover-> EXPIRED
        acked but absent     -> HALT (inconsistent; needs a human)
  d. Every terminal order the strategy has not yet consumed (applied == False) is delivered through the normal
     engine path.  The `applied` flag lives in the same atomic snapshot as the strategy state, so a crash between
     "strategy updated" and "snapshot written" simply redelivers - effect is exactly-once.
"""
import logging
import time

log = logging.getLogger("TRADING_SYSTEM.recovery")


def recover(repository, journal, order_manager, *, session_info: dict = None) -> dict:
    t0 = time.perf_counter()
    doc = repository.load_full() if repository is not None else None
    snap_seq = doc["seq"] if doc else 0
    source = doc["source"] if doc else "none"
    journal.ensure_floor(snap_seq)

    if doc and doc.get("orders"):
        order_manager.restore(doc["orders"])
    records = list(journal.replay(after_seq=snap_seq))
    replayed = order_manager.replay(records)
    last_type = records[-1].type if records else None
    clean_shutdown = last_type == "SESSION_END"

    journal.append("SESSION_START", {"snapshot_seq": snap_seq, "snapshot_source": source, "replayed": len(records),
                                     "previous_shutdown_clean": clean_shutdown, **(session_info or {})}, durable=True)
    if source == "prev":
        log.warning("recovery: newest snapshot was unreadable - used previous generation")
    if not clean_shutdown and (records or doc):
        log.warning("recovery: previous session did NOT shut down cleanly (last journal record: %s)", last_type)

    report = order_manager.reconcile_at_startup()
    report.update({"snapshot_seq": snap_seq, "snapshot_source": source, "journal_records": len(records),
                   "orders_changed_by_replay": replayed, "previous_shutdown_clean": clean_shutdown,
                   "elapsed_ms": round((time.perf_counter() - t0) * 1000, 1)})
    log.info("recovery complete: %s", report)
    return report
