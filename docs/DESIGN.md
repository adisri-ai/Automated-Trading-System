# Concurrency, low-latency and crash-recovery redesign

Branch `concurrency-recovery-lowlatency`.  This document is the reference for *what changed, why, how it was verified,
and what is still unverified*.  Evidence tags used below:

* **[R]** reproduced by running the original code
* **[S]** read from source (not executed) — credible, but not proven by experiment
* **[T]** a test in `tests/` fails if the bug is re-introduced (checked by mutation: I re-introduced the bug and watched the test fail)

## 0. Scope and what I could not touch

The public repo is mid-refactor and the core strategy is deliberately hidden.  I therefore could **not** run the real
strategy, `config/settings.py`, or `broker/smartapi_utils/fund_manager.py` (all absent).  Everything here is verified
against stand-ins (`tests/fakes.py`: a fake broker that can time out *after* accepting an order, a recording strategy).
Section 6 lists the contract your private strategy must satisfy.  Imports that are inconsistent between your public
tree and (evidently) your local tree — e.g. `core.option_selector.nifty_calendar_delta_selector`,
`strategy.Nifty_Calendar_Strategy` vs the file `Nifty_Calendar_Straegy.py`, `broker.smartapi_utils.fund_manager` — were
left alone.

## 1. Architecture

```
 websocket thread ──publish──► TickMailbox (conflating latest-value, O(1)) ─┐
                                                                            ▼
 order tracker thread ─┐                                          ┌─ ENGINE THREAD ─┐   the ONLY thread that
 UI / other threads ───┴─► Engine.post(fn) ─► control inbox ─────► │   strategy.*    │   touches strategy state
                                                                   └───────┬─────────┘
                                   OrderManager.buy/sell (runs on engine)  │
                                                                           ▼
        INTENT ─► journal.fdatasync ─► gateway.place_order(tag) ─► ACK ─► tracker polls order book ─► FILL
           (WAL)                         exactly one attempt         (journal)        │
                                                                                     ▼
              engine delivers outcome ─► strategy.on_order_complete ─► applied=True ─► atomic snapshot ─► gate opens
```

| Module | Responsibility |
|---|---|
| `core/engine.py` | single-writer actor; control inbox beats ticks; `pump()` lets `wait_for_orders()` run inside a tick without self-deadlock; halts (fail-safe) after repeated strategy errors |
| `core/concurrency.py` | `TickMailbox` (conflation), `LatencyStats` |
| `core/order_state.py` | explicit order state machine; `apply()` is pure so live code and WAL replay are the same code |
| `broker/smartapi_utils/order_manager.py` | idempotent submission, reconciliation by client tag, single tracker thread, exactly-once delivery |
| `broker/smartapi_utils/websocket_manager.py` | supervisor + backoff + stale-feed watchdog; callbacks only publish |
| `broker/smartapi_utils/gateway.py` | per-endpoint token buckets; place/cancel are never retried |
| `broker/smartapi_utils/fast_http.py` | connection reuse for the SDK (see §5) |
| `persistence/journal.py` | WAL: CRC-framed records, pre-allocated segments, group-commit `fdatasync`, torn-tail recovery |
| `persistence/snapshot.py`, `txt_repository.py` | write-temp/fsync/rename/fsync-dir snapshots with CRC and a last-good `.prev` |
| `core/recovery.py` | snapshot + journal tail + broker reconciliation |
| `core/runtime_manager.py` | ordered, idempotent start/stop; clean-shutdown marker |
| `core/rt.py` | opt-in OS tuning (affinity, SCHED_FIFO, mlockall, GC freeze) |
| `utils/logger.py` | non-blocking, redacting diagnostic log (not the recovery mechanism) |

### Invariants the design maintains
1. **Single writer:** strategy state is mutated by exactly one thread.
2. **No I/O under a lock, no lock across a callback.** (`OrderManager._lock` guards dict operations only; `fdatasync` and REST happen outside it.)
3. **Intent before effect:** an order's INTENT is durable before any byte can reach the broker.
4. **At-most-one broker order per intent:** after any ambiguity we look the order up by tag; we never re-send blind.
5. **Exactly-once delivery:** every terminal order reaches the strategy once.  `applied` lives *only* in the snapshot, atomically with the strategy state it describes.
6. **Gate cannot leak:** "occupied" is derived from the order table, not a flag; every order reaches a terminal state.
7. **Terminal states are absorbing and fill counts never regress** [T: property tests].
8. **Fail-safe over fail-open:** unknown outcome, partial-fill-then-cancel, or a crashing strategy callback → HALT + CRITICAL log, never a guess.

Lock order (never reversed): `OrderManager._lock → Journal._wlock → Journal._slock`.

## 2. Bug catalogue

| # | Where | Problem | Evidence | Fix |
|---|---|---|---|---|
| 1 | `websocket_manager.on_data` | strategy ran on the feed thread under a lock; an order inside it blocked the feed (original retry loop `sleep(60)`×5) | S; benchmark: feed stalls 20 ms/tick when strategy takes 20 ms, 0.00 ms now | engine thread + mailbox |
| 2 | `order_manager.buy/sell` | `self.lock` held across the whole retry loop incl. sleeps | S | lock never held across I/O |
| 3 | `order_manager` | `pending_orders` bare bool set in 6 places; exception between set/clear ⇒ trading stuck forever | S | gate derived from order table |
| 4 | `order_engine.place_order` | blind retry of a non-idempotent call ⇒ duplicate live orders after a lost response | S, **T** (`timeout_after`) | one attempt; reconcile by tag |
| 5 | recovery path | matched *any* order with same symbol/qty (incl. old completed ones); SELL path searched `transactiontype == "BUY"` | S, **T** | tag match; baseline-ids-guarded heuristic |
| 6 | `monitor_order` | saved state **before** telling strategy of the fill; cleared pending **before** strategy updated ⇒ window to fire on stale state | S, **T** | deliver → mark applied → snapshot → open gate |
| 7 | `monitor_order` | live orders abandoned at the 300 s timeout | S, **T** | cancel + reconcile |
| 8 | `monitor_order` | thread per order, `orderBook` every 5 s; called nonexistent `refresh_positions` | S | one tracker, 0.3 s, alias added |
| 9 | `websocket_manager` | `sys.exit()` in the websocket thread kills only that thread ⇒ zombie process, positions open, no feed | S | no exits; supervisor reconnects |
| 10 | `websocket_manager` | `subscribe_token` vs `on_open` mutate/iterate the same set; subscriptions lost across reconnect | S, **T** (storm test fails 3/3 on mutated code) | snapshot+`connected` under one lock |
| 11 | `websocket_manager` | `datetime.now(pytz…)` per tick; `connect()` blocks forever | S; 2.4 → 0.9 µs | precomputed deadline; non-blocking connect |
| 12 | `HoldingsManager` | list swapped under readers; `has_holding` compared a str to a list of dicts ⇒ always `False` | **R** | copy-on-write tuple; real lookup |
| 13 | `TradingSystem` | busy-spin `while not is_set()` (100 % core, steals GIL); `datetime.datetime` AttributeError; `self.boker`; wrong ctor args; non-thread-safe singleton | S | `Event.wait`, fixes, double-checked lock |
| 14 | `app.py` | `STOP_EVENT` re-created each Streamlit rerun ⇒ Stop button sets a *different* event; running-guard in per-tab `session_state` ⇒ 2nd tab starts a 2nd trader; manual-stop branch was dead code (loop condition exits first ⇒ shutdown never ran) | S (Streamlit rerun semantics inferred, UI not executed) | `cache_resource`, process-wide guard, reachable stop branch |
| 15 | `TxtRepository` | truncate-then-write: crash mid-write ⇒ empty/corrupt state | **R: 58/60** `kill -9` runs unreadable; **0/40** now **T** | atomic snapshot |
| 16 | order pricing | float `floor(p/0.05)*0.05` loses a tick on exact-tick prices (0.35→0.30, 1.15→1.10, 2.30→2.25) | **R** (6,457 of ~100k prices) **T** | integer paise arithmetic |
| 17 | `smartapi_authenticator` | tokens written to module `global`s ⇒ `client.session` always `None`; `login()` returned `False` on failure and callers continued | S | instance attrs, raises `LoginError` |
| 18 | `smartapi_factory` | `OrderManager(repository=None)` ⇒ `repository.save` would `AttributeError` after the first fill; literal `"CLIENT_CODE"`; wrong import paths | S | wired properly |
| 19 | `broker_adapter.py` | `IndentationError` on import; adapter never implemented abstract `login` | **R** (`ast.parse` fails) | fixed |
| 20 | `market_utils` | top-level `import win32com` breaks every import on Linux/Docker | S | lazy import |
| 21 | `greeks_engine.get_ltp` | returned `0` for "no data" — indistinguishable from a price; a PnL rule would see a 100 % winner | S | returns `None` |
| 22 | `greeks_engine` | 2 pandas mask scans over ~150k rows per option per chain request | **R: 17.6 ms/lookup → 0.07 µs** (~2 s CPU per 120-option chain) | dict index, on-disk daily cache |
| 23 | `DeltaSelector` | sequential unbounded REST calls on the tick path; `float(None)` evaluated before its `None` check | S | websocket price first, ≤5 REST probes |
| 24 | SmartApi SDK 1.5.5 | builds a pooled `reqsession` but `_request` calls module-level `requests.request` ⇒ new DNS+TCP+TLS per call | S (SDK source) + benchmark | `fast_http.install_keepalive` |
| 25 | SmartApi SDK 1.5.5 | error path logs full request headers incl. `Authorization: Bearer <JWT>`; `_on_error` sleeps 10 s and reconnects recursively inside the callback | S | redaction filter on SDK logger; `max_retry_attempt=0` |
| 26 | repo | no `.gitignore`; `config/settings.py` (credentials), state and logs were one `git add .` from being committed | **R** | `.gitignore` added |
| 27 | **my own** first draft | `ORDER_APPLIED` was replayed from the WAL ⇒ after a crash between "strategy updated" and "snapshot durable", old strategy state + `applied=True` ⇒ **fill lost** | found by the kill-9 harness, **T** (`test_fill_applied_but_snapshot_not_yet_durable…`) | `applied` is snapshot-only; WAL gets an audit record |

## 3. Event journal and recovery

Journal event types: `SESSION_START/END`, `ORDER_INTENT`, `ORDER_ACKED`, `ORDER_STATUS`, `ORDER_CANCEL_REQ`,
`AUDIT_APPLIED` (audit only, ignored by replay), `WS_OPEN/WS_CLOSE`, `HALT`.  Strategy code can add its own with
`journal.append("SIGNAL", {...})`.  Order/intent/fill records are the authoritative state; the text log is for humans.

Startup order (enforced by `RuntimeManager.start`): `strategy.initialize()` → `recover()` → engine/tracker/websocket start.

| Crash point | What recovery does |
|---|---|
| before INTENT durable | nothing to recover; strategy re-decides |
| after INTENT, before broker saw it | INTENT absent from order book ⇒ `REJECTED(never reached broker)`; strategy may re-issue |
| after broker accepted, before ACK recorded | found by `ordertag` ⇒ adopted; **not re-sent** |
| after ACK, order fills while down | order book shows `complete` ⇒ `FILLED` ⇒ delivered once |
| after strategy applied fill, snapshot not durable | old snapshot has `applied=False` ⇒ redelivered ⇒ consistent |
| torn last journal record | CRC mismatch ⇒ tail discarded, log stays appendable |
| newest snapshot corrupt | falls back to `.prev` generation |
| acked order absent from today's order book | HALT (needs a human) |
| journal corrupt mid-log | `JournalCorrupt` (never guessed) |

## 4. Verification performed

* `pytest tests` — 46 unit/property/integration tests, plus `tests/test_crash_e2e.py`: **real processes, real SIGKILL**,
  random kill points inside widened INTENT→send→ACK windows, order filled while down, recovery run itself killed, then a
  settle run.  40 seeds; passed 40/40 on two consecutive runs.  Invariants: exactly one broker order, fill applied exactly
  once, nothing left pending.
* Mutation checks (bug re-introduced → named test must fail): gate removed, blind retry, gate opened before strategy
  callback, no cancel at timeout, no reconciliation, absorbing-terminal rule removed, subscription critical section split,
  intent not journaled (9–10/40 e2e failures), order not findable by tag (9/40).  Two of my first tests did **not** catch
  their mutations; I rewrote them until they did.
* A real defect (#27) was found by this harness, not by reading code.

### Benchmarks (`benchmarks/`, this sandbox — re-run on your machine before quoting)
| | original | new |
|---|---|---|
| per-tick work on websocket thread (p50) | 2.38 µs | 0.94 µs (2.5×) |
| websocket-thread stall when strategy takes 20 ms | 20.15 ms/tick | 0.00 ms (p99 0.03) |
| tick → `evaluate_tick` through the engine, ~20k ticks/s | n/a | p50 20 µs, p99 53 µs, p99.9 96 µs |
| token lookup (150k-row master) | 17.6 ms | 0.07 µs |
| log call with a 5 ms-per-record sink | 5.2 ms | 0.01 ms |
| REST call, loopback TLS | 15.5 ms (new connection) | 0.45 ms (pooled) — **before** WAN round-trips |
| durable journal append (`fdatasync`) | — | p50 113 µs, p99 235 µs (sandbox FS; a real SSD/cloud disk will differ) |
| atomic snapshot (4 KB) | — | p50 0.5 ms |

## 5. What dominates real latency (be honest in interviews)

The micro-optimisations in the hot path are worth microseconds.  The order path is dominated by **network round trips to
the broker** (tens of ms), and the SDK was re-doing DNS+TCP+TLS on every call (#24).  The biggest wins, in order:
connection reuse; not blocking the feed on strategy work; removing the 2 s pandas chain scans; bounded timeouts.  CPython's
GIL caps what thread tuning can achieve — see `docs/OS_CONCEPTS.md` for the process-split route.

## 6. Contract your private strategy must satisfy (behaviour changes to check)

1. **Threading:** all `BaseStrategy` callbacks run on the engine thread, never concurrently.  No locks needed; don't block long.
2. `evaluate_tick(token, ltp, market_data)` now receives **conflated** ticks (latest price per token), not every tick.  If your logic counts ticks, change it to time-based.  `market_data` has every dirty token refreshed before the first call.
3. `buy()/sell()` return the broker order id or `None`.  `None` now also means "halted / shutting down".  There are **no 60 s sleeps and retries any more** — a rejected order returns promptly; re-issue on a later tick if the condition still holds.
4. `on_order_placed(symbol, side, order_id)` is called inline after the broker ack (as before).  `on_order_complete(symbol, side, average_price)` is delivered on the engine thread, possibly *from inside* `wait_for_orders()`.
5. New optional `on_order_failed(symbol, side, order_id, status, filled_qty)` — implement it to clear any "pending" marker.  (The original dropped rejections silently.)
6. `get_ltp()` returns `None` (never `0`) when unavailable.
7. `price` argument of `buy()` is still ignored (as originally).
8. `repository.save(state)` is still synchronous/durable; `repository.load()` still returns your state dict (legacy plain-JSON files are read transparently).
9. Never call `sys.exit()`; use the stop event.

## 7. Known limitations / unverified
* **`ordertag`**: the SDK forwards arbitrary params and the order book has an `ordertag` field, but I could not confirm the *place-order* endpoint accepts and echoes it.  If it doesn't, recovery falls back to a heuristic (same symbol/side/qty, not in the startup baseline).  Run `tools/verify_ordertag.py --live` once (places and cancels a far-from-market order).
* Order-book status strings are mapped from memory of the API (`complete/rejected/cancelled/expired`, else open/partial by `filledshares`); unknown strings degrade to "open".
* Rate-limit defaults in `gateway.py` are conservative guesses; tune to your account.
* Residual risk: if `placeOrder` raises and the order book stays unreadable/lagging for > `reconcile_window_s` (8 s), the order is `UNKNOWN`: the gate stays closed and the system HALTs after 5 min.  It will not double-send, but a human must look.
* `kill -9` kills a process; the kernel page cache survives.  These tests prove framing/atomicity/torn-write handling, **not** that `fsync` reaches the platter under power loss.  That needs VM-level fault injection (dm-flakey, libeatmydata inverse, QEMU).
* Windows (your dev box) is supported in code (`fsutil` fallbacks) but **untested**; production Docker/Linux is what was tested.
* Streamlit UI changes were syntax-checked only.
* A single Python process is bound by the GIL; this design minimises GIL hold-time but cannot remove it.

## 8. Operations
Env vars: `TS_STATE_DIR` (journal + lock, default `state/`), `TS_LOG_DIR`, `TS_LOG_CONSOLE=0`, `TS_CACHE_DIR`,
`TS_RT=1` (+ `TS_CPU_ENGINE=3`, `TS_RT_PRIO=10`) for OS tuning.  Docker for tuning:
`--cap-add=SYS_NICE --cap-add=IPC_LOCK --ulimit memlock=-1 --cpuset-cpus=2,3`.  Mount `state/` on a persistent volume.
