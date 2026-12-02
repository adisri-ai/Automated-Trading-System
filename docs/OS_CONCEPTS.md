# Operating-systems concepts in this trading system

Three parts: **(A)** OS concepts already implemented and tested in this change, **(B)** concepts worth adding next,
ranked by value for the effort, **(C)** how to describe it truthfully.  The honest framing matters: CPython's GIL and the
network round trip to the broker bound what any of this can buy, so every item says what it actually changes and how to
*measure* it.  Measure before tuning: `py-spy dump/record`, `strace -f -T -e trace=futex,fdatasync,write`,
`perf sched latency`, `bpftrace`, `cyclictest`.

## A. Implemented (with the OS topic it maps to)

| Concept | Where | What it does here |
|---|---|---|
| **Monitor / condition variables, Mesa semantics** | `OrderManager._cv`, `Engine.wake` | waiters re-check a predicate in a loop; the "clear the flag *before* draining" ordering in `Engine._run` is the classic lost-wakeup avoidance |
| **Single-writer / run-to-completion (actor model)** | `core/engine.py` | one thread owns strategy state ⇒ no data races by construction instead of lock discipline |
| **Producer/consumer with a latest-value register** | `TickMailbox` | conflation bounds staleness to one tick and memory to one slot per token |
| **Deadlock & priority-inversion avoidance** | lock order documented; no I/O under locks | `OrderManager._lock → Journal._wlock → Journal._slock`; no lock held across callbacks |
| **Copy-on-write publication (RCU-style)** | `HoldingsManager` | build a new immutable tuple, publish with one reference store; readers never see a partial list |
| **Write-ahead logging, group commit** | `persistence/journal.py` | intent logged before effect; N concurrent durable appends share one `fdatasync` (leader/follower, as in PostgreSQL/InnoDB) |
| **Crash consistency of the file system** | `persistence/snapshot.py` | write-temp → `fsync` → `rename(2)` (atomic) → `fsync` the *directory*; CRC + previous generation; torn-tail detection |
| **`fsync` vs `fdatasync`, pre-allocation** | `persistence/fsutil.py` | `posix_fallocate` keeps file size constant so `fdatasync` skips metadata commits |
| **Page cache vs stable storage** | tests | `kill -9` cannot lose page-cache data, so those tests prove atomicity/framing, *not* power-loss durability — a distinction worth stating out loud |
| **Advisory file locking (`flock`)** | `FileLock`, `TradingSystem.initialize_trading_system` | "only one trader per account"; the kernel releases it automatically on process death, even `kill -9` (a PID file would go stale) |
| **Token-bucket traffic shaping** | `gateway.RateLimiter` | per-endpoint quotas; sleeps outside the lock |
| **Idempotency & exactly-once effects** | order tag + reconciliation + snapshot-atomic `applied` | the distributed-systems answer to "did the packet arrive?" |
| **Watchdogs / failure detection** | stale-feed watchdog, engine-stall check | detect "connected but silent" and "thread alive but stuck" |
| **CPU affinity** | `core/rt.py` (`sched_setaffinity`) | on Linux pid 0 = calling *thread*; keeps the engine hot in one core's cache |
| **Real-time scheduling class** | `core/rt.py` (`SCHED_FIFO`) | runs until it blocks; needs `CAP_SYS_NICE`; opt-in (`TS_RT=1`) |
| **Memory locking** | `core/rt.py` (`mlockall`) | no page fault ⇒ no disk read mid-tick; needs `IPC_LOCK` |
| **Garbage-collector pause control** | `gc.freeze()` + raised thresholds | takes startup objects out of the scan set to avoid multi-ms gen-2 pauses |
| **TCP connection reuse** | `fast_http.py` | removes DNS+TCP+TLS per order call (15.5 ms → 0.45 ms on loopback) |
| **Nagle + delayed-ACK interaction** | found while benchmarking | my toy server's two small writes stalled ~40 ms until `TCP_NODELAY` was set — a real trap for any small-message protocol |

Verified here: affinity, `SCHED_FIFO` and `mlockall` all succeeded in the sandbox (it runs with the capabilities), and the
code degrades to a logged no-op when unprivileged (`tests/test_runtime.py`).  I have **not** measured their latency benefit
on a real trading host.

## B. Next, ranked

### Tier 1 — likely to matter
1. **Split ingestion and decision into separate processes (escape the GIL).**
   Feed process → `multiprocessing.shared_memory` SPSC ring buffer → engine process.  Concepts: shared memory / `mmap`,
   cache-line padding (false sharing), memory ordering (x86 TSO vs ARM weak ordering), seqlocks.  Caveat: Python has no
   atomics; publish with a sequence counter written *after* the payload and verify with a read-retry loop, or do the ring in
   a small C/Rust extension.  Gain: removes GIL contention between websocket parsing and strategy.  Cost: real complexity.
2. **Network-stack tuning.**  Keep-alive (done); `net.ipv4.tcp_slow_start_after_idle=0` (an idle but warm connection otherwise
   restarts congestion-window growth — directly relevant to the keep-alive ping); `TCP_NODELAY` (urllib3 already sets it);
   resolve DNS once and pin; run in the region closest to the broker's API (measure RTT with `curl -w`); `SO_BUSY_POLL`
   only if you move to a custom socket loop.  Because the order path is network-bound, this likely beats every CPU tweak.
3. **CPU isolation.**  `isolcpus=`/`nohz_full=`/`rcu_nocbs=` or a cgroup-v2 `cpuset` for the engine core; move NIC IRQs off it
   (`/proc/irq/*/smp_affinity`, stop `irqbalance`); `taskset`/NUMA pinning.  Combine with the existing `TS_CPU_ENGINE`.
4. **Memory.**  Disable Transparent Huge Pages (khugepaged compaction causes latency spikes), `vm.swappiness=0`, pre-fault
   the heap at startup.  `mlockall` is already in.

### Tier 2 — durability work (resume-friendly, deeper OS)
5. **Prove `fsync` behaviour:** crash-test with `dm-flakey`/`dm-log-writes` or QEMU power-cut injection; `strace -e fdatasync -T`
   to confirm syscalls-per-order; compare `O_DSYNC`, `mmap`+`msync`, and `io_uring` batching (measure first — on NVMe the
   win may be small).
6. **Checksummed, versioned snapshots + background compaction** (LSM-style) if the order table grows.
7. **Replay-based audit tool:** rebuild any past moment from snapshot+journal and diff against the broker's trade book.

### Tier 3 — build-your-own components (strong OS-project material)
8. **User-space I/O scheduler for broker calls:** priority classes (orders > cancels > order book > quotes), per-class token
   buckets, deadlines/EDF — the ideas behind CFQ/BFQ and `tc` HTB.  Note the non-preemptible-call limitation (priority
   inversion by an in-flight low-priority request) and bound it with timeouts.
9. **Lock-free SPSC ring in C/Rust via `cffi`** with acquire/release atomics and padded cursors; benchmark vs the mailbox.
10. **Priority inversion demo/fix:** the engine can run `SCHED_FIFO` while the websocket thread (normal class) shares
    `TickMailbox._lock`.  CPython locks are not priority-inheriting, so a preempted lock holder can stall the real-time
    thread.  Today the critical section is two dict operations; the principled fix is a lock-free/process-split design (item 1).
11. **`futex` literacy:** `Event`/`Condition` are built on pthread mutex/cond which sit on futexes; `strace -f -e futex`
    shows contention and wake-ups.  Good for explaining *why* the engine sleeps on one Event instead of polling.
12. **`epoll`/`asyncio` ingestion** as an alternative to the thread-per-callback model, and an honest comparison.

## C. How to describe it (claims you can defend)
* "Redesigned the system around a single-writer engine thread with a conflating tick mailbox; the websocket thread no longer
  runs strategy code (feed stall under a 20 ms strategy: 20 ms → <0.1 ms)."
* "Implemented a write-ahead journal with group-commit `fdatasync`, CRC-framed pre-allocated segments, and atomic
  snapshots; recovery replays snapshot + journal tail and reconciles with the broker by client order tag."
* "Verified with real-process SIGKILL fault injection (40 randomized scenarios, two kills each, including crashing during recovery) and
  mutation testing; the harness caught a lost-fill bug in my own first design."
* "Found that the broker SDK defeated its own connection pool (new TLS handshake per call) and fixed it (≈34× per call on loopback)."
* Do **not** claim microsecond-level end-to-end trading latency, power-loss durability, or Windows support — none of those were measured.
