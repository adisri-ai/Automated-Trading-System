"""
Optional OS-level latency tuning.  Every knob is best-effort, opt-in, and reports what it achieved -
the process must still run unprivileged (Windows dev box, locked-down container).

Enable with environment variable  TS_RT=1  (see docs/OS_CONCEPTS.md for the why and the Docker flags).
"""
import ctypes
import gc
import logging
import os
import sys
from typing import Dict, Iterable, Optional

log = logging.getLogger("TRADING_SYSTEM.rt")


def tune_gc() -> bool:
    """Collect once, then freeze survivors into the permanent generation and make future collections rare.

    CPython's cyclic GC is stop-the-world for the generation being scanned; a gen-2 pass over a
    pandas-heavy heap is a multi-millisecond pause landing at a random moment on the tick path.
    gc.freeze() takes the long-lived startup objects (master contract, modules) out of the scan set."""
    try:
        gc.collect()
        gc.freeze()
        gc.set_threshold(100_000, 50, 100)
        return True
    except Exception:
        return False


def pin_current_thread(cpus: Iterable[int]) -> bool:
    """Linux: pid 0 == the *calling thread* (threads are tasks).  Keeps the thread hot in one core's L1/L2
    and stops the scheduler migrating it (a migration costs a cold cache + a wakeup IPI)."""
    if not hasattr(os, "sched_setaffinity"):
        return False
    try:
        os.sched_setaffinity(0, set(cpus))
        return True
    except OSError as e:
        log.warning("sched_setaffinity failed: %s", e)
        return False


def set_realtime(priority: int = 10) -> bool:
    """SCHED_FIFO for the calling thread: it runs until it blocks, preempting all normal (CFS) tasks.
    Needs CAP_SYS_NICE.  Only safe because the engine thread blocks on an Event when idle."""
    if not hasattr(os, "sched_setscheduler"):
        return False
    try:
        os.sched_setscheduler(0, os.SCHED_FIFO, os.sched_param(priority))
        return True
    except (OSError, PermissionError) as e:
        log.warning("SCHED_FIFO unavailable (%s) - continuing with default scheduler", e)
        return False


def lock_memory() -> bool:
    """mlockall(MCL_CURRENT|MCL_FUTURE): pin every page in RAM so a page fault never means a disk read
    (swap or file-backed eviction) in the middle of a tick.  Needs RLIMIT_MEMLOCK / CAP_IPC_LOCK."""
    if not sys.platform.startswith("linux"):
        return False
    try:
        libc = ctypes.CDLL("libc.so.6", use_errno=True)
        MCL_CURRENT, MCL_FUTURE = 1, 2
        if libc.mlockall(MCL_CURRENT | MCL_FUTURE) == 0:
            return True
        log.warning("mlockall failed errno=%d", ctypes.get_errno())
    except Exception as e:
        log.warning("mlockall unavailable: %s", e)
    return False


def apply_process_tuning() -> Dict[str, bool]:
    """Process-wide knobs; call once after startup allocations (before the session begins)."""
    if os.environ.get("TS_RT", "0") != "1":
        return {}
    result = {"gc": tune_gc(), "mlockall": lock_memory()}
    log.info("rt tuning (process): %s", result)
    return result


def apply_thread_tuning(name: str) -> Dict[str, bool]:
    """Per-thread knobs; call from inside the thread. Env: TS_CPU_<NAME>=3  TS_RT_PRIO=10"""
    if os.environ.get("TS_RT", "0") != "1":
        return {}
    res = {}
    cpu = os.environ.get(f"TS_CPU_{name.upper()}")
    if cpu:
        res["affinity"] = pin_current_thread(int(c) for c in cpu.split(","))
    prio = os.environ.get("TS_RT_PRIO")
    if prio and name.upper() == "ENGINE":
        res["sched_fifo"] = set_realtime(int(prio))
    log.info("rt tuning (%s thread): %s", name, res)
    return res
