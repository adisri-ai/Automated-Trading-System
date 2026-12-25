# 📈 NIFTY Calendar Spread Trading System & Kernel-Assisted Low-Latency IPC

<div align="center">

![Linux Kernel](https://img.shields.io/badge/Linux%20Kernel-Module%20(.ko)-FCC624?style=for-the-badge&logo=linux&logoColor=black)
![C++17](https://img.shields.io/badge/C++-17%20Lock--Free-00599C?style=for-the-badge&logo=c%2B%2B)
![Python](https://img.shields.io/badge/Python-3.8%20%7C%203.12-blue?style=for-the-badge&logo=python)
![SmartAPI](https://img.shields.io/badge/Broker-Angel%20One-orange?style=for-the-badge)
![Architecture](https://img.shields.io/badge/Architecture-Event--Driven%20%2B%20Zero--Copy%20IPC-purple?style=for-the-badge)
![Persistence](https://img.shields.io/badge/Persistence-WAL%20%2B%20Snapshots-success?style=for-the-badge)

### Automated Options Trading System with a Custom Linux Kernel Shared-Memory Data Plane

*Custom Character Device (`/dev/trading_shm`) • Lock-Free SPMC Ring Buffer • Zero-Copy `mmap` C++→Python Bridge • Event-Driven Single-Writer Engine • WAL & Crash Recovery*

</div>

---

# 📖 Overview

The **NIFTY Calendar Spread Trading System** is an algorithmic trading platform powered by the Angel One SmartAPI, engineered around two tightly integrated layers:

1. **Kernel-Level Low-Latency IPC (`kernel_mod/`, `shm_ipc/`):** A custom Linux kernel character device module (`trading_shm.ko`) that allocates contiguous physical RAM pages in kernel space and maps them zero-copy into user space via `mmap()` / `remap_pfn_range()`. On top sits a cache-line aligned (`alignas(64)`), lock-free C++17 SPMC ring buffer using `std::atomic` acquire/release memory ordering—delivering **30.5 µs median latency** and up to **1.16M ticks/sec** directly into Python with zero serialization.
2. **Fault-Tolerant Trading Runtime (`core/`, `persistence/`, `execution/`, `strategy/`):** A single-writer, event-driven trading engine designed for concurrency correctness, safe order execution under network failures, application-level Write-Ahead Logging (WAL), atomic snapshots, and crash recovery with broker reconciliation.

---

# ⚡ Kernel-Level Low-Latency IPC (`trading_shm`)

## Why a Custom Kernel Module?

Standard inter-process communication (TCP sockets, pipes, Redis, JSON/pickle queues) introduces kernel-to-user copies, context switches, syscall overhead, and unpredictable garbage-collection/serialization stalls.

To eliminate this overhead on the market-data hot path, this project implements a **kernel-assisted zero-copy shared-memory bus**:

```mermaid
flowchart LR
    subgraph Kernel["Linux Kernel Space (trading_shm.ko)"]
        Pages["16 Contiguous Physical Pages<br/>alloc_pages(GFP_KERNEL | __GFP_ZERO, 4)<br/>64 KB RAM"]
        Dev["Character Device<br/>/dev/trading_shm (major=240)"]
        Pages --- Dev
    end

    subgraph Producer["C++17 Producer (Core 0)"]
        PCode["MarketTick (32B)<br/>try_push() + release store"]
    end

    subgraph ConsumerCPP["C++17 Consumer (Core 1)"]
        CCode["try_pop() + acquire load<br/>30.5 µs p50"]
    end

    subgraph ConsumerPY["Python Consumer (Core 1)"]
        PyCode["mmap + struct.unpack_from<br/>790K–1.17M ticks/sec"]
    end

    PCode -->|"remap_pfn_range() / mmap()"| Dev
    Dev -->|"Zero-Copy Read"| CCode
    Dev -->|"Zero-Copy Read"| PyCode
```

## Systems Engineering Highlights

| Technique | Implementation | Engineering Purpose |
|---|---|---|
| **Contiguous Kernel RAM** | `alloc_pages(GFP_KERNEL \| __GFP_ZERO, SHM_ORDER)` (16 × 4 KB = 64 KB) | Guarantees physically contiguous page-aligned backing memory inside the kernel |
| **Zero-Copy User Mapping** | `remap_pfn_range()` in `shm_mmap` file operation | Maps kernel physical page frames directly into user-space virtual address spaces—no `copy_to_user` / `copy_from_user` |
| **Lock-Free SPMC Ring Buffer** | `std::atomic<uint64_t>` with `memory_order_release` (producer) & `memory_order_acquire` (consumer) | Guarantees safe cross-process visibility and ordering without mutexes or OS wakeups |
| **False-Sharing Elimination** | `alignas(64)` on `write_idx`, `read_idx`, and ring buffer array | Isolates producer and consumer indices onto separate 64-byte CPU cache lines to prevent cache-line bouncing |
| **Bitwise Index Wrapping** | `idx & RING_MASK` (`1024 - 1 = 1023`) | Replaces expensive integer modulo (`%`) with a single-cycle bitwise `AND` |
| **Fixed-Size POD Layout** | 32-byte `MarketTick` (`timestamp_ns`, `symbol_id`, `quantity`, `price`, `sequence`) | Eliminates heap pointers (`std::string` / `std::vector`) so structs live directly inside shared RAM and match Python `struct` format `<QIIdQ` byte-for-byte |
| **CPU Core Pinning** | `taskset -c 0` / `taskset -c 1` | Prevents OS scheduler migrations and keeps hot data warm in core caches |

## Memory Layout (`SharedRingBuffer`)

Both C++ (`shm_ipc/ring_buffer.hpp`) and Python (`shm_ipc/shm_reader.py`) share the exact same byte-level contract:

```text
Offset 0   ┌──────────────────────────────────────────────────────────┐
           │ write_idx (uint64, 8B) + 56B cache-line padding          │  alignas(64)
Offset 64  ├──────────────────────────────────────────────────────────┤
           │ read_idx  (uint64, 8B) + 56B cache-line padding          │  alignas(64)
Offset 128 ├──────────────────────────────────────────────────────────┤
           │ buffer[1024] of MarketTick (32B each = 32,768B)          │  <QIIdQ
           │   • uint64 timestamp_ns  (8B)                            │
           │   • uint32 symbol_id     (4B)                            │
           │   • uint32 quantity      (4B)                            │
           │   • double price         (8B)                            │
           │   • uint64 sequence      (8B)                            │
Offset 32896 └────────────────────────────────────────────────────────┘  (fits in 64 KB)
```

---

# 📊 Verified Benchmarks

* **Environment:** WSL2 (`6.6.87.2-microsoft-standard-WSL2`), 8 CPU cores, `g++ 9.4.0` (`-O3 -std=c++17`), `Python 3.8.10`
* **Workload:** 1,000,000 consecutive 32-byte `MarketTick` messages, zero drops
* **Kernel Module Verified:** `trading_shm 12288 0` → `crw------- 1 root root 240, 0 /dev/trading_shm`

| Pipeline | Core Pinning | p50 Latency | p99 Latency | p99.9 Latency | Throughput |
|---|---|---:|---:|---:|---:|
| C++ → POSIX `/dev/shm` → C++ | Unpinned | 59.9 µs (`59,949 ns`) | 128.2 µs (`128,247 ns`) | 187.0 µs (`186,979 ns`) | — |
| C++ → POSIX `/dev/shm` → C++ | `taskset -c 0,1` | 69.7 µs (`69,698 ns`) | 135.3 µs (`135,293 ns`) | 670.2 µs (`670,227 ns`) | — |
| C++ → `/dev/trading_shm` (kmod) → C++ | Unpinned | 52.0 µs (`51,999 ns`) | 111.8 µs (`111,849 ns`) | 245.1 µs (`245,070 ns`) | — |
| **C++ → `/dev/trading_shm` (kmod) → C++** | **`taskset -c 0,1`** | **30.5 µs (`30,503 ns`)** | **113.0 µs (`113,021 ns`)** | **645.8 µs (`645,775 ns`)** | — |
| **C++ → `/dev/trading_shm` (kmod) → Python** | **`taskset -c 0,1`** | — | — | — | **790K – 1.17M ticks/sec*** |

*\*Sustained `790,375 ticks/sec` (`1.265 s`) in the sequential suite; peaked at `1,165,883 ticks/sec` (`0.858 s`) in standalone runs.*

### Key Takeaways (Plain-English & Engineering Context)
* **30.5 µs median latency** is roughly **10,000× faster than a human blink** (~300 ms).
* **Custom kernel module outperformed POSIX `/dev/shm`** on both `p50` (30.5 µs vs. 69.7 µs pinned) and `p99` (113.0 µs vs. 135.3 µs pinned).
* **Tail-latency analysis (`p99.9`):** On WSL2, CPU 0 handles elevated Hyper-V timer/interrupt traffic, causing occasional `p99.9` spikes when pinned to core 0. On bare-metal Linux (`isolcpus`, `PREEMPT_RT`, disabled hyperthreading, `rdtsc`), this same lock-free architecture typically operates in the **sub-microsecond range**.

### One-Command Reproducible Demo (`demo.sh`)
```bash
chmod +x demo.sh
./demo.sh
```
`demo.sh` automatically restores the WSL2 kernel build symlink (if cleared on reboot), builds and loads `trading_shm.ko`, compiles the C++17 producer/consumer with `-O3`, runs both the C++→C++ and C++→Python benchmarks with CPU pinning, and prints kernel logs from `dmesg`.

---

# 🏗️ High-Level Trading System Architecture

The application layer follows an event-driven architecture that separates market-data ingestion, strategy execution, order management, broker communication, and durable persistence.

```mermaid
flowchart TB
    subgraph External["External Systems"]
        WS["Angel One WebSocket"]
        Broker["Angel One SmartAPI"]
    end

    subgraph Ingestion["Market Data Ingestion"]
        Supervisor["WebSocket Supervisor"]
        Mailbox["TickMailbox<br/>Latest-value Conflation"]
        KMod["/dev/trading_shm<br/>Kernel SPMC Ring Buffer (C++ / Python)"]
    end

    subgraph Execution["Trading Runtime"]
        Engine["Engine Thread<br/>Single Writer"]
        Strategy["Calendar Spread Strategy"]
        Greeks["Greeks & PnL Engines"]
        Selector["Delta / Option Selector"]
        OM["Order Manager"]
        Tracker["Order Tracker"]
        Gateway["Broker Gateway<br/>Rate Limiting & Retry Policy"]
    end

    subgraph Persistence["Durable Persistence"]
        WAL["Segmented Write-Ahead Journal"]
        Snapshot["Atomic Snapshot Repository"]
    end

    Recovery["Startup Recovery<br/>Snapshot + WAL Replay + Broker Reconciliation"]
    Dashboard["Streamlit Dashboard"]

    WS --> Supervisor --> Mailbox --> Engine
    KMod -.->|"High-Throughput Feed Bridge"| Engine
    Engine --> Strategy
    Strategy --> Greeks
    Strategy --> Selector
    Strategy --> OM
    OM --> WAL
    OM --> Gateway
    Gateway <--> Broker
    Broker --> Tracker
    Tracker --> Engine
    Engine --> Snapshot
    WAL --> Recovery
    Snapshot --> Recovery
    Broker --> Recovery
    Recovery --> Engine
    Dashboard <--> Execution
```

## Architectural Components

| Component | Responsibility |
|---|---|
| `trading_shm.ko` | Custom Linux kernel module exposing 64 KB contiguous RAM via `/dev/trading_shm` |
| `ring_buffer.hpp` / `shm_reader.py` | Lock-free `alignas(64)` SPMC ring buffer (C++17 producer/consumer & Python `mmap` reader) |
| WebSocket Supervisor | Manages feed connection, reconnection, resubscription, and stale-feed detection |
| TickMailbox | Buffers the latest market update per instrument using tick conflation |
| Engine | Central execution loop and single owner of strategy-state mutations |
| Strategy Engine | Evaluates trading conditions and coordinates calendar spread operations |
| Greeks Engine | Calculates and provides option Greeks |
| Delta Selector | Selects appropriate option strikes based on delta |
| Order Manager | Manages order submission, lifecycle, tracking, and execution outcomes |
| Broker Gateway | Handles broker communication, API rate limits, and retry policies |
| Write-Ahead Journal | Records recoverable order and execution events |
| Snapshot Repository | Persists strategy and order state using atomic snapshots |
| Recovery Manager | Restores application state and reconciles outstanding orders |
| Runtime Manager | Coordinates component startup, shutdown, and resource cleanup |

---

# 🧵 Concurrency & Fault-Tolerance Architecture

## 1. Single-Writer Execution Model
Only the engine thread is allowed to mutate strategy state. Network callbacks, order tracking, and dashboard controls communicate via dedicated event channels (`TickMailbox` and control inbox), eliminating race conditions and lock contention.

## 2. Tick Conflation & Deadlock-Safe `pump()`
* **Latest-value conflation (`TickMailbox`):** Bounds memory by subscribed instrument count instead of tick arrival rate (`O(1)` average publish time).
* **`Engine.pump()`:** While waiting for a broker order outcome, the engine continues draining control events so completion callbacks never deadlock the single-writer loop.
* **Controlled failure halt:** Halts further strategy evaluation after five consecutive exceptions while keeping control channels alive.

## 3. Order Lifecycle & Write-Ahead Logging (WAL)
```mermaid
stateDiagram-v2
    [*] --> INTENT
    INTENT --> ACKED
    INTENT --> UNKNOWN
    INTENT --> REJECTED
    UNKNOWN --> ACKED
    UNKNOWN --> PARTIAL
    UNKNOWN --> FILLED
    ACKED --> PARTIAL
    ACKED --> FILLED
    ACKED --> CANCELLED
    PARTIAL --> FILLED
    PARTIAL --> CANCELLED
    PARTIAL --> EXPIRED
```
* **Append-only segmented WAL (`persistence/journal.py`):** CRC-protected records, preallocated segments, explicit `fdatasync()` durability boundaries, group commit, and torn-tail recovery.
* **Atomic snapshots:** Write temp file → flush → retain previous valid snapshot → atomic rename → directory sync.
* **Crash recovery:** Load latest valid snapshot → replay WAL entries after snapshot sequence → reconcile ambiguous/in-flight orders with Angel One SmartAPI → resume or enter safe halt.

---

# 🛠️ Technology Stack

| Layer | Technologies |
|---|---|
| **Kernel & Systems** | Linux Kernel Module (C, Kbuild, `alloc_pages`, `remap_pfn_range`, `chrdev`), WSL2 (`6.6.87.2`) |
| **Low-Latency IPC** | C++17 (`-O3`), `std::atomic` acquire/release, `alignas(64)`, `mmap`, `taskset` |
| **Trading Application** | Python 3.8 / 3.12, `mmap` + `struct`, Streamlit, Angel One SmartAPI, Pandas, pytz |
| **Durability & Persistence** | Segmented WAL, CRC checks, `fsync`/`fdatasync`, Atomic Snapshots |
| **Testing & Packaging** | `pytest`, Custom C++ & Python Benchmarks, Docker, `demo.sh` |

---

# 📂 Project Structure

```text
Automated-Trading-System/
│
├── kernel_mod/
│   ├── trading_shm.c          # Linux kernel character device (64 KB contiguous RAM)
│   ├── Makefile               # Kbuild configuration
│   └── trading_shm.ko         # Compiled kernel module (generated)
│
├── shm_ipc/
│   ├── ring_buffer.hpp        # Cache-line aligned lock-free SPMC ring buffer (C++17)
│   ├── producer.cpp           # POSIX /dev/shm producer benchmark
│   ├── consumer.cpp           # POSIX /dev/shm consumer benchmark
│   ├── producer_kmod.cpp      # /dev/trading_shm kernel-backed producer
│   ├── consumer_kmod.cpp      # /dev/trading_shm kernel-backed consumer
│   ├── shm_reader.py          # Zero-copy Python mmap + struct consumer
│   └── benchmarks.txt         # Recorded benchmark suite output
│
├── core/                      # Engine, concurrency, order state, recovery, runtime
├── broker/                    # Angel One SmartAPI gateway & websocket utilities
├── execution/                 # Order, holdings, expiry, and fund managers
├── market/                    # WebSocket supervisor & Greeks engine
├── strategy/                  # NIFTY calendar spread strategy & delta selectors
├── persistence/               # WAL journal, atomic snapshots, fsutil
├── docs/                      # DESIGN.md & OS_CONCEPTS.md
├── tests/                     # Unit, property, integration & recovery tests
├── demo.sh                    # One-command build, load & benchmark script
└── README.md
```

---

# 🚀 Quick Start

### A. Kernel IPC & Benchmarks (Linux / WSL2)
```bash
git clone https://github.com/adisri-ai/Automated-Trading-System.git
cd Automated-Trading-System
chmod +x demo.sh
./demo.sh
```

### B. Trading Application (Streamlit UI)
```bash
python -m venv .venv
source .venv/bin/activate      # Windows: .venv\Scripts\Activate.ps1
pip install -r requirements.txt
streamlit run app.py
```

---

# 📷 Dashboard & Architecture Diagrams

| Trading Dashboard | Configuration |
| :---: | :---: |
| ![Trading Dashboard](https://github.com/adisri-ai/Automated-Trading-System/blob/main/utils/Trading_Dashboard.png) | ![Configuration](https://github.com/adisri-ai/Automated-Trading-System/blob/main/utils/Configuration.png) |

| Current Positions | Strategy Documentation |
| :---: | :---: |
| ![Current Positions](https://github.com/adisri-ai/Automated-Trading-System/blob/main/utils/Current_Positions.png) | ![Strategy Documentation](https://github.com/adisri-ai/Automated-Trading-System/blob/main/utils/Strategy_Documentation.png) |

![UML Diagram](https://github.com/adisri-ai/Automated-Trading-System/blob/main/UML_Diagram.png)

---

# ⚠️ Disclaimer

This software is intended solely for educational, research, and controlled testing purposes. Algorithmic options trading involves significant financial risk. Always test thoroughly in paper trading or a controlled environment before deploying with real capital.

---

# 👨‍💻 Author

**Aditya Shrivastava** — GitHub: [a_code_sri](https://github.com/a_code_sri)

<div align="center">

**Engineered from kernel space up: zero-copy IPC, lock-free concurrency, and crash-recoverable execution.**

</div>