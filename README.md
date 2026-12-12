# 📈 NIFTY Calendar Spread Trading System

<div align="center">

![Python](https://img.shields.io/badge/Python-3.12-blue?style=for-the-badge&logo=python)
![Streamlit](https://img.shields.io/badge/Streamlit-UI-red?style=for-the-badge&logo=streamlit)
![Docker](https://img.shields.io/badge/Docker-Ready-blue?style=for-the-badge&logo=docker)
![SmartAPI](https://img.shields.io/badge/Broker-Angel%20One-orange?style=for-the-badge)
![Architecture](https://img.shields.io/badge/Architecture-Event--Driven-purple?style=for-the-badge)
![Persistence](https://img.shields.io/badge/Persistence-WAL%20%2B%20Snapshots-success?style=for-the-badge)

### An Automated Options Calendar Spread Trading System powered by Angel One SmartAPI

*Real-time Market Data • Event-Driven Execution • Greeks-Based Adjustments • Crash Recovery • Low-Latency Concurrency*

</div>

---

# 📖 Overview

The **NIFTY Calendar Spread Trading System** is an automated algorithmic trading application implementing a NIFTY options calendar spread strategy using the Angel One SmartAPI.

The application continuously monitors the options market, evaluates positions using option Greeks and Profit & Loss, performs delta-based adjustments, manages monthly rollovers, and tracks order execution through broker updates.

Beyond strategy automation, the project focuses on the engineering challenges of building a reliable real-time trading system:

- Concurrent market-data ingestion without blocking strategy execution.
- Deterministic strategy-state management through a single-writer execution model.
- Safe order submission under network failures and ambiguous broker responses.
- Application-level Write-Ahead Logging (WAL) and atomic snapshots.
- Crash recovery through journal replay and broker reconciliation.
- Bounded resource consumption and API request rate control.
- WebSocket reconnection, stale-feed detection, and graceful shutdown.

The system uses a Streamlit dashboard for configuration and monitoring, while its redesigned execution architecture emphasizes concurrency correctness, fault tolerance, and predictable performance.

---

# 🏗️ High-Level System Architecture

The system follows an event-driven architecture that separates market-data ingestion, strategy execution, order management, broker communication, and durable persistence.

```mermaid
flowchart TB
    subgraph External["External Systems"]
        WS["Angel One WebSocket"]
        Broker["Angel One SmartAPI"]
    end

    subgraph Ingestion["Market Data Ingestion"]
        Supervisor["WebSocket Supervisor"]
        Mailbox["TickMailbox<br/>Latest-value Conflation"]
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

# ✨ Features

## 📊 Trading Strategy

- Calendar Spread Strategy.
- Buy Next Month Call Option.
- Sell Current Month Call Option.
- Automatic Delta-Based Adjustments.
- Automatic Monthly Rollovers.
- Automatic Expiry Handling.
- Live PnL Monitoring.
- Continuous Risk Monitoring.
- Dynamic Option Selection.

## ⚡ Real-Time Trading

- Live WebSocket Price Feed.
- Live Option Greeks.
- Dynamic Option Chain.
- Automatic Position Tracking.
- Broker Position Restoration.
- Recovery after Unexpected Shutdown.
- Sequential Order Execution.
- Smart Order Monitoring.
- WebSocket Reconnection and Resubscription.

## 🛡️ Risk Management

- Balance Verification before trades.
- Pending Order Protection.
- Duplicate Order Prevention.
- Ambiguous Order Outcome Reconciliation.
- Timeout Handling.
- Order Rejection Detection.
- Market Session Validation.
- Conservative Handling of Unknown Order States.
- Automatic Trading Halt on Critical Runtime Failures.

## 💾 Fault-Tolerant Persistence

- Application-Level Write-Ahead Logging.
- Append-Only Segmented Journal.
- CRC-Protected Journal Records.
- Group Commit and Explicit Durability Boundaries.
- Atomic Snapshot Generation.
- Previous Snapshot Fallback.
- Snapshot and WAL-Based Recovery.
- Broker Order Reconciliation.
- Graceful Shutdown with Final Durable Snapshot.

---

# 🧵 Concurrency Architecture

One of the central engineering challenges in real-time trading systems is processing a high volume of market updates without allowing slow operations to block the market-data pipeline.

The redesigned architecture uses a **single-writer event-driven engine** with asynchronous market-data ingestion.

## 1. Single-Writer Execution Model

Only the engine thread is allowed to mutate strategy state.

The WebSocket thread, order tracker, and external control interfaces communicate with the engine through dedicated event channels.

```mermaid
flowchart LR
    WS["WebSocket Thread"] -->|"Publish Tick"| MB["TickMailbox"]
    Tracker["Order Tracker"] -->|"Post Callback"| Inbox["Control Inbox"]
    UI["Dashboard"] -->|"Commands"| Inbox
    MB --> Engine["Engine Thread"]
    Inbox --> Engine
    Engine --> Strategy["Strategy State"]
```

**Benefits:**

- Eliminates concurrent strategy-state mutations.
- Reduces lock contention.
- Provides deterministic event processing.
- Separates network callbacks from strategy computation.
- Simplifies debugging and recovery.

## 2. Tick Conflation and Bounded Buffering

The `TickMailbox` implements latest-value conflation for each subscribed instrument.

Instead of accumulating every incoming tick, it retains only the latest pending update for each token.

For example:

```text
Incoming ticks:

Token A -> 100.00
Token A -> 100.10
Token A -> 100.20
Token A -> 100.30

Engine receives:

Token A -> 100.30
```

This is particularly useful when market-data arrival rates temporarily exceed strategy-processing throughput.

**Engineering benefits:**

- O(1) average-time publication.
- Memory usage bounded by the number of subscribed tokens.
- Reduced processing of stale market updates.
- Lower queueing delay during traffic bursts.

The trade-off is intentional: intermediate ticks may be discarded. The mailbox is designed for latest-price-driven strategy evaluation, not lossless tick recording.

## 3. Deadlock-Safe Event Processing

A conventional blocking wait inside strategy evaluation can deadlock when the event required to complete the wait must itself be processed by the blocked engine thread.

The engine introduces a `pump()` mechanism.

While waiting for an order outcome, the engine continues processing pending control events rather than blocking completely.

```text
Strategy submits order
        |
        v
Order Manager waits for completion
        |
        v
Tracker receives broker update
        |
        v
Completion callback enters Engine inbox
        |
        v
Engine.pump() processes callback
        |
        v
Order completion condition becomes true
```

This preserves the single-writer model without requiring another strategy-execution thread.

## 4. Controlled Failure Handling

The engine monitors consecutive exceptions during strategy evaluation.

After five consecutive failures, it halts further strategy evaluation and prevents new trading activity.

The runtime remains available to process control events and outstanding order outcomes.

This avoids blindly continuing strategy execution when its internal state may no longer be trustworthy.

---

# 📦 Order Execution Architecture

Order execution is implemented as a stateful workflow rather than a simple broker API call.

## Order Lifecycle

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

The order state machine provides:

- Explicit order-state transitions.
- Protection against duplicate terminal updates.
- Monotonic fill-quantity tracking.
- Centralized state-transition validation.
- Consistent live execution and journal replay.

## Durable Order Submission

The order manager follows a write-ahead approach:

1. Generate a unique client-side order identifier.
2. Append an `ORDER_INTENT` event to the journal.
3. Synchronize the intent to durable storage.
4. Submit the order to the broker.
5. Track the broker acknowledgement and subsequent status updates.
6. Deliver terminal outcomes to the strategy.
7. Persist checkpoints of the resulting application state.

```mermaid
sequenceDiagram
    participant S as Strategy
    participant OM as Order Manager
    participant WAL as Journal
    participant B as Broker
    participant T as Tracker
    participant E as Engine

    S->>OM: Submit Order
    OM->>WAL: Append ORDER_INTENT
    OM->>WAL: Sync Intent
    OM->>B: Place Order
    B-->>OM: Acknowledgement / Timeout
    T->>B: Poll Order Status
    B-->>T: Order Update
    T->>E: Post Completion Event
    E->>S: Deliver Outcome
    OM->>WAL: Record Audit Event
```

A network timeout does not necessarily mean the broker rejected the order. The system therefore reconciles ambiguous outcomes using broker order information rather than blindly resubmitting a potentially accepted order.

---

# 💾 Persistence and Crash Recovery

The redesigned persistence architecture combines **Write-Ahead Logging (WAL)** and **atomic snapshots**.

These mechanisms have different responsibilities:

| Mechanism | Responsibility |
|---|---|
| WAL | Records ordered execution events needed for recovery |
| Snapshot | Stores a checkpoint of strategy and order state |
| TxtRepository | Coordinates serialization and snapshot persistence |
| File System Utilities | Provide synchronization, atomic filesystem operations, and process locking |
| Broker Reconciliation | Resolves the actual status of orders submitted to the external broker |

## 1. Write-Ahead Logging

The application implements an application-level WAL through `persistence/journal.py`.

Journal records include:

- Sequence number.
- Timestamp.
- Event type.
- Event payload.
- Record integrity information.

Example events:

```text
ORDER_INTENT
ORDER_ACKED
ORDER_STATUS
ORDER_CANCEL_REQ
AUDIT_APPLIED
SESSION_START
SESSION_END
```

The journal uses:

- Append-only segmented files.
- CRC-protected records.
- Preallocated journal segments.
- Explicit `fdatasync()` durability boundaries.
- Group commit to reduce synchronization overhead.
- Torn-tail detection and recovery.

Example journal files:

```text
wal-0000000000000001.log
wal-0000000000000002.log
wal-0000000000000003.log
```

Critical order events are synchronized before the corresponding external side effect or strategy-state delivery.

## 2. Atomic Snapshots

The snapshot mechanism uses a crash-safe file replacement protocol.

```text
Serialize Application State
          |
          v
Write Temporary Snapshot
          |
          v
Flush File Contents
          |
          v
Preserve Previous Snapshot
          |
          v
Atomic Rename
          |
          v
Synchronize Directory
```

The snapshot contains a consistent checkpoint of strategy and order state, along with the corresponding journal sequence.

The previous valid snapshot is retained as a fallback when the newest snapshot cannot be validated.

## 3. Crash Recovery

On restart, the recovery manager performs the following operations:

```mermaid
flowchart TD
    A["Application Startup"] --> B["Load Latest Valid Snapshot"]
    B --> C["Restore Strategy and Order State"]
    C --> D["Replay WAL After Snapshot Sequence"]
    D --> E["Reconcile Orders with Broker"]
    E --> F{"State Consistent?"}
    F -->|Yes| G["Deliver Undelivered Outcomes"]
    F -->|No| H["Enter Safe Halt State"]
    G --> I["Start Trading Runtime"]
```

This design addresses failures such as:

- Process termination during order submission.
- Broker acknowledgement received but not persisted.
- Partial fills occurring while the application is offline.
- Crash during snapshot generation.
- Incomplete final journal records.
- Strategy-state updates interrupted by a process failure.

## 4. Consistent Order Application

The strategy's processing of an order outcome and the corresponding applied-state flag must be restored consistently.

The design couples the applied-state flag to the strategy/order snapshot. An audit event does not independently mark an old snapshot's order as applied during replay.

This prevents a recovered strategy from incorrectly believing it has already processed a fill that is absent from its restored state.

---

# 🌐 WebSocket Resilience

The WebSocket manager separates market-data connectivity from strategy execution.

Its resilience mechanisms include:

- Dedicated connection supervision.
- Exponential reconnect backoff with jitter.
- Automatic resubscription.
- Protected subscription state.
- Stale-feed watchdog.
- Non-blocking connection lifecycle.
- Isolation of callback failures from the main trading runtime.

This allows the application to recover from temporary feed interruptions without coupling reconnection logic to strategy execution.

---

# ⚡ Performance Engineering

The project focuses on reducing unnecessary work in latency-sensitive paths.

| Optimization | Engineering benefit |
|---|---|
| Tick conflation | Bounds pending market-data memory |
| Single-writer engine | Reduces synchronization complexity |
| Batched price updates | Avoids repeated strategy evaluation on stale intermediate values |
| Token-indexed market data | Efficient instrument lookup |
| Integer paise arithmetic | Avoids floating-point price-rounding errors |
| Reusable HTTP connections | Reduces connection-establishment overhead |
| Token-bucket rate limiting | Controls broker API traffic |
| Group commit | Amortizes disk synchronization overhead |
| Preallocated WAL segments | Reduces journal allocation overhead |
| Asynchronous snapshots | Moves checkpoint I/O away from critical execution paths |
| Fixed-size latency statistics | Prevents unbounded metrics memory growth |
| Asynchronous logging | Reduces blocking diagnostic I/O |

Performance measurements should be reproduced on the target machine and under representative market workloads. Actual latency depends on broker response times, network conditions, operating system, and hardware.

---

# 📈 Scalability and System Design

The architecture is designed to scale workload handling while preserving predictable state transitions and bounded resource consumption.

## 1. Intra-Process Scalability

| Bottleneck | Design decision | Scaling characteristic |
|---|---|---|
| High-frequency market ticks | Latest-value conflation | Memory scales with subscribed instruments rather than incoming tick count |
| Slow strategy processing | Decoupled WebSocket callbacks | Market-data ingestion is isolated from strategy latency |
| Concurrent strategy updates | Single-writer engine | Prevents competing mutations of strategy state |
| Large number of active orders | Centralized order tracker | Avoids creating one polling thread per order |
| Broker API limits | Endpoint-specific token buckets | Controls request bursts |
| Snapshot backlog | Background snapshot writer and conflation | Prevents an unbounded snapshot queue |
| Journal growth | Segmented WAL and checkpoint-based pruning | Supports controlled persistence retention |

## 2. Why Single-Writer Instead of Parallel Strategy Execution?

Parallel strategy evaluation may increase computational throughput, but it can introduce race conditions when multiple workers simultaneously inspect or mutate:

- Current positions.
- Available funds.
- Pending orders.
- Risk limits.
- Strategy state.

The single-writer model deliberately prioritizes deterministic execution and correctness.

If computation becomes the bottleneck, independent calculations can be parallelized while preserving one authoritative owner of strategy state.

## 3. Future Process-Level Scaling

For workloads where Python's GIL or thread contention becomes a measurable bottleneck, the architecture can evolve toward process isolation.

```mermaid
flowchart LR
    subgraph P1["Feed Process"]
        WS["WebSocket"]
        Ring["Shared-Memory SPSC Ring"]
        WS --> Ring
    end

    subgraph P2["Strategy Process"]
        Engine["Strategy Engine"]
        Ring --> Engine
    end

    subgraph P3["Execution Services"]
        OM["Order Management"]
        Broker["Broker Gateway"]
        Engine --> OM --> Broker
    end

    Engine --> WAL["Durable Journal"]
```

Potential extensions:

- Shared-memory single-producer/single-consumer ring buffers.
- Dedicated market-data ingestion process.
- Isolated strategy execution workers.
- Separate broker communication service.
- Native C/Rust components for latency-sensitive operations.

These are future architectural directions, not claims that the current application already runs as a distributed multi-process execution platform.

## 4. Future Multi-Account Architecture

A multi-account deployment can introduce account-scoped execution workers.

Each account should have independently managed:

- Broker sessions.
- Strategy state.
- Order managers.
- Risk limits.
- WAL and snapshots.
- Recovery procedures.
- API rate-limit budgets.

A central control plane can coordinate monitoring and lifecycle management, while account-specific workers own execution state.

Distributed ownership, fencing, and durable idempotency would be required before allowing multiple active workers to manage the same broker account.

---

# 🛠️ Technology Stack

| Component | Technology |
|---|---|
| Programming Language | Python 3.12 |
| User Interface | Streamlit |
| Broker API | Angel One SmartAPI |
| Market Data | SmartAPI WebSocket |
| Data Processing | Pandas |
| Time Handling | pytz |
| Concurrency | Python threading, Events, Locks |
| Persistence | Application-level WAL, Atomic Snapshots |
| Filesystem Durability | fsync, fdatasync, atomic rename |
| Deployment | Docker |
| Testing | pytest |
| Performance Testing | Custom Python Benchmarks |

---

# 📂 Project Structure

```text
TradingSystem/
│
├── broker/
│   └── smartapi_utils/
│       ├── gateway.py
│       ├── order_manager.py
│       ├── websocket_manager.py
│       └── ...
│
├── core/
│   ├── engine.py
│   ├── concurrency.py
│   ├── order_state.py
│   ├── recovery.py
│   ├── runtime_manager.py
│   └── rt.py
│
├── execution/
│   ├── order_manager.py
│   ├── holdings_manager.py
│   ├── expiry_manager.py
│   └── fund_manager.py
│
├── market/
│   ├── websocket_manager.py
│   └── greeks_engine.py
│
├── strategy/
│   ├── nifty_calendar_strategy.py
│   ├── selectors/
│   └── engines/
│
├── persistence/
│   ├── journal.py
│   ├── snapshot.py
│   ├── txt_repository.py
│   └── fsutil.py
│
├── utils/
│
├── docs/
│   ├── DESIGN.md
│   └── OS_CONCEPTS.md
│
├── tests/
│
├── benchmarks/
│   └── bench_hot_path.py
│
├── app.py
├── requirements.txt
├── Dockerfile
└── README.md
```

---

# 🚀 Installation

### 1. Clone the Repository

```bash
git clone https://github.com/adisri-ai/Automated-Trading-System.git
cd Automated-Trading-System
```

### 2. Create a Virtual Environment

```bash
python -m venv .venv
```

**Windows:**

```powershell
.venv\Scripts\Activate.ps1
```

**Linux / macOS:**

```bash
source .venv/bin/activate
```

### 3. Install Dependencies

```bash
pip install -r requirements.txt
```

### 4. Configure Broker Credentials

Configure the required Angel One SmartAPI credentials using the deployment's secure configuration mechanism.

Never commit API keys, PINs, TOTP secrets, JWT tokens, or other sensitive credentials.

### 5. Run the Streamlit Application

```bash
streamlit run app.py
```

> **Runtime integration note:** The redesigned engine, journal, and recovery components must be connected through the application startup path before the complete architecture described in this README is active. Verify the runtime wiring and test recovery in a controlled environment before enabling live execution.

---

# 🐳 Docker Deployment

Build the image:

```bash
docker build -t nifty-calendar .
```

Run the container:

```bash
docker run -p 8501:8501 nifty-calendar
```

Open:

```text
http://localhost:8501
```

For persistent trading state, mount a durable volume for the WAL, snapshots, and other runtime files. Ensure the container has appropriate filesystem permissions and that the storage implementation supports the durability assumptions of the persistence layer.

Docker deployment and filesystem durability should be validated on the actual target environment before live trading.

---

# 📈 Strategy Logic

## Initial Position

The strategy establishes a calendar spread:

- Buy Next Month Call Option.
- Sell Current Month Call Option.

## Continuous Monitoring

Incoming market data is used to evaluate:

- Option Delta.
- Option Greeks.
- Position PnL.
- Current market conditions.
- Strategy risk thresholds.

## Sell Adjustment

An adjustment is triggered when the configured conditions are met, such as:

- Delta reaching or exceeding the configured threshold (e.g. 0.65).
- PnL threshold being reached.

The strategy:

1. Squares off the existing short option.
2. Selects a more appropriate strike.
3. Submits a replacement short position.
4. Tracks execution and updates strategy state.

## Monthly Rollover

Before expiry, the strategy:

- Closes existing positions according to its rollover logic.
- Selects the next calendar spread.
- Opens the new positions.
- Persists the updated strategy state.

---

# 🔄 Trading Workflow

```mermaid
flowchart TD
    A["Start System"] --> B["Login to SmartAPI"]
    B --> C["Recover Snapshot and WAL"]
    C --> D["Reconcile Broker Orders and Positions"]
    D --> E["Initialize Trading Strategy"]
    E --> F["Start Engine and WebSocket"]
    F --> G["Receive and Process Market Data"]
    G --> H["Evaluate Greeks and PnL"]
    H --> I{"Adjustment Required?"}
    I -->|Yes| J["Submit and Track Orders"]
    I -->|No| G
    J --> G
    G --> K["Session End / Shutdown"]
    K --> L["Stop New Order Admission"]
    L --> M["Stop Market Data and Drain Events"]
    M --> N["Write Final Snapshot and SESSION_END"]
    N --> O["Close Broker Session"]
```

---

# 🧪 Testing and Benchmarking

The repository includes tests and benchmark assets for validating concurrency, order state transitions, persistence, and recovery.

### Run Tests

```bash
pip install pytest
python -m pytest tests
```

### Run the Hot-Path Benchmark

```bash
python benchmarks/bench_hot_path.py
```

### Areas Covered

- Tick mailbox and conflation behavior.
- Order state machine invariants.
- Concurrent order processing.
- Journal append and replay.
- Torn-tail recovery.
- Snapshot integrity and fallback.
- Duplicate-order prevention.
- Crash-recovery scenarios.
- Runtime shutdown behavior.

The project design notes report 46 unit/property/integration tests and randomized end-to-end crash-recovery scenarios. These results should be reproduced against the exact branch and deployment environment before being treated as release verification.

A process-kill test validates process-crash recovery; it does not, by itself, establish power-loss durability or prove behavior under every storage-device failure.

---

# 📷 Dashboard

### Trading Dashboard

![Trading Dashboard](https://github.com/adisri-ai/Automated-Trading-System/blob/main/utils/Trading_Dashboard.png)

### Configuration

![Configuration](https://github.com/adisri-ai/Automated-Trading-System/blob/main/utils/Configuration.png)

### Current Positions

![Current Positions](https://github.com/adisri-ai/Automated-Trading-System/blob/main/utils/Current_Positions.png)

### Strategy Documentation

![Strategy Documentation](https://github.com/adisri-ai/Automated-Trading-System/blob/main/utils/Strategy_Documentation.png)

---

# 🏗️ UML Diagram

![UML Diagram](https://github.com/adisri-ai/Automated-Trading-System/blob/main/UML_Diagram.png)

---

# 🔭 Future Engineering Roadmap

- Complete integration of the redesigned engine and persistence architecture with the application entry point.
- Multi-account execution isolation.
- Process-level market-data ingestion.
- Shared-memory communication for high-throughput market data.
- Distributed ownership and fencing for multi-instance deployments.
- Production metrics, dashboards, and alerting.
- More extensive broker failure and power-loss testing.
- Automated recovery verification and operational health checks.

---

# ⚠️ Disclaimer

This software is intended solely for educational, research, and controlled testing purposes.

Algorithmic options trading involves significant financial risk. Network failures, partial fills, broker-side delays, and unexpected market conditions can result in losses or unintended positions.

The author assumes no responsibility for financial losses resulting from the use or misuse of this project.

Always test thoroughly in paper trading or a controlled environment before deploying with real capital.

---

# 👨‍💻 Author

**Aditya Shrivastava**

GitHub: [a_code_sri](https://github.com/a_code_sri)

---

# 📚 Technical Documentation

For a deeper understanding of the system's engineering decisions:

- [DESIGN.md](docs/DESIGN.md) — High-level architecture, concurrency model, order lifecycle, failure catalogue, recovery protocol, and known limitations.
- [OS_CONCEPTS.md](docs/OS_CONCEPTS.md) — Operating-system concepts, filesystem durability, performance optimizations, and possible process-level scaling.

<div align="center">

**Engineered around concurrency correctness, recoverable execution, and scalable system design.**

</div>