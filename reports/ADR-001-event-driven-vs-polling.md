# ADR-001: Selection of Event-Conditioned Orchestration over Periodic Polling Baseline

> **Status:** Accepted  
> **Deciders:** DEAI-05 Capstone Engineering Team  
> **Date:** November 2026 (Audited & Reconciled)  
> **Technical Context:** Capstone Objective O2 Evaluation & Deliverable D2  

---

## 1. Context and Problem Statement

Modern data pipelines routinely depend on upstream datasets originating from heterogeneous sources (batch extracts, streaming ingestion, relational snapshots). Traditional orchestrators (e.g., cron-scheduled Apache Airflow DAGs with `FileSensor` or `ExternalTaskSensor`) rely on **periodic polling**—waking up at fixed intervals $\Delta t$ to inspect storage or database tables.

This polling pattern creates an inherent architectural trade-off:
- Short polling intervals (e.g., $\Delta t = 5\text{s}$) reduce detection latency but waste CPU cycles and database query budgets polling incomplete states.
- Long polling intervals (e.g., $\Delta t = 300\text{s}$) save compute cycles but introduce significant latency penalties (median delay $> 2.5\text{ minutes}$), delaying downstream analytics.

DEAI-05 investigates whether an **Event-Conditioned Trigger and Dependency Orchestration Framework** (pushing atomic `DatasetEvent` records into a reactive condition evaluator) eliminates this trade-off while maintaining 100% correctness and duplicate-free idempotency.

---

## 2. Decision Drivers

1. **KPI-1 (Trigger Correctness):** Must achieve 100% agreement with the independent correctness oracle ([src/baselines/oracle.py](src/baselines/oracle.py)), producing zero false triggers and zero false blocks.
2. **KPI-2 (Duplicate-Run Rate):** Must achieve non-inferiority ($0.0\%$ duplicate rate) under repeated event replay, retries, and out-of-order deliveries.
3. **KPI-3 (Simulated Scheduling Latency):** Must eliminate artificial scheduling lag, providing instantaneous pipeline triggering ($0.00\text{s}$) upon final dependency satisfaction.
4. **KPI-3b (Measured Processing Latency):** Must quantify the internal CPU and I/O execution duration in milliseconds using monotonic `time.perf_counter()`.
5. **KPI-4 (Blocked-Diagnosis Time):** Must diagnose missing dependencies sub-millisecond to provide instant diagnostic feedback.
6. **Computational Overhead:** Must avoid wasting CPU cycles repeatedly evaluating static, incomplete states.

---

## 3. Considered Options

### Option 1: Periodic Polling Baseline
- An external poller queries dataset readiness every $\Delta t \in \{5\text{s}, 15\text{s}, 30\text{s}, 60\text{s}, 300\text{s}\}$.
- Evaluates ALL-condition semantics periodically; no computation occurs between ticks.

### Option 2: Event-Conditioned Reactive Trigger Engine (Selected)
- Ingests `DatasetEvent` notifications pushed by data producers.
- Immediately updates and persists state, validates against `evaluate_condition()`, checks idempotency via deterministic trigger key, and dispatches pipeline trigger.

---

## 4. Decision Outcome & Empirical Rationale

**Selected Option:** **Option 2 (Event-Conditioned Reactive Trigger Engine)**.

The selection is directly grounded in measured empirical evidence from the 30-trial benchmark sweep across five polling intervals and dual storage modes (`reports/benchmark_results.json`):

### 4.1 Disk Storage Mode (Durable Persistence via `JsonFileStorage`)

| Evaluation Dimension | Event-Driven Orchestration | Polling Baseline ($\Delta t = 5\text{s}$) | Polling Baseline ($\Delta t = 60\text{s}$) | Polling Baseline ($\Delta t = 300\text{s}$) |
|---|:---:|:---:|:---:|:---:|
| **Simulated Latency $p50$ (KPI-3)** | **0.00s** (Instantaneous) | 2.65s | 19.22s | 249.36s |
| **Simulated Latency $p95$ (KPI-3)** | **0.00s** (Instantaneous) | 4.28s | 57.50s | 276.83s |
| **Processing Latency $p50$ (KPI-3b)** | **12.98 ms** (2 atomic writes) | 5.91 ms (1 atomic write) | 5.86 ms (1 atomic write) | 5.87 ms (1 atomic write) |
| **Processing Latency $p95$ (KPI-3b)** | **15.34 ms** | 8.49 ms | 8.21 ms | 8.45 ms |
| **Condition Evals (30 trials)** | **120** (1 per event) | 361 (3.0× waste) | 70 | 60 |
| **Trigger Correctness (KPI-1)** | **100.0%** (30/30) | **100.0%** (30/30) | **100.0%** (30/30) | **100.0%** (30/30) |
| **Duplicate-Run Rate (KPI-2)** | **0.0%** (0 duplicates) | **0.0%** (0 duplicates) | **0.0%** (0 duplicates) | **0.0%** (0 duplicates) |

### 4.2 Memory Storage Mode (Zero-Disk Baseline via `InMemoryStorage`)

| Evaluation Dimension | Event-Driven Orchestration | Polling Baseline ($\Delta t = 5\text{s}$) | Polling Baseline ($\Delta t = 60\text{s}$) | Polling Baseline ($\Delta t = 300\text{s}$) |
|---|:---:|:---:|:---:|:---:|
| **Simulated Latency $p50$ (KPI-3)** | **0.00s** (Instantaneous) | 2.65s | 19.22s | 249.36s |
| **Simulated Latency $p95$ (KPI-3)** | **0.00s** (Instantaneous) | 4.28s | 57.50s | 276.83s |
| **Processing Latency $p50$ (KPI-3b)** | **0.300 ms** | 0.111 ms | 0.106 ms | 0.108 ms |
| **Processing Latency $p95$ (KPI-3b)** | **0.374 ms** | 0.187 ms | 0.179 ms | 0.177 ms |
| **Condition Evals (30 trials)** | **120** (1 per event) | 361 (3.0× waste) | 70 | 60 |
| **Trigger Correctness (KPI-1)** | **100.0%** (30/30) | **100.0%** (30/30) | **100.0%** (30/30) | **100.0%** (30/30) |
| **Duplicate-Run Rate (KPI-2)** | **0.0%** (0 duplicates) | **0.0%** (0 duplicates) | **0.0%** (0 duplicates) | **0.0%** (0 duplicates) |

---

## 4b. Operational Measurement Interval Non-Identity & Storage Accounting

A critical methodological finding from the benchmark audit is that direct comparisons of internal processing latency (KPI-3b) must account for operational interval asymmetry and scenario-specific storage operations:

1. **Operational Measurement Interval Non-Identity:**
   - **Event-Driven Dispatch:** Measured from `Orchestrator.process()` entry to immediately before calling the trigger adapter. At the triggering event, this path executes **two sequential atomic disk writes** in disk mode:
     1. `save_state`: Serializes the state dictionary, writes to a temporary file, calls `os.fsync()`, and atomically renames via `os.replace()`.
     2. Evaluates the condition across all dependencies.
     3. `create_run(PENDING)`: Serializes the run registry, writes to a temporary file, calls `os.fsync()`, and atomically renames via `os.replace()`.
   - **Polling Baseline:** Measured from `PollingBaseline.poll()` entry to condition satisfaction. At the triggering poll tick, the poller executes **one atomic state update** and records the trigger.
   - Consequently, in disk mode, event-driven processing latency ($p50 \approx 12.98\text{ ms}$) reflects two atomic disk syncs, whereas polling ($p50 \approx 5.91\text{ ms}$) reflects one atomic disk sync.
   - In memory mode (eliminating disk I/O), event-driven processing latency is $0.300\text{ ms}$ vs polling $0.111\text{ ms}$.
   - **Conclusion:** The true architectural value of event-driven orchestration is the **elimination of simulated scheduling lag (KPI-3)**—saving seconds to minutes of pipeline idle wait time—not sub-millisecond CPU speedups.

2. **Scenario-Specific Storage Accounting:**
   - Storage write counts (e.g., 3 state writes, 2 run writes) are **specific to the 3-dataset reference workload** (`ratings`, `users`, `watch_history` with 1 injected duplicate), rather than universal constants across arbitrary pipeline DAGs.
   - For an $N$-dataset pipeline with $M$ injected duplicates, event-driven orchestration issues $N$ state saves (plus rejected duplicates without state mutation) and exactly 1 pending run write + 1 triggered run transition.

---

## 5. Consequences & Trade-offs

### Positive Consequences:
- **Instantaneous Triggering:** Pipelines trigger promptly when the final required dependency arrives ($0.00\text{s}$ simulated latency across all percentiles).
- **Elimination of Idle Evaluation Waste:** Eliminates wasteful polling loops (saving 66.8% of condition evaluations compared to 5s polling).
- **Guaranteed Idempotency:** Deterministic SHA-256 trigger keys achieve 0.0% duplicate run rate across all scenarios, including hard-case replays and crash recovery.
- **Explainable Diagnostics:** Provides immediate diagnostic feedback on missing datasets upon each arrival.

### Negative Consequences / Trade-offs:
- Event-driven orchestrator performs atomic state persistence on every incoming event ($\sim 12.98\text{ ms}$ disk I/O in disk mode across state + run writes vs. memory-only operations).
- Requires an event transport layer (such as Kafka or message queues) to push events reliably in distributed production environments.
- In-memory storage is ephemeral and cannot survive process restart (`crash_restart` marked `NOT MEASURED` in memory mode); durable disk storage is mandatory for restart recovery.

---

## 6. Assumptions and Limitations

1. **In-Process Simulation Scope:** All benchmarks operate in-process with local simulation adapters (`make_event`, `trigger_pipeline`). Zero real Kafka broker network hops or Apache Airflow REST API calls were executed.
2. **Sequential Ingestion:** Measurements reflect sequential in-process execution. Distributed multi-worker concurrency locking (NT-1) is scheduled for subsequent milestones.
3. **Equivalence:** Both approaches rely on metadata event contracts; raw data files are not inspected.
