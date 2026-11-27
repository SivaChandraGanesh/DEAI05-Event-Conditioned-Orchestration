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

The selection is directly grounded in measured empirical evidence from the audited 30-trial O2 benchmark sweep across five polling intervals and dual storage modes ([reports/benchmark_results.json](benchmark_results.json) & [reports/o2_tradeoff_report.md](o2_tradeoff_report.md)):

### 4.1 Disk Storage Mode (Durable Persistence via `JsonFileStorage`)

| Evaluation Dimension | Event-Driven Orchestration | Polling Baseline ($\Delta t = 5\text{s}$) | Polling Baseline ($\Delta t = 60\text{s}$) | Polling Baseline ($\Delta t = 300\text{s}$) |
|---|:---:|:---:|:---:|:---:|
| **Simulated Latency $p50$ (KPI-3)** | **0.00s** (Instantaneous) | 2.65s | 19.22s | 249.36s |
| **Simulated Latency $p95$ (KPI-3)** | **0.00s** (Instantaneous) | 4.28s | 57.50s | 276.83s |
| **Processing Latency $p50$ (KPI-3b)** | **13.710 ms** (state + pending writes) | 14.535 ms (tick state + run write) | 14.131 ms (tick state + run write) | 13.700 ms (tick state + run write) |
| **Processing Latency $p95$ (KPI-3b)** | **16.868 ms** | 19.899 ms | 16.774 ms | 15.976 ms |
| **Condition Evals (30 trials)** | **120** (1 per event) | 361 (**200.8% more** than ED) | 70 | 60 |
| **Trigger Correctness (KPI-1)** | **100.0%** (30/30) | **100.0%** (30/30) | **100.0%** (30/30) | **100.0%** (30/30) |
| **Duplicate-Run Rate (KPI-2)** | **0.0%** (0 duplicates) | **0.0%** (0 duplicates) | **0.0%** (0 duplicates) | **0.0%** (0 duplicates) |

### 4.2 Memory Storage Mode (Zero-Disk Baseline via `InMemoryStorage`)

| Evaluation Dimension | Event-Driven Orchestration | Polling Baseline ($\Delta t = 5\text{s}$) | Polling Baseline ($\Delta t = 60\text{s}$) | Polling Baseline ($\Delta t = 300\text{s}$) |
|---|:---:|:---:|:---:|:---:|
| **Simulated Latency $p50$ (KPI-3)** | **0.00s** (Instantaneous) | 2.65s | 19.22s | 249.36s |
| **Simulated Latency $p95$ (KPI-3)** | **0.00s** (Instantaneous) | 4.28s | 57.50s | 276.83s |
| **Processing Latency $p50$ (KPI-3b)** | **0.558 ms** | 0.478 ms | 0.483 ms | 0.498 ms |
| **Processing Latency $p95$ (KPI-3b)** | **0.746 ms** | 0.652 ms | 0.540 ms | 0.590 ms |
| **Condition Evals (30 trials)** | **120** (1 per event) | 361 (**200.8% more** than ED) | 70 | 60 |
| **Trigger Correctness (KPI-1)** | **100.0%** (30/30) | **100.0%** (30/30) | **100.0%** (30/30) | **100.0%** (30/30) |
| **Duplicate-Run Rate (KPI-2)** | **0.0%** (0 duplicates) | **0.0%** (0 duplicates) | **0.0%** (0 duplicates) | **0.0%** (0 duplicates) |

---

## 4b. Operational Measurement Interval Non-Identity & Storage Accounting

A critical methodological finding from the benchmark audit is that direct comparisons of internal processing latency (KPI-3b) must account for operational interval asymmetry and scenario-specific storage operations:

1. **Operational Measurement Interval Non-Identity:**
   - **Event-Driven Dispatch:** Measured from `Orchestrator.process()` entry to immediately before calling the trigger adapter. At the triggering event, this path persists the final incoming dataset state, evaluates dependencies, and atomically creates a `PENDING` run write (`create_run`).
   - **Polling Baseline:** Measured from `PollingBaseline.poll()` entry to condition satisfaction after flushing batched arrivals and persisting the `TRIGGERED` run write (`save_runs`). Because both sides execute persistent JSON syncs during the triggering step, disk-mode $p50$ values sit in the same `13.6–14.5 ms` envelope (`13.710 ms` event-driven vs `14.535 ms` at $\Delta t = 5\text{s}$), whereas memory mode executes sub-millisecond (`0.558 ms` vs `0.478 ms`).
   - **Conclusion:** The primary operational advantage of event-driven orchestration is the **elimination of simulated scheduling lag (KPI-3)**—saving seconds to minutes of pipeline idle wait time—and **66.8% fewer condition evaluations** vs 5s polling (polling executes `200.8%` more evaluations).

2. **Scenario-Specific Storage Accounting:**
   - In the 30-trial 3-dataset reference workload (`movie_analytics`, with `1` injected duplicate per trial = `4` events/trial), event-driven averaged `4.00` state writes and `2.00` run writes per trial (`6.00` total writes; `1315` combined bytes), while 5s polling averaged `4.00` state writes and `1.00` run write (`5.00` total writes) and 300s polling batched arrivals to `2.00` state writes (`3.00` total writes).

---

## 5. Consequences & Trade-offs

### Positive Consequences:
- **Instantaneous Triggering:** Pipelines trigger promptly when the final required dependency arrives ($0.00\text{s}$ simulated latency across all percentiles).
- **Elimination of Idle Evaluation Waste:** Reduces condition evaluations by **66.8%** vs 5s polling (`120` vs `361` evaluations; 5s polling executes **200.8% more evaluations**).
- **Guaranteed Idempotency:** Deterministic SHA-256 trigger keys achieve `0.0%` duplicate-run rate across all 6 scenarios (with zero-denominator per-duplicate rates cleanly reported as `N/A`), plus verified live `PostgreSQL 16.16` `FOR UPDATE` + `Apache Airflow 2.10.5` `dag_run_id` idempotency.
- **Explainable Diagnostics:** Provides sub-10ms diagnostic feedback (`p50=6.381 ms` disk, `0.285 ms` memory) listing missing/expired dependencies on each blocked arrival.

### Negative Consequences / Trade-offs:
- Event-driven orchestration persists state immediately on each event arrival rather than batching across coarse intervals (`13.710 ms` disk KPI-3b $p50$, or `166.583 ms` $p50$ against containerized `PostgreSQL 16.16` in the separate live vertical slice).
- Requires a reliable push transport (Kafka broker integration deferred to CP2/Semester VIII) in distributed production deployments.
- In-memory storage is ephemeral and cannot survive process restart (`crash_restart` marked `NOT MEASURED` in memory mode); durable JSON or PostgreSQL storage is mandatory for restart recovery.

---

## 6. Assumptions and Limitations

1. **Simulator vs Live Vertical-Slice Boundary:** Sections 4.1–4.2 evaluate in-process stdlib adapters (`make_event`, `trigger_pipeline`) with zero broker or HTTP hops. Live `PostgreSQL 16.16` + `Apache Airflow 2.10.5` REST API calls (`N=30` triggers) are measured separately in `reports/live_vertical_slice_kpis.json` and `reports/o2_tradeoff_report.md` Section 10; **Apache Kafka broker messaging remains deferred to CP2 (Semester VIII)**.
2. **Sequential Simulation vs Concurrency Tests:** O2 simulator benchmarks execute sequentially in-process; concurrent multi-thread transaction serialization is verified separately in live PostgreSQL integration tests (`tests/test_postgres_integration.py`).
3. **Equivalence:** Both approaches rely strictly on metadata event contracts; raw dataset CSV files are never opened by the core orchestrator.
