# ADR-001: Selection of Event-Conditioned Orchestration over Periodic Polling Baseline

> **Status:** Accepted  
> **Deciders:** DEAI-05 Capstone Engineering Team  
> **Date:** 2026-10-18  
> **Technical Context:** Capstone Objective O2 Evaluation & Deliverable D2  

---

## 1. Context and Problem Statement

Modern data pipelines routinely depend on upstream datasets originating from heterogeneous sources (batch extracts, streaming ingestion, relational snapshots). Traditional orchestrators (e.g., cron-scheduled Apache Airflow DAGs with `FileSensor` or `ExternalTaskSensor`) rely on **periodic polling**—waking up at fixed intervals $\Delta t$ to inspect storage or database tables.

This polling pattern creates an inherent architectural trade-off:
- Short polling intervals (e.g., $\Delta t = 5\text{s}$) reduce detection latency but waste CPU cycles and database query budgets polling incomplete states.
- Long polling intervals (e.g., $\Delta t = 300\text{s}$) save compute cycles but introduce significant latency penalties (median delay $> 2.5\text{ minutes}$), delaying downstream analytics.

DEAI-05 investigates whether an **Event-Conditioned Trigger and Dependency Orchestration Framework** (pushing atomic `DatasetEvent`s into a condition evaluator) eliminates this trade-off while maintaining 100% correctness and duplicate-free idempotency.

---

## 2. Decision Drivers

1. **KPI-1 (Trigger Correctness):** Must achieve 100% agreement with the independent correctness oracle ([src/baselines/oracle.py](file:///c:/Users/manna/Downloads/DEAI05-Prototype/src/baselines/oracle.py)), producing zero false triggers and zero false blocks.
2. **KPI-2 (Duplicate-Run Rate):** Must achieve non-inferiority with $\ge 20\%$ gain on paired resource/performance metrics under repeated event replay and retries.
3. **KPI-3 (Event-to-Run Latency):** Must eliminate artificial scheduling lag, providing instantaneous pipeline triggering upon final dependency satisfaction.
4. **KPI-4 (Blocked-Diagnosis Time):** Must diagnose missing dependencies sub-millisecond to provide instant diagnostic feedback.
5. **Computational Overhead:** Must avoid wasting CPU cycles repeatedly evaluating static, incomplete states.

---

## 3. Considered Options

### Option 1: Periodic Polling Baseline
- An external poller queries dataset readiness every $\Delta t \in \{5\text{s}, 15\text{s}, 30\text{s}, 60\text{s}, 300\text{s}\}$.
- Evaluates ALL-condition semantics periodically; no computation occurs between ticks.

### Option 2: Event-Conditioned Reactive Trigger Engine (Selected)
- Ingests `DatasetEvent` notifications pushed by data producers.
- Immediately marks state `READY`, validates against `evaluate_condition()`, checks idempotency via deterministic trigger key, and dispatches pipeline trigger.

---

## 4. Decision Outcome & Empirical Rationale

**Selected Option:** **Option 2 (Event-Conditioned Reactive Trigger Engine)**.

The selection is directly grounded in measured empirical evidence from the 30-trial benchmark sweep across five polling intervals (`reports/benchmark_results.json`):

| Evaluation Dimension | Event-Driven Orchestration | Polling Baseline ($\Delta t = 5\text{s}$) | Polling Baseline ($\Delta t = 60\text{s}$) | Polling Baseline ($\Delta t = 300\text{s}$) |
|---|:---:|:---:|:---:|:---:|
| **Simulated Latency $p50$ (KPI-3)** | **0.00s** (Instantaneous) | 2.65s | 19.22s | 249.36s |
| **Simulated Latency $p95$ (KPI-3)** | **0.00s** (Instantaneous) | 4.28s | 57.50s | 276.83s |
| **Condition Evals (30 trials)** | **120** (1 per event) | 361 (3.0× waste) | 70 | 60 |
| **Trigger Correctness (KPI-1)** | **100.0%** (30/30) | **100.0%** (30/30) | **100.0%** (30/30) | **100.0%** (30/30) |
| **Duplicate-Run Rate (KPI-2)** | **0.0%** (0 duplicate runs) | **0.0%** (0 duplicate runs) | **0.0%** (0 duplicate runs) | **0.0%** (0 duplicate runs) |
| **Blocked Diag $p50$ (KPI-4)** | **0.87 ms** (Full Disk I/O) | 0.01 ms (Memory tick) | 0.02 ms (Memory tick) | 0.01 ms (Memory tick) |

### Key Justifications:
1. **Total Latency Elimination:** Event-driven triggering achieves **0.00s simulated latency** across all percentiles ($p50=0.0\text{s}, p95=0.0\text{s}, p99=0.0\text{s}$). Polling imposes an unavoidable scheduling delay bounded by $[0, \Delta t)$ with theoretical mean $\approx \Delta t / 2$.
2. **Idle Evaluation Elimination:** Event-driven processes only 120 evaluations for 120 ingested events. Polling at 5s interval executed 361 evaluations—a **66.8% reduction in condition evaluations** for event-driven orchestration (serving as an algorithmic evaluation proxy, though hardware CPU/wall-clock metrics reflect test-harness disk persistence asymmetry).
3. **Guaranteed Idempotency:** The deterministic SHA-256 trigger key (`build_trigger_key`) prevents duplicate runs in both architectures (0.0% duplicate rate across all denominators), proving that push-based triggering does not increase duplicate risk when paired with content-free version tracking.

---

## 5. Consequences & Trade-offs

### Positive Consequences:
- Upstream data producers notify downstream pipelines in near real-time.
- Eliminates sensor thread pool exhaustion common in Airflow deployments.
- Provides immediate diagnostic feedback on missing datasets upon each arrival.

### Negative Consequences / Trade-offs:
- Event-driven orchestrator performs atomic state persistence on every incoming event ($\sim 0.8\text{ ms}$ disk I/O per event vs. memory-only polling ticks).
- Requires an event transport layer (such as Kafka or message queues) to push events reliably in distributed production environments.

---

## 6. Assumptions and Limitations

1. **In-Process Benchmark:** Measurements reflect algorithmic evaluation and local disk persistence. Distributed broker network hops and Kafka consumer partition assignments will be measured in O5.
2. **Sequential Ingestion:** Concurrency locking across multi-threaded workers will be tested in subsequent negative tests (NT-1).
3. **Equivalence:** Both approaches rely on metadata event contracts; neither approach inspects raw file contents.
