# Event-Conditioned Data Pipeline Trigger and Dependency Orchestration Framework Using Python, Apache Kafka and Apache Airflow

**Capstone Project — Technical Architecture and Implementation Documentation**

---

## 1. Project Overview

In contemporary data platform architectures, analytical and machine learning pipelines frequently depend on multiple heterogeneous datasets arriving from disparate operational sources (relational database CDC, stream ingestion, batch third-party partner extracts). These upstream datasets arrive at different, unpredictable times, often with varying delivery cadences and out-of-order versions.

### The Problem with Traditional Polling-Based Orchestration
Traditional workflow orchestrators (such as cron-scheduled Apache Airflow DAGs configured with `FileSensor` or `ExternalTaskSensor`, or database polling scripts) rely on **periodic polling**. These systems wake up at fixed intervals $\Delta t$ to inspect storage buckets, directories, or metadata tables. 

This introduces a fundamental architectural trade-off:
- **Short Polling Intervals (e.g., $\Delta t = 5\text{s}$):** Reduce detection latency but result in idle resource waste, repeatedly consuming CPU cycles, database query budgets, and thread pools querying static, incomplete states.
- **Long Polling Intervals (e.g., $\Delta t = 300\text{s}$):** Conserve compute resources but introduce substantial scheduling delays (averaging $\Delta t / 2$, often exceeding several minutes), delaying downstream time-critical analytics and reporting.
- **Sensor Slot Starvation:** In shared orchestrator environments like Apache Airflow, long-running sensor tasks tie up worker execution slots, starving computational tasks and creating cascading workflow backlogs.

### The Proposed Event-Conditioned Approach
This project develops an **Event-Conditioned Data Pipeline Trigger and Dependency Orchestration Framework**. Instead of continuously polling storage layers, upstream producers emit atomic **dataset-arrival events** as soon as an update or partition becomes available. The orchestration framework:
1. Ingests dataset events reactively.
2. Updates and persists the readiness state of each dependency.
3. Evaluates declarative, configurable dependency conditions over current state.
4. Determines whether downstream pipelines must remain **BLOCKED** (with explicit, explainable missing dependency diagnoses) or transition to **TRIGGERED**.
5. Derives a deterministic, content-free trigger key and creates an **idempotent logical run**, preventing duplicate execution under repeated event delivery or retries.
6. Triggers downstream pipeline execution only when the required conditions are fully met.

### Intended Benefits
- **Elimination of Artificial Scheduling Delay:** Pipelines trigger promptly when the final required dependency arrives.
- **Elimination of Idle Polling Waste:** Condition evaluation is purely event-driven, executing only upon genuine state transitions.
- **Explainable Dependency Diagnostics:** When execution is blocked, the engine produces explicit lists of missing datasets.
- **Guaranteed Idempotency:** Replays of identical dataset versions cannot trigger duplicate pipeline runs.

---

## 2. Problem Statement and Objectives

### Problem Statement
Modern data platforms lack a lightweight, reactive dependency orchestration layer capable of decoupling dataset readiness notification from workflow scheduling. Polling mechanisms introduce unacceptable latency-versus-compute trade-offs and sensor deadlocks, while hardcoded trigger scripts lack idempotency guarantees, explainable state diagnostics, and configuration-driven extensibility.

### Project Objectives
1. **O1 — Trigger-Expression Language & Event-State Model:** Develop a formal trigger-expression language and event-state model supporting dataset partitions, freshness windows, parser/evaluator, and edge-case validation.
2. **O2 — Event-Conditioned Reactive Triggering & Baseline Comparison:** Implement reproducible ALL-only and polling baselines, a deterministic event simulator, measured empirical comparison, and an integrated vertical slice.
3. **O3 — Flexible Dependency Condition Evaluation & Idempotency:** Support ANY, quorum, and nested Boolean conditions, robust idempotent logical run creation, and state compaction.
4. **O4 — Dependency Diagnostics & Operational Tooling:** Deliver dependency visualization, blocked explanations, dry-run functionality, telemetry, and error recovery.
5. **O5 — Distributed Infrastructure Integration & Rigorous Validation:** Conduct independent acceptance testing across batch, streaming, and hybrid scenarios with fault injection, negative tests, and distributed components (Apache Kafka, PostgreSQL, Apache Airflow, React, Docker).

---

## 3. Proposed Complete System Architecture

> [!IMPORTANT]
> **PROPOSED COMPLETE ARCHITECTURE (Target Production Design)**  
> The distributed components listed below represent the complete intended platform vision. In the current prototype milestone, these distributed systems are **not yet integrated**; they are modeled and verified using standard-library in-process simulators and local JSON persistence.

```
┌────────────────────────────────────────────────────────────────────────┐
│                        DATA PRODUCERS                                  │
│   (Relational CDC, Streaming Ingestion, Batch S3/GCS Uploads)           │
└──────────────────────────────────┬─────────────────────────────────────┘
                                   │  emits DatasetEvent (metadata)
                                   ▼
┌────────────────────────────────────────────────────────────────────────┐
│               APACHE KAFKA (Distributed Event Bus)                     │
│   - Topic: dataset-events (partitioned by pipeline / dataset)          │
│   - Provides durable buffering, at-least-once transport, & replay      │
└──────────────────────────────────┬─────────────────────────────────────┘
                                   │  consumed by
                                   ▼
┌────────────────────────────────────────────────────────────────────────┐
│             CORE ORCHESTRATION ENGINE (Python)                         │
│   ┌────────────────────────────────────────────────────────────────┐   │
│   │ 1. Event Ingestion & Metadata Validation                       │   │
│   ├────────────────────────────────────────────────────────────────┤   │
│   │ 2. Duplicate Event Detection (dataset_name, version)           │   │
│   ├────────────────────────────────────────────────────────────────┤   │
│   │ 3. State Management & Update (MISSING → READY)                 │   │
│   ├────────────────────────────────────────────────────────────────┤   │
│   │ 4. Pure Condition Engine (ALL / ANY / QUORUM / Boolean Tree)   │   │
│   ├────────────────────────────────────────────────────────────────┤   │
│   │ 5. Deterministic Trigger Key Generation (SHA-256)              │   │
│   ├────────────────────────────────────────────────────────────────┤   │
│   │ 6. Idempotent Logical Run Registry                             │   │
│   └────────────────────────────────────────────────────────────────┘   │
└───────────────────┬───────────────────────────────┬────────────────────┘
                    │ Read/Write                     │ Dispatches Trigger
                    ▼                                ▼
┌───────────────────────────────┐  ┌─────────────────────────────────────┐
│  POSTGRESQL (State Store)     │  │  APACHE AIRFLOW (Execution Engine)  │
│  - dataset_states table       │  │  - TriggerDagRunOperator / REST API │
│  - logical_runs registry      │  │  - Executes downstream DAG tasks    │
│  - ACID transactional locking │  │  - Zero sensor tasks required       │
└───────────────┬───────────────┘  └─────────────────────────────────────┘
                │
                │ Telemetry & State API
                ▼
┌────────────────────────────────────────────────────────────────────────┐
│                 REACT MONITORING DASHBOARD (UI)                        │
│   - Visualizes dependency DAGs & dataset readiness states              │
│   - Real-time BLOCKED explanations & missing dependency alerts         │
│   - Logical run audit log & trigger history                            │
└────────────────────────────────────────────────────────────────────────┘
```

### Component Responsibilities in the Proposed Architecture:
- **Python (Core Engine):** Implements configuration validation, state machines, rule-based dependency evaluators, and cryptographic trigger-key derivation.
- **Apache Kafka:** Serves as the distributed event transport bus, ingesting producer notifications across partitioned topics and providing fault-tolerant replay buffers.
- **PostgreSQL:** Replaces local file storage with durable relational persistence, providing ACID transaction boundaries and row-level locks for concurrent worker safety.
- **Apache Airflow:** Executes downstream data processing tasks via the Airflow REST API (`/api/v1/dags/{dag_id}/dagRuns`), removing all sensor tasks.
- **React:** Provides an interactive web dashboard for data platform operators to monitor dataset readiness, diagnose blocked pipelines, and view run histories.
- **Docker / Docker Compose:** Packages the engine, Kafka brokers, PostgreSQL instance, Airflow webserver/scheduler, and React frontend into reproducible multi-container environments.

---

## 4. Current Implementation Status

The current repository contains a **fully functional, verified Python prototype** written strictly with the Python standard library. It implements the entire end-to-end decision and state flow locally.

### Verified Architecture & Flow:
```
make_event(name, ver) ──► Orchestrator.process()
                                │
                                ├─► 1. _validate_dataset()      (rejects unknown datasets)
                                ├─► 2. _is_duplicate_event()    (detects replayed versions)
                                ├─► 3. _mark_ready()            (updates DatasetState)
                                ├─► 4. save_state()             (persists state to disk)
                                ├─► 5. evaluate_condition()     (pure ALL evaluation)
                                │        │
                                │        ├─► BLOCKED: returns missing datasets
                                │        └─► TRIGGERED:
                                │                 │
                                │                 ├─► build_trigger_key() (SHA-256)
                                │                 ├─► run_registry.find_run() (idempotency)
                                │                 └─► trigger_pipeline() (simulated stub)
                                ▼
                         ProcessResult
```

### Module Responsibilities:

| Directory / Package | Module | Implemented Responsibilities |
|---|---|---|
| `src/models/` | [dataset_event.py](src/models/dataset_event.py) | Immutable frozen dataclass `DatasetEvent(dataset_name, version, timestamp)`. Validates non-empty fields. |
| `src/models/` | [dataset_state.py](src/models/dataset_state.py) | Mutable dataclass `DatasetState` tracking `status` (`STATUS_MISSING` / `STATUS_READY`), `version`, and `last_updated`. Includes dict serialization helpers. |
| `src/models/` | [pipeline_config.py](src/models/pipeline_config.py) | Immutable dataclass `PipelineConfig(pipeline_name, required_datasets, trigger_condition)`. |
| `src/models/` | [pipeline_decision.py](src/models/pipeline_decision.py) | Immutable dataclass `PipelineDecision(pipeline_name, verdict, missing_datasets, evaluated_at)` with `VERDICT_TRIGGERED` and `VERDICT_BLOCKED`. |
| `src/models/` | [logical_run.py](src/models/logical_run.py) | Immutable dataclass `LogicalRun(run_id, pipeline_name, triggered_at, trigger_versions)`. |
| `src/models/` | [process_result.py](src/models/process_result.py) | Dataclass `ProcessResult` unifying event outcomes (`DUPLICATE_EVENT`, `BLOCKED`, `TRIGGERED`). |
| `src/engine/` | [config_loader.py](src/engine/config_loader.py) | Loads and validates JSON configurations; enforces schema integrity (non-empty names, non-empty dataset arrays, recognized conditions). |
| `src/engine/` | [condition_engine.py](src/engine/condition_engine.py) | Pure function `evaluate_condition()` executing rule-based condition logic. Extensible `_EVALUATORS` registry. |
| `src/engine/` | [state_store.py](src/engine/state_store.py) | Manages state persistence to `state/<pipeline>_state.json`. Atomic temporary file replacement via `os.replace()`. |
| `src/engine/` | [run_registry.py](src/engine/run_registry.py) | Generates deterministic SHA-256 trigger keys over sorted `dataset=version` pairs; atomic temporary file replacement via `os.replace()`. |
| `src/engine/` | [orchestrator.py](src/engine/orchestrator.py) | Central orchestrator coordinating validation, deduplication, state updates, evaluation, run creation, and trigger invocation. |
| `src/adapters/` | [event_simulator.py](src/adapters/event_simulator.py) | In-process event factory `make_event(name, version)` with optional deterministic clock injection for testing. |
| `src/adapters/` | [pipeline_trigger.py](src/adapters/pipeline_trigger.py) | Deterministic simulated adapter returning `"SIMULATED_PIPELINE_TRIGGER"`. |
| `src/baselines/` | [oracle.py](src/baselines/oracle.py) | Independent ground-truth correctness oracle evaluating expected readiness without shared state. |
| `src/baselines/` | [polling_baseline.py](src/baselines/polling_baseline.py) | Discrete-event polling simulator modeling periodic sensors across swept intervals ($5\text{s}$ to $300\text{s}$). |
| `src/baselines/` | [benchmark_runner.py](src/baselines/benchmark_runner.py) | Statistical evaluation harness measuring correctness (KPI-1), duplicate rates (KPI-2), latency (KPI-3), and diagnosis time (KPI-4). |

---

## 5. Dependency Condition Support

The framework condition interface is designed to support arbitrary dependency logic. The current implementation status across condition types is as follows:

| Condition Type | Status | Semantics & Implementation Behavior |
|---|:---:|---|
| **`ALL`** | **Fully Implemented** | Evaluates to `TRIGGERED` if and only if **every** dataset declared in `PipelineConfig.required_datasets` is present in state with `status == STATUS_READY`. Returns `BLOCKED` with an explicit tuple of missing datasets if any are not ready. Implemented in [condition_engine.py](src/engine/condition_engine.py#L38-L66). |
| **`ANY`** | **Not Implemented Yet** | Planned for Objective O3. Will trigger downstream processing when at least one required dataset becomes `READY`. Raising `UnsupportedConditionError` in current prototype. |
| **`QUORUM`** | **Not Implemented Yet** | Planned for Objective O3. Will trigger when a threshold $M$ of $N$ dependencies are `READY` (e.g., 3 of 5 feature tables ready). |
| **Nested Boolean** | **Not Implemented Yet** | Planned for future milestone. Will evaluate arbitrary hierarchical expressions (e.g., `(A AND B) OR (C AND D)`). |

---

## 6. Benchmark and Evaluation

The repository includes a comprehensive verification and benchmarking harness comparing event-driven orchestration against periodic polling reference baselines.

### Automated Test Suite Verification
The complete test suite runs via standard Python tooling:
```powershell
python -m pytest -v
```
**Verified Results (November 2026):**
- **Executable Test Files:** **14** (excluding `tests/__init__.py`)
- **Top-Level Tests Passed:** **278** (including 4 atomic persistence tests, 27 event-ordering tests, 3 regression tests in `test_bugs.py`, 8 crash-recovery and idempotency tests in `test_crash_recovery.py`, 5 workload and trigger key tests in `test_oracle.py`, 12 scenario and report tests in `test_benchmark.py`, 10 storage abstraction and fairness tests in `test_storage.py`, and 10 real processing latency and distribution tests in `test_processing_latency.py`)
- **Parametric Subtests Passed:** **54** (across `test_condition_engine.py`, `test_oracle.py`, and `test_benchmark.py`)
- **Failures:** **0**
- **Skipped:** **0**
- **Warnings:** **0**
- **Execution Time:** ~38 seconds

### Benchmark Findings Summary (from 30-Trial Workload Sweep)

Under identical deterministic workloads comparing event-driven dispatch to periodic polling across swept intervals ($\Delta t \in \{5\text{s}, 15\text{s}, 30\text{s}, 60\text{s}, 300\text{s}\}$):
- **KPI-1 (Trigger Correctness):** Both approaches achieved **100.0% semantic agreement** against the independent correctness oracle ([src/baselines/oracle.py](src/baselines/oracle.py)), producing 0 false triggers and 0 false blocks across both disk and memory storage modes.
- **KPI-2 (Duplicate Suppression):** Both approaches achieved a **0.0% duplicate run rate** across all trials under replayed duplicate events, verifying metadata-level deduplication.
- **Condition Evaluation Count:**
  - Event-driven orchestration required exactly **120 evaluations** across 30 trials (1 evaluation per event arrival).
  - The 5-second polling baseline required **361 evaluations** for the same event trace.
  - This demonstrates a **66.8% reduction in condition evaluations** by eliminating idle evaluation loops.
- **Simulated Event-to-Run Latency (KPI-3):**
  - Event-driven triggering exhibited **0.00s simulated latency** across all percentiles ($p50, p95, p99$), firing immediately when final dependencies were met.
  - Polling latency scaled directly with the polling interval ($p50 = 2.65\text{s}$ at $\Delta t = 5\text{s}$; $p50 = 249.36\text{s}$ at $\Delta t = 300\text{s}$).

### Critical Benchmark Limitations & Methodological Disclaimers
1. **Simulated vs. Real-World Latency:** Latency metrics are calculated within a **discrete-event mathematical simulation** based on synthetic event timestamp offsets. They **do not represent real-world network, broker, or container latency**.
2. **Storage Abstraction & Parity:** The evaluation harness supports both durable atomic disk persistence (`JsonFileStorage`) and zero-I/O in-memory storage (`InMemoryStorage`). The event-driven engine and polling baseline are evaluated under equivalent storage backends to provide fair, unbiased trade-off analysis.
3. **No Hardware Resource Claims:** The project claims efficiency gains strictly in terms of **algorithmic evaluation count reduction**, not physical CPU or RAM reductions on the local host.
4. **Single-Node Execution:** The 0.0% duplicate-run rate was verified under sequential in-process execution and does not claim concurrent multi-worker idempotency.

---

## 7. Known Limitations

The current prototype is designed to prove the core orchestration mechanism. The following limitations are explicitly recognized:

1. **Single-File Atomicity vs. Multi-File Transaction:** State and run files are each written atomically via temporary files, `fsync()`, and `os.replace()`, preventing mid-write corruption of individual files. Restart recovery and pending-run reconciliation handle crash recovery across execution cycles (see Section 7b). However, the prototype does not provide a multi-file transaction or write-ahead log (WAL) spanning both `*_state.json` and `*_runs.json` simultaneously.
2. **No Concurrency Protection:** The prototype does not implement multi-process file locking (e.g. `fcntl` or `msvcrt`) or database transactions. Concurrent orchestrator processes accessing the same state directory would face race conditions.
3. **Lack of Version Monotonicity (Legacy Path):** When producers do not supply sequence numbers, dataset versions are treated as opaque strings and older string versions arriving after newer ones are accepted by the legacy fallback path (see Section 7a for sequence-aware ordering). This is documented as a known limitation for sequence-unaware producers.
4. **No Version Freshness / TTL:** Event timestamps are recorded as informational metadata; there is no automatic expiration or time-to-live (TTL) for ready states.
5. **Simulated Adapters:** Ingestion is performed via in-memory simulation (`make_event`), and pipeline execution is stubbed (`"SIMULATED_PIPELINE_TRIGGER"`).
6. **No Distributed Infrastructure:** Apache Kafka, PostgreSQL, Apache Airflow, React, and Docker are **not yet integrated**.
7. **CLI-Only Interface:** System monitoring is currently available solely via terminal stdout printouts.

---

## 7a. Event Ordering and Replay Protection

Implemented in Task 2 (November 2026). The orchestrator now enforces per-dataset monotonicity using optional integer sequence numbers and deterministic event identifiers.

### How It Works

Each `DatasetEvent` carries two new optional fields:

| Field | Type | Purpose |
|---|---|---|
| `sequence` | `Optional[int]` | Monotonic counter assigned by the producer or auto-derived from the version suffix (e.g. `"v25"` → `25`). |
| `event_id` | `str` | Deterministic 16-character SHA-256 hex digest of `dataset_name:version:timestamp`. Auto-generated; never random. |

Each `DatasetState` now also persists:

| Field | Type | Purpose |
|---|---|---|
| `accepted_sequence` | `Optional[int]` | Sequence of the last accepted event. Survives restart. |
| `last_event_id` | `Optional[str]` | event_id of the last accepted event. Enables fast replay detection. |

### Outcomes Added

| Outcome | Trigger condition |
|---|---|
| `DUPLICATE_EVENT` | Same `event_id` seen again **or** same (sequence, version) exact replay. |
| `STALE_EVENT` | Incoming `sequence` < `accepted_sequence`, **or** equal sequence with a conflicting version (producer conflict). |

### Decision Logic (per event)

```
1. event_id match?                 → DUPLICATE_EVENT
2. accepted_sequence established?
   incoming sequence is None       → STALE_EVENT (mixed-sequence protection)
   incoming < accepted             → STALE_EVENT
   incoming == accepted, same ver  → DUPLICATE_EVENT
   incoming == accepted, diff ver  → STALE_EVENT (conflict)
   incoming > accepted             → accept (advance)
3. accepted_sequence is None:
   incoming sequence != None       → accept (establish sequence boundary)
   incoming sequence is None       → version-equality duplicate check (legacy fallback)
```

### Backward Compatibility

- All existing code that creates `DatasetEvent("name", "version", "timestamp")` positionally continues to work unchanged.
- JSON state files written before Task 2 (without `accepted_sequence` / `last_event_id`) load safely with both fields defaulting to `None`.
- Purely legacy streams (`sequence=None` throughout) fall back to the original version-string equality duplicate check; once a sequenced event is accepted, an explicit sequence boundary prevents unsequenced updates from regressing state.

### Known Limitation

Sequence numbers are single-process counters. There is no distributed coordination of sequence numbers across multiple orchestrator processes or Kafka partitions. Exactly-once guarantees in a distributed setting remain a future objective (Kafka integration, O4). Additionally, legacy-only unsequenced streams (`sequence=None` without prior sequence tracking) still cannot distinguish older arbitrary version strings from newer ones.

*Parity, Isolation & Run Uniqueness Notes (Semester VII Tasks 2–3):* Both `Orchestrator` and `PollingBaseline` share `classify_event_against_state()` for identical event acceptance semantics, return defensive deep-copied snapshots from `.states` (preventing external state mutation), route state persistence strictly through `StorageBackend.save_state()`, and `RunRegistry.create_run()` enforces single-process uniqueness per `trigger_key`. Historical `reports/benchmark_results.json` and `reports/o2_tradeoff_report.md` predate Tasks 1–3 and should be regenerated in a dedicated later reconciliation task.

---

## 7b. Crash Recovery and Idempotent Run Creation

Implemented in Task 3 (November 2026). The orchestrator provides robust crash recovery, preventing missed pipeline runs when crashes occur between state updates and run creation, or during external trigger invocation.

### The Original Defect

In the initial prototype:
1. An incoming event for the final required dependency caused the in-memory state to be marked `READY` and persisted to `state/<pipeline>_state.json`.
2. If the process crashed or failed during `RunRegistry.create_run()` before `state/<pipeline>_runs.json` was written, disk state held all dependencies as `READY`, but zero runs existed.
3. Upon process restart, redelivery of that final event was detected as a duplicate (`event.event_id` or `version` already matched state).
4. The orchestrator returned `DUPLICATE_EVENT` immediately without checking whether the corresponding logical run existed, permanently losing the pipeline run.

### The Implemented Recovery Mechanism

The orchestrator now implements a three-part recovery protocol:

1. **State-Condition-Run Reconciliation on Duplicate Delivery:**
   When an incoming event matches accepted state (`is_duplicate = True`):
   - The engine checks whether the current accepted state satisfies the trigger condition (`decision.is_triggered()`).
   - If satisfied, it derives the deterministic `trigger_key` and inspects `RunRegistry.find_run(trigger_key)`.
   - If the run is **missing** (due to a mid-cycle crash before run creation), the orchestrator recovers by creating the logical run and firing the trigger adapter.
   - If the run **already exists in `TRIGGERED` status**, it returns `DUPLICATE_EVENT` without creating a duplicate run or re-triggering.

2. **Two-Phase Logical Run Lifecycle (`PENDING` $\rightarrow$ `TRIGGERED`):**
   - When a trigger condition is met, the logical run is first created and atomically persisted to `state/<pipeline>_runs.json` with `status: "PENDING"`.
   - The trigger adapter (`trigger_pipeline`) is then invoked, passing `run_id` as the downstream idempotency key.
   - Upon successful adapter completion, the run's status transitions to `TRIGGERED` and is atomically updated in the registry.

3. **Automatic Restart Reconciliation (Local Recovery):**
   - On orchestrator initialization (`Orchestrator.__init__`), `reconcile_pending_runs()` scans the run registry for any runs left in `PENDING` status **and** evaluates persisted `ALL`-only state for any eligible trigger key missing a logical run (creating it as `PENDING` before dispatch and marking `TRIGGERED` on success)—recovering without requiring event redelivery.
   - Failures during startup recovery are logged via Python's `logging` module (`ERROR`) and exposed via `Orchestrator.startup_recovery_results` (`StartupRecoveryRecord`), leaving affected runs in `PENDING` status for retry rather than silently dropping errors.
   - No duplicate run IDs or duplicate records are created across repeated restarts. *(Note: this verifies local recovery against the simulated adapter and does not claim external exactly-once execution or complete official NT-3 compliance.)*

4. **Fault-Isolation Guards:**
   - **Stale Event Protection:** Stale events (`sequence < accepted_sequence`) are rejected with `STALE_EVENT` before duplicate or recovery evaluation; they never trigger recovery or obsolete runs.
   - **State Persistence Failure:** If `save_state()` fails during event ingestion, candidate in-memory updates are discarded and no logical run is created.

### Remaining Limitations

- **Cross-File Atomicity:** Individual JSON file writes are atomic, but updating `*_state.json` and `*_runs.json` occurs across two sequential atomic writes rather than a single transactional commit.
- **External Adapter Execution Uncertainty:** If the orchestrator crashes while the downstream adapter is executing, the adapter may or may not have initiated execution. Downstream systems (e.g. Apache Airflow) must support idempotent run creation using the provided `run_id`. Exactly-once distributed execution requires transactional database storage and distributed coordinators (scheduled for milestone O4).

---

## 7c. Hard-Case Benchmark Scenarios and Independent Oracle Verification

Implemented in Task 4 (November 2026). The reproducible benchmark was extended beyond basic sequential workloads to cover six deterministic event-delivery and recovery scenarios, evaluated and verified against an independent ground-truth oracle (`src/baselines/oracle.py`).

### The Six Benchmark Scenarios

| Scenario | Workload Pattern Description | Key Invariant Verified |
|---|---|---|
| `in_order` | Sequential arrival of all required dependencies in natural order ($v_1$, $\text{seq}=1$). | Baseline pipeline trigger when all dependencies are ready. |
| `duplicate` | Sequential arrival of all dependencies followed by a duplicate redelivery of the first dependency. | Metadata-level duplicate event suppression; exactly one logical run created. |
| `out_of_order` | Non-sequential arrival order (e.g. `ratings` $\rightarrow$ `watch_history` $\rightarrow$ `users`). | Order-independent condition evaluation; triggers only when all required dependencies are ready. |
| `late_older_version` | Dependency arrives with $v_2$ ($\text{seq}=2$), followed by an out-of-order late arrival of $v_1$ ($\text{seq}=1$). | Sequence monotonicity; stale event rejected without state regression or spurious runs. |
| `replay_after_trigger` | Complete dataset arrival trace replayed after the pipeline has already triggered. | Replay protection; replayed events return `DUPLICATE_EVENT`; zero duplicate runs created. |
| `crash_restart` | Process terminates midway through dependency arrivals; restarted instance processes remainder from disk. | State recovery from disk; crash recovery protocol ensures exactly one run triggered without run loss. |

### The Independent Ground-Truth Oracle

To eliminate circular validation (testing the orchestrator against itself), the evaluation harness uses an **Independent Workload Oracle** (`src/baselines/oracle.py`):
1. **Architectural Independence:** The oracle does not import from `src.engine` (`Orchestrator`, `ConditionEngine`, `RunRegistry`, `StateStore`).
2. **Independent Key Derivation:** Implements its own SHA-256 trigger-key computation (`oracle_compute_trigger_key`) over sorted dataset-version tuples.
3. **Trace-Level Verification:** Evaluates full chronological workloads to determine expected run counts, trigger timestamps, and dataset versions.
4. **Bilateral Evaluation:** The same oracle verifies both the event-driven orchestrator and the reference polling baseline under identical traces.

### Scenario Verification Results

Across 30 deterministic trials per scenario (180 total trials):

| Scenario | Event-Driven KPI-1 | Event-Driven KPI-2 | Polling (5s) KPI-1 | Polling (5s) KPI-2 | Polling (30s) KPI-1 | Polling (30s) KPI-2 | Oracle Match | Notes |
|---|:---:|:---:|:---:|:---:|:---:|:---:|:---:|---|
| `in_order` | `100.0%` | `0.0%` | `100.0%` | `0.0%` | `100.0%` | `0.0%` | Yes | Standard sequential delivery; all datasets arrive once in natural order. |
| `duplicate` | `100.0%` | `0.0%` | `100.0%` | `0.0%` | `100.0%` | `0.0%` | Yes | Duplicate delivery of already-ready dataset; deduplication verified. |
| `out_of_order` | `100.0%` | `0.0%` | `100.0%` | `0.0%` | `100.0%` | `0.0%` | Yes | Non-sequential arrival order; trigger fires only when all dependencies ready. |
| `late_older_version` | `100.0%` | `0.0%` | `100.0%` | `0.0%` | `100.0%` | `0.0%` | Yes | Older version arrives after newer accepted; stale version rejected. |
| `replay_after_trigger` | `100.0%` | `0.0%` | `100.0%` | `0.0%` | `100.0%` | `0.0%` | Yes | Workload replayed after successful trigger; replay protection verified. |
| `crash_restart` | `100.0%` | `0.0%` | `N/A*` | `N/A*` | `N/A*` | `N/A*` | Yes | Orchestrator process restarts mid-workload; state recovered from disk. Polling: NOT MEASURED. |

> [!NOTE]
> `*` **Polling Baseline Crash-Restart Limitation:** The reference `PollingBaseline` operates purely in memory with no persistent state storage. In a process crash scenario, all in-memory state is lost and the poller cannot resume from disk. Therefore, `crash_restart` is marked `NOT MEASURED` for the polling baseline.

---

## 7d. Storage Abstraction and Fair Evaluation (Task 5)

Implemented in Task 5 (November 2026). To eliminate storage asymmetries between the event-driven orchestrator and the reference polling baseline, a minimal storage abstraction layer was introduced in `src/engine/storage.py`:

### Architectural Components
1. **`StorageBackend` Abstract Base Class:**
   - Defines standard persistence contracts for dataset state (`initialize_state`, `load_state`, `save_state`) and logical run registry (`load_runs`, `save_runs`).
   - Tracks I/O diagnostics: `state_reads`, `state_writes`, `run_reads`, `run_writes`.
   - Properties: `mode` (`"disk"` or `"memory"`), `is_durable` (bool), and `stats`.
2. **`JsonFileStorage` (Durable Disk Persistence):**
   - Implements atomic JSON persistence using `tempfile.NamedTemporaryFile` + `flush()` + `os.fsync()` + `os.replace()`.
   - Replaces files atomically in the same directory, cleaning up `.tmp` files on failure.
   - Preserves exact JSON schema and file paths (`*_state.json`, `*_runs.json`).
3. **`InMemoryStorage` (Ephemeral Zero-I/O Persistence):**
   - Stores states and runs in isolated in-memory dictionaries.
   - Enforces defensive deep copying (`DatasetState.from_dict(...)`, `LogicalRun.from_dict(...)`) on every read and write to prevent mutation bleed between trials.
   - Supports zero-I/O baseline evaluation, isolating pure condition evaluation and scheduling latency.
4. **Constructor Backward Compatibility:**
   - `Orchestrator(config, state_dir=None, storage=None)`
   - `RunRegistry(pipeline_name, state_dir=None, storage=None)`
   - `PollingBaseline(config, polling_interval, storage=None)`
   - Existing code omitting `storage` continues to default to `JsonFileStorage(state_dir or Path('state'))` without breaking changes.

### Storage I/O Accounting Parity

| Approach | Storage Mode | State Reads / Trial | State Writes / Trial | Run Reads / Trial | Run Writes / Trial | Total Disk Writes / Trial | Resilience Mechanism |
|---|---|:---:|:---:|:---:|:---:|:---:|---|
| **Event-Driven** | `disk` (`JsonFileStorage`) | `1` | `3` (on arrival) | `1` | `2` (`PENDING` + `TRIGGERED`) | `5` | Atomic NamedTempFile + os.fsync + os.replace |
| **Polling (5s..300s)** | `disk` (`JsonFileStorage`) | `1` | `3` (on arrival) | `1` | `1` (`TRIGGERED` on trigger) | `4` | Atomic NamedTempFile + os.fsync + os.replace |
| **Event-Driven** | `memory` (`InMemoryStorage`) | `1` (mem) | `3` (mem) | `1` (mem) | `2` (mem) | `0` (disk) | Deep-copied dictionary; zero-I/O |
| **Polling (5s..300s)** | `memory` (`InMemoryStorage`) | `1` (mem) | `3` (mem) | `1` (mem) | `1` (mem) | `0` (disk) | Deep-copied dictionary; zero-I/O |

### Crash-Restart Parity & Ephemeral Limitation Guard
- **Disk Mode (`JsonFileStorage`):** In `crash_restart` scenario, both event-driven and polling baselines successfully recover state and runs from disk, achieving **100.0% correctness** across all trials.
- **Memory Mode (`InMemoryStorage`):** Because volatile memory does not survive process termination, process recovery cannot be simulated with ephemeral memory. The harness strictly labels `crash_restart` as `NOT MEASURED` for both baselines when operating in memory mode, with the explicit reason: *"InMemoryStorage is ephemeral and does not survive process crash/restart; durable process recovery requires disk storage."*

---

## 7e. Real Processing-Latency Measurement (Task 6)

Implemented in Task 6 (November 2026). The benchmark suite and core engine now feature a precisely defined, measured processing-latency metric (**KPI-3b**), eliminating confusion between simulated polling delay, internal processing execution time, and full-trial wall-clock runtime.

### Latency Metric Disambiguation

| Metric | Measurement Unit | Boundary Definition | Purpose |
|---|---|---|---|
| **KPI-3: Simulated Latency** | Seconds ($s$) | $t_{\text{detect}} - t_{\text{ready}}$ in synthetic event timeline. | Quantifies system scheduling responsiveness. Event-driven is $0.00\text{s}$; polling is bounded by $[0, \Delta t)$. |
| **KPI-3b: Measured Processing Latency** | Milliseconds ($ms$) | Monotonic `time.perf_counter()` duration from event arrival to trigger emission immediately before external adapter invocation. | Measures internal computational and I/O execution overhead of the orchestrator. |
| **Full-Trial Wall-Clock Runtime** | Milliseconds ($ms$) | Monotonic `time.perf_counter()` from test trial start to finish across all batch events. | Measures harness execution time including loops, multi-event feeding, and assertions. |

### Exact Measurement Boundaries

- **Event-Driven (Triggered Run):** Start clock on entry to `Orchestrator.process()`, stop clock immediately before the first invocation of `trigger_pipeline()` in `_create_and_trigger_run()`. Isolates dataset validation, staleness/deduplication checks, atomic state persistence, condition evaluation, and `PENDING` run creation.
- **Event-Driven (Blocked Decision):** Start on entry to `Orchestrator.process()`, stop when the condition evaluator computes `BLOCKED`.
- **Polling (Trigger Tick):** Start on entry to `PollingBaseline.poll()` tick, stop upon condition satisfaction and `TriggerRecord` creation.
- **Exclusion Policy:** Stale events, duplicate events, and crash-recovery reconciliations (`reconcile_pending_runs()` and restart redelivery) are measured for diagnostic visibility on `ProcessResult.processing_latency_ms`, but are strictly excluded from the normal trigger-latency sample population.

### Measured Empirical Latency Distribution (KPI-3b)

Across 30 deterministic trials per condition:

| Approach / Condition | Storage Mode | Sample Count | Mean ($ms$) | Min ($ms$) | Max ($ms$) | p50 ($ms$) | p95 ($ms$) | p99 ($ms$) |
|---|---|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| **Event-Driven** | `disk` (`JsonFileStorage`) | `30` | `13.134` | `11.654` | `18.221` | `12.982` | `15.338` | `17.656` |
| **Polling (5s)** | `disk` (`JsonFileStorage`) | `30` | `6.312` | `5.175` | `9.672` | `5.913` | `8.488` | `9.377` |
| **Polling (30s)** | `disk` (`JsonFileStorage`) | `30` | `6.294` | `4.994` | `8.455` | `5.922` | `8.212` | `8.423` |
| **Polling (300s)** | `disk` (`JsonFileStorage`) | `30` | `6.110` | `4.894` | `8.718` | `5.867` | `8.452` | `8.683` |
| **Event-Driven** | `memory` (`InMemoryStorage`) | `30` | `0.310` | `0.280` | `0.459` | `0.300` | `0.374` | `0.439` |
| **Polling (5s)** | `memory` (`InMemoryStorage`) | `30` | `0.123` | `0.101` | `0.258` | `0.111` | `0.187` | `0.244` |
| **Polling (30s)** | `memory` (`InMemoryStorage`) | `30` | `0.121` | `0.091` | `0.260` | `0.108` | `0.179` | `0.238` |

### Architectural Insights from KPI-3b

1. **Storage I/O Impact:** In disk mode, event-driven processing latency ($p50 \approx 12.98\text{ ms}$) reflects **two sequential atomic disk writes** (`save_state` followed by `create_run(status="PENDING")`), both requiring `tempfile` creation, OS buffer flush, `os.fsync()`, and atomic `os.replace()`. Polling ($p50 \approx 5.91\text{ ms}$) performs only one atomic run write on trigger.
2. **Algorithmic Latency (Memory Mode):** In zero-I/O memory mode, event-driven processing latency is **$0.300\text{ ms}$ ($p50$)**, confirming that core evaluation, staleness validation, and run registration execute in well under half a millisecond.
3. **Statistical Invariant Preservation:** Percentile calculations use standard linear interpolation ($R_i = \frac{P}{100}(N-1)$), mathematically guaranteeing $p50 \le p95 \le p99$ and robustly handling empty/single-sample inputs without fabricated zeros. Empty latency distributions return `count=0` and explicit `null` fields (rendered as `NOT MEASURED`).

---

## 7f. Condition Rule Language, Evaluator, Freshness, Partitions & O1 Contract

Documented in [reports/o1_engineering_contract.md](reports/o1_engineering_contract.md), [reports/condition_rule_grammar_draft.md](reports/condition_rule_grammar_draft.md), [reports/event_time_freshness_contract.md](reports/event_time_freshness_contract.md), and [reports/partition_state_contract.md](reports/partition_state_contract.md):

> [!NOTE]
> **RUNTIME SUBSET VS. GENERALIZED DISPATCH BOUNDARY:**
> - **Implemented:** Rule tokenizer, immutable AST, recursive-descent parser, static validation (`ERR_GRAM_001`–`ERR_GRAM_010`), strong Kleene three-valued evaluator (`evaluator.py`), freshness windows (`freshness.py`), same-partition state/ordering/recovery (`partition_mode="SAME_PARTITION"`), and `Orchestrator` runtime execution of `ALL`-equivalent `condition_rule` expressions (`ALL(required...)`, single-dataset `d`, non-duplicate `d1 AND ... AND dn` matching `required_datasets`).
> - **Pending:** Generalized runtime dispatch and witness/epoch trigger keys for `ANY`, `AT_LEAST`, `OR`, and `NOT` (still supported in standalone `evaluate_config_rule()`, explicitly rejected in `Orchestrator` prior to storage mutation), cross-partition joins, Kafka/Airflow/PostgreSQL integrations, and non-code O1 governance/lineage evidence; Objective O1 is **not yet claimed fully complete**.

Key aspects implemented and tested include:
- **EBNF Grammar & Recursive-Descent Parser:** Deterministic tokenizer and parser supporting dataset references, Boolean operators (`NOT > AND > OR`, with chained unary `NOT`), grouping parentheses, and flat combinators (`ALL`, `ANY`, `AT_LEAST(k, d1, ..., dn)`).
- **Strong Kleene Three-Valued Evaluator ($K_3$):** Pure iterative AST evaluator (`TruthValue.TRUE`, `TruthValue.FALSE`, `TruthValue.UNKNOWN`) covering 9-row `AND`, 9-row `OR`, 3-row `NOT`, `ALL`, `ANY`, and quorum `AT_LEAST(k, ...)`, mapping missing and expired datasets to `UNKNOWN` rather than `FALSE` and returning structured dependency diagnostics.
- **Freshness Windows & Event-Time Semantics ([reports/event_time_freshness_contract.md](reports/event_time_freshness_contract.md)):** Optional per-dataset `freshness_windows_seconds` in configs with strict timezone-aware UTC normalization, deterministic clock injection (`clock` / `evaluation_time`), pre-mutation rejection of invalid/future incoming events, inclusive `0 <= age_seconds <= window_seconds` readiness checks integrated into both `ALL` orchestration (`PipelineDecision.expired_datasets` / `future_datasets`) and `evaluate_config_rule()`, plus startup recovery protection preserving existing `PENDING` runs while blocking new run creation from expired snapshots.
- **Partition-Aware Event-State & Ordering ([reports/partition_state_contract.md](reports/partition_state_contract.md)):** Optional `partition_mode` (`"UNPARTITIONED"` default or `"SAME_PARTITION"`) with explicit `partition_key` on `DatasetEvent`, `DatasetState`, `LogicalRun`, `PipelineDecision`, and `RuleEvaluationResult`; unambiguous tuple-keyed state storage (`(dataset_name, partition_key)`); independent per-partition sequence tracking allowing older-partition backfills without cross-partition interference; deterministic per-partition trigger keys and startup recovery; and single-partition slicing in `evaluate_config_rule()`.
- **Backward-Compatible Configuration Integration:** Optional `condition_rule`, `freshness_windows_seconds`, and `partition_mode` fields in JSON configs and `PipelineConfig` (validated at load/construction time against `required_datasets`, rejecting legacy `"ALL"` + `condition_rule` conflicts), with strict runtime guards preserving legacy unpartitioned `ALL` orchestration and the O2 benchmark/oracle baseline (which reject freshness/partitioned configs explicitly).

---

## 8. Installation and Execution

The prototype requires only standard Python with no mandatory external runtime dependencies.

### Environment Requirements
- **Python:** Version 3.10 or 3.11 recommended (tested on CPython 3.11.9).
- **Operating System:** Windows, macOS, or Linux.

### Setup Instructions (Windows PowerShell)

1. **Clone or Navigate to the Repository:**
   ```powershell
   cd c:\Users\manna\Downloads\DEAI05-Prototype
   ```

2. **(Optional) Create and Activate a Virtual Environment:**
   ```powershell
   python -m venv .venv
   .\.venv\Scripts\Activate.ps1
   ```

3. **Install Testing Tools:**
   The core engine uses standard library modules only. To execute the automated test suite, install `pytest`:
   ```powershell
   python -m pip install pytest
   ```

### Running the CLI Demonstration
The framework includes a generic, configuration-driven demonstration script:
```powershell
# Run with the default Movie Analytics configuration:
python demo.py --config config/movie_analytics.json

# Run with the Banking Fraud configuration:
python demo.py --config config/banking_fraud.json

# Run with the Healthcare Analytics configuration:
python demo.py --config config/healthcare.json

# Run with the E-Commerce configuration:
python demo.py --config config/ecommerence.json
```

**What the Demonstration Displays:**
- Step-by-step dataset arrivals and readiness state transitions.
- Explicit `BLOCKED` verdicts showing exact missing dependencies.
- Final dependency satisfaction triggering a logical run with a unique `run_id`.
- Duplicate event rejection demonstrating state preservation and suppression of spurious runs.
- Subsequent dataset version advancement triggering a distinct, idempotent logical run.

### Running the Automated Test Suite
Execute all 277 unit, integration, and benchmark tests (with 54 subtests):
```powershell
python -m pytest -v
```

---

## 9. Repository Structure

```
DEAI05-Prototype/
├── .gitignore                      # Exclusion rules for caches, venvs, and runtime state
├── README.md                       # Comprehensive architecture and progress documentation
├── demo.py                         # Generic, configuration-driven CLI demonstration
├── config/                         # Pipeline configuration definitions (JSON)
│   ├── banking_fraud.json          # Fraud detection pipeline configuration
│   ├── ecommerence.json            # E-commerce pipeline configuration
│   ├── healthcare.json             # Healthcare analytics pipeline configuration
│   └── movie_analytics.json        # Movie analytics reference pipeline configuration
├── datasets/                       # Sample CSV files (arrival artifacts; never opened or hashed)
│   ├── ratings.csv
│   ├── users.csv
│   └── watch_history.csv
├── reports/                        # Milestone evaluation reports and benchmark data
│   ├── ADR-001-event-driven-vs-polling.md # Architecture decision record for event-driven engine
│   ├── benchmark_results.json      # Raw statistical trial data across swept intervals
│   ├── failure_log.md              # Log of verified negative tests and out-of-scope gaps
│   ├── o2_tradeoff_report.md       # Empirical trade-off and KPI analysis report
│   ├── resource_envelope.json      # Host hardware and OS inspection profile
│   └── resource_envelope.md        # Reference hardware baseline specifications
├── src/                            # Production source code
│   ├── __init__.py
│   ├── adapters/                   # Event generation and trigger interfaces
│   │   ├── __init__.py
│   │   ├── event_simulator.py      # Deterministic in-process event factory (make_event)
│   │   └── pipeline_trigger.py     # Stub adapter simulating downstream Airflow triggers
│   ├── baselines/                  # Evaluation baselines and statistical test harness
│   │   ├── __init__.py
│   │   ├── benchmark_runner.py     # Multi-trial statistical performance and resource runner
│   │   ├── oracle.py               # Independent ground-truth correctness oracle
│   │   └── polling_baseline.py     # Periodic polling reference simulator
│   ├── engine/                     # Core orchestration engine
│   │   ├── __init__.py
│   │   ├── condition_engine.py     # Pure condition evaluation logic (ALL evaluator)
│   │   ├── config_loader.py        # Schema validation and JSON configuration loader
│   │   ├── orchestrator.py         # End-to-end event processing coordinator
│   │   ├── run_registry.py         # SHA-256 trigger-key derivation and logical run store
│   │   ├── state_store.py          # Local JSON dataset state persistence manager
│   │   └── storage.py              # Minimal storage abstraction (JsonFileStorage, InMemoryStorage)
│   └── models/                     # Immutable data contracts and models
│       ├── __init__.py             # Public re-exports
│       ├── dataset_event.py        # DatasetEvent dataclass
│       ├── dataset_state.py        # DatasetState dataclass & readiness status constants
│       ├── logical_run.py          # LogicalRun dataclass
│       ├── pipeline_config.py      # PipelineConfig dataclass
│       ├── pipeline_decision.py    # PipelineDecision dataclass & verdict constants
│       └── process_result.py       # ProcessResult envelope (with KPI-3b processing latency)
├── state/                          # Local JSON state directory (runtime files gitignored)
│   └── .gitkeep
└── tests/                          # Automated test suite (277 tests, 54 subtests)
    ├── __init__.py
    ├── test_benchmark.py           # Benchmark harness, deterministic scenarios, and statistical tests
    ├── test_bugs.py                # Regression tests for ordering, crash recovery, and deduplication
    ├── test_condition_engine.py    # Pure ALL-condition engine unit tests
    ├── test_config_loader.py       # Configuration loading and schema validation tests
    ├── test_crash_recovery.py      # Crash recovery, pending run reconciliation, and failure guard tests
    ├── test_event_ordering.py      # Sequence numbers, stale event rejection, and replay protection tests
    ├── test_event_simulator.py     # Event adapter, clock injection, and sequence derivation tests
    ├── test_oracle.py              # Independent correctness oracle and workload evaluation tests
    ├── test_orchestrator.py        # End-to-end event flow, duplicate, and trigger tests
    ├── test_polling_baseline.py    # Comparative polling baseline and boundary timing tests
    ├── test_processing_latency.py  # Measured event-to-trigger processing latency (KPI-3b) tests
    ├── test_run_registry.py        # Trigger-key derivation and run registry tests
    ├── test_state_store.py         # State store persistence and recovery tests
    └── test_storage.py             # Storage abstraction, round-trip, and fairness parity tests
```

---

## 10. Future Development Roadmap

The project is structured around progressive milestones moving from the verified prototype to a distributed, production-grade orchestration platform:

### Phase 1: Robust Local Core (Immediate Next Steps)
- Implement atomic file writes using temporary file creation and `os.replace()` in `state_store.py` and `run_registry.py` (Completed).
- Implement version ordering, sequence numbers, and replay protection (Completed).
- Implement crash recovery and idempotent pending-run reconciliation (Completed).
- Extend reproducible benchmark to hard-case delivery scenarios and independent oracle (Completed).
- Storage abstraction with `JsonFileStorage` and `InMemoryStorage` (Completed).
- Real processing-latency measurement (KPI-3b) separating simulated delay, processing time, and trial wall-clock time (Completed).
- Benchmark audit, report reconciliation, and condition rule-grammar specification draft (Completed).
- Multi-process file locking to protect state against concurrent process corruption.

### Phase 2: Extended Condition Logic (Objective O3)
- Implement the `ANY` condition evaluator (triggering when $\ge 1$ required dependency is ready).
- Implement the `QUORUM` condition evaluator (triggering when $M$ of $N$ dependencies are ready).
- Design and evaluate hierarchical Boolean condition trees (e.g., `(A AND B) OR (C AND D)`).

### Phase 3: Distributed State & Messaging (Objective O4 & O5)
- Replace `src/engine/state_store.py` with a **PostgreSQL** storage layer using SQLAlchemy or asyncpg, utilizing table constraints and row locks.
- Replace `src/adapters/event_simulator.py` with an **Apache Kafka** consumer group listening on partitioned dataset-event topics.
- Implement at-least-once message acknowledgment paired with database transaction commits.

### Phase 4: Production Pipeline Execution & Monitoring (Objective O5)
- Replace `src/adapters/pipeline_trigger.py` with genuine HTTP client calls to the **Apache Airflow REST API** (`/api/v1/dags/{dag_id}/dagRuns`).
- Implement an event-driven monitoring API (via FastAPI) to expose dependency DAG status.
- Build a **React** web dashboard providing real-time visual DAG monitoring and blocked dependency inspection.
- Package the complete architecture into **Docker Compose** service definitions for multi-container deployment.
