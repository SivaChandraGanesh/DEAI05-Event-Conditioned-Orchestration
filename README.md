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
> **TARGET ARCHITECTURE VS. CURRENT SEM VII IMPLEMENTATION BOUNDARY**
> The full distributed platform vision below spans CP1 and CP2:
> - **Implemented in CP1 (`feature/vertical-slice`):** Core Python orchestration engine (JSON, in-memory, and ACID `PostgreSQL 16.16` `PostgresStorage`), formal O1 grammar/$K_3$/freshness/same-partition semantics (`ALL`-equivalent runtime execution), simulated `make_event()` ingestion, optional live `Apache Airflow 2.10.5` REST API v1 trigger integration (`docker/airflow/`), 6-scenario O2 benchmark harness, and a 5-scenario vertical-slice demo (`vertical_slice_demo.py`).
> - **Deferred to CP2 / Semester VIII:** Live **Apache Kafka** distributed event bus (`AC-1`), generalized runtime dispatch for `ANY`/`AT_LEAST`/`OR`/`NOT`, cross-partition joins/compaction, FastAPI service, and **React** monitoring dashboard (`O4`).
> - See [reports/source_to_claim_map.md](reports/source_to_claim_map.md) (Airflow `#34534` `2.4–2.8` vs `2.10.5`) and [reports/semester_vii_completion_audit.md](reports/semester_vii_completion_audit.md) for the complete Gate 1 / Gate 2 readiness audit.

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
| **`ALL`** | **Implemented (Runtime + Evaluator)** | Evaluates to `TRIGGERED` if and only if **every** dataset declared in `PipelineConfig.required_datasets` is `READY` (and fresh when `freshness_windows_seconds` is configured), within matching partition scope (`UNPARTITIONED` or `SAME_PARTITION`). Supported by both `ALL(d1, ...)` and equivalent `d1 AND ... AND dn` rules in `Orchestrator`. |
| **`ANY`** | **Parser / $K_3$ Evaluator Only (Guarded at Runtime)** | Tokenizer, AST, and strong Kleene three-valued evaluator (`evaluate_config_rule()`) support `ANY(...)` / `OR`; `Orchestrator` raises `UnsupportedConditionError` pending CP2 witness/epoch trigger-key runtime dispatch. |
| **`QUORUM` (`AT_LEAST`)** | **Parser / $K_3$ Evaluator Only (Guarded at Runtime)** | `AT_LEAST(k, d1, ..., dn)` parses and evaluates via $K_3$ threshold counts in `evaluator.py`; runtime `Orchestrator` dispatch remains guarded for CP2. |
| **Nested Boolean & `NOT`** | **Parser / $K_3$ Evaluator Only (Guarded at Runtime)** | Hierarchical `(A AND B) OR NOT C` trees parse (`NOT > AND > OR`) and evaluate in `evaluator.py`; runtime dispatch remains guarded for CP2. |

---

## 6. Benchmark and Evaluation

The repository includes a comprehensive verification and benchmarking harness comparing event-driven orchestration against periodic polling reference baselines.

### Automated Test Suite Verification
The complete test suite runs via standard Python tooling:
```powershell
python -m pytest -v
```
**Verified Results (November 27, 2026 — Offline + Live PostgreSQL 16.16 + Live Apache Airflow 2.10.5):**
- **Top-Level Tests Passed:** **448** (spanning atomic persistence & Windows transient lock retry, event ordering, crash recovery, oracle parity, rule lexer/parser/$K_3$ evaluator/runtime guardrails, freshness windows, same-partition isolation, PostgreSQL unit + 5 live integration concurrency tests, Airflow REST unit + 3 live integration tests, 5-scenario vertical-slice demo tests, upstream `#34534`/`2.10.5` source-reproduction tests, and O2 benchmark/latency tests)
- **Parametric Subtests Passed:** **181**
- **Failures:** **0**
- **Skipped:** **0** (with `DEAI05_POSTGRES_DSN` and `DEAI05_AIRFLOW_URL` configured for the live suites; `9` live DB/Airflow/container tests skip cleanly when offline services are not configured)

### Benchmark Findings Summary (from 30-Trial Workload Sweep)

> [!NOTE]
> **Audited & Regenerated Benchmark (November 26, 2026):** After auditing `PollingBaseline`, `BenchmarkRunner`, and `oracle.py` (fixing asymmetric `save_runs()` timing in `PollingBaseline.poll()`, adding per-trial `storage.stats`/byte-size measurement, and enforcing oracle `trigger_key`/missing/unexpected-run verification across all 6 scenarios), authoritative results are published in [reports/o2_tradeoff_report.md](reports/o2_tradeoff_report.md) and [reports/benchmark_results.json](reports/benchmark_results.json) (with separate 30-run live PostgreSQL + Airflow latency evidence in [reports/live_vertical_slice_kpis.json](reports/live_vertical_slice_kpis.json)). Historical pre-audit numbers below are superseded by that report.

Under identical deterministic workloads comparing event-driven dispatch to periodic polling across swept intervals ($\Delta t \in \{5\text{s}, 15\text{s}, 30\text{s}, 60\text{s}, 300\text{s}\}$):
- **KPI-1 (Trigger Correctness):** Both approaches achieved **100.0% semantic agreement** against the independent correctness oracle ([src/baselines/oracle.py](src/baselines/oracle.py)), producing 0 false triggers and 0 false blocks across both disk and memory storage modes.
- **KPI-2 (Duplicate Suppression):** Both approaches achieved a **0.0% duplicate run rate** across all trials under replayed duplicate events, verifying metadata-level deduplication.
- **Condition Evaluation Count:**
  - Event-driven orchestration required exactly **120 evaluations** across 30 trials (1 evaluation per event arrival).
  - The 5-second polling baseline required **361 evaluations** for the same event trace.
  - Event-driven performed **66.8% fewer condition evaluations** (`1 - 120/361`) than 5-second polling, while 5-second polling performed **200.8% more evaluations** (`361/120 - 1`) for identical correctness (`100.0%`).
- **Simulated Event-to-Run Latency (KPI-3):**
  - Event-driven triggering exhibited **0.00s simulated latency** across all percentiles ($p50, p95, p99$), firing immediately when final dependencies were met.
  - Polling latency scaled directly with the polling interval ($p50 = 2.65\text{s}$ at $\Delta t = 5\text{s}$; $p50 = 249.36\text{s}$ at $\Delta t = 300\text{s}$).
- **Zero-Denominator & KPI-5 Disclosure:** Per-scenario `late_older_version` has `0` duplicate events (`30` stale rejections) and correctly reports `N/A (0 denominator)` rather than `0.0%`. Official KPI-5 (`0–100` rubric frozen pre-O2 with 2 independent raters) remains **PENDING** due to the missed pre-O2 freeze; quantitative footprint (`tracemalloc`, byte counts, storage ops, Docker stats) is measured alongside an explicit `PROPOSED / UNAPPROVED` draft rubric in [reports/o1_engineering_contract.md](reports/o1_engineering_contract.md).

### Critical Benchmark Limitations & Methodological Disclaimers
1. **Simulated vs. Real-World Latency:** Latency metrics are calculated within a **discrete-event mathematical simulation** based on synthetic event timestamp offsets. They **do not represent real-world network, broker, or container latency**.
2. **Storage Abstraction & Parity:** The evaluation harness supports both durable atomic disk persistence (`JsonFileStorage`) and zero-I/O in-memory storage (`InMemoryStorage`). The event-driven engine and polling baseline are evaluated under equivalent storage backends to provide fair, unbiased trade-off analysis.
3. **No Hardware Resource Claims:** The project claims efficiency gains strictly in terms of **algorithmic evaluation count reduction**, not physical CPU or RAM reductions on the local host.
4. **Single-Node Execution:** The 0.0% duplicate-run rate was verified under sequential in-process execution and does not claim concurrent multi-worker idempotency.

---

## 7. Known Limitations

The current prototype proves the core orchestration and persistence mechanisms. The following boundaries are explicitly recognized:

1. **JSON Storage vs. PostgreSQL ACID Locking:** `JsonFileStorage` uses per-file temporary writes (`fsync()` + `os.replace()`) without OS file locks and is intended for single-process execution. Multi-writer concurrency and atomic state + run transitions are provided by optional `PostgresStorage` (`deai_pipeline_scopes FOR UPDATE`).
2. **Legacy Unsequenced Fallback:** When producers omit `sequence` on legacy streams, older arbitrary string versions cannot be ranked chronologically without prior sequence boundaries (`STALE_EVENT` requires sequence tracking).
3. **Ingestion Transport Boundary (`AC-1`):** Upstream ingestion uses deterministic `make_event()` simulation; Apache Kafka broker consumer-group integration is deferred to Semester VIII (CP2).
4. **Live Orchestrator Execution vs. UI Monitoring (`O4`):** Optional `PostgreSQL 16.16` and `Apache Airflow 2.10.5` live integrations are implemented (`vertical_slice_demo.py`); FastAPI telemetry endpoints, React UI, `NT-5` schema drift, and full column/sink lineage remain deferred to CP2.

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

### Measured Empirical Latency Distribution (KPI-3b, Regenerated November 26, 2026)

Across 30 deterministic trials per condition (`5` warmup, `seed=42`):

| Approach / Condition | Storage Mode | Sample Count | Mean ($ms$) | Min ($ms$) | Max ($ms$) | p50 ($ms$) | p95 ($ms$) | p99 ($ms$) |
|---|---|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| **Event-Driven** | `disk` (`JsonFileStorage`) | `30` | `14.004` | `12.037` | `20.380` | `13.710` | `16.868` | `19.615` |
| **Polling (5s)** | `disk` (`JsonFileStorage`) | `30` | `15.576` | `13.015` | `28.252` | `14.535` | `19.899` | `26.221` |
| **Polling (30s)** | `disk` (`JsonFileStorage`) | `30` | `14.722` | `12.773` | `24.901` | `14.012` | `19.119` | `23.406` |
| **Polling (300s)** | `disk` (`JsonFileStorage`) | `30` | `14.133` | `12.633` | `18.614` | `13.700` | `15.976` | `17.888` |
| **Event-Driven** | `memory` (`InMemoryStorage`) | `30` | `0.585` | `0.499` | `0.825` | `0.558` | `0.746` | `0.804` |
| **Polling (5s)** | `memory` (`InMemoryStorage`) | `30` | `0.504` | `0.437` | `0.730` | `0.478` | `0.652` | `0.713` |
| **Polling (30s)** | `memory` (`InMemoryStorage`) | `30` | `0.496` | `0.443` | `0.844` | `0.477` | `0.576` | `0.767` |

### Architectural Insights from KPI-3b

1. **Storage I/O Parity Impact:** In disk mode, event-driven processing latency (`p50 = 13.710 ms`) reflects `save_state` + `PENDING` `create_run` atomic syncs (`tempfile` + `os.fsync()` + `os.replace()`), while `PollingBaseline.poll()` (`p50 = 14.535 ms` at `5s`) also flushes changed state and persists the `TRIGGERED` run before stopping `perf_counter()`.
2. **Algorithmic Latency (Memory Mode):** In zero-I/O memory mode, event-driven processing latency is **`0.558 ms` ($p50$)** (`0.478 ms` for 5s polling), confirming that core evaluation, staleness validation, and run registration execute sub-millisecond.
3. **Statistical Invariant Preservation:** Percentile calculations use standard linear interpolation ($R_i = \frac{P}{100}(N-1)$), mathematically guaranteeing $p50 \le p95 \le p99$ and robustly handling empty/single-sample inputs without fabricated zeros. Empty latency distributions return `count=0` and explicit `null` fields (rendered as `NOT MEASURED`).

---

## 7f. Condition Rule Language, Evaluator, Freshness, Partitions & O1 Contract

Documented in [reports/o1_engineering_contract.md](reports/o1_engineering_contract.md), [reports/condition_rule_grammar_draft.md](reports/condition_rule_grammar_draft.md), [reports/event_time_freshness_contract.md](reports/event_time_freshness_contract.md), [reports/partition_state_contract.md](reports/partition_state_contract.md), [reports/source_to_claim_map.md](reports/source_to_claim_map.md), and [reports/semester_vii_completion_audit.md](reports/semester_vii_completion_audit.md):

> [!NOTE]
> **RUNTIME SUBSET VS. GENERALIZED DISPATCH BOUNDARY:**
> - **Implemented:** Rule tokenizer, immutable AST, recursive-descent parser, static validation (`ERR_GRAM_001`–`ERR_GRAM_010`), strong Kleene three-valued evaluator (`evaluator.py`), freshness windows (`freshness.py`), same-partition state/ordering/recovery (`partition_mode="SAME_PARTITION"`), `Orchestrator` runtime execution of `ALL`-equivalent `condition_rule` expressions, plus governance contracts (`source_to_claim_map.md`, stakeholder/risk/schema/lineage/evidence manifest).
> - **Pending / Deferred to CP2:** Generalized runtime dispatch and witness/epoch trigger keys for `ANY`, `AT_LEAST`, `OR`, and `NOT` (guarded in `Orchestrator` prior to storage mutation), cross-partition joins/compaction, Apache Kafka (`AC-1`), FastAPI/React (`O4`), `NT-5` schema drift, and supervisor freeze + 2-rater scoring for `KPI-5` (`o1_engineering_contract.md` Section 22).

Key aspects implemented and tested include:
- **EBNF Grammar & Recursive-Descent Parser:** Deterministic tokenizer and parser supporting dataset references, Boolean operators (`NOT > AND > OR`, with chained unary `NOT`), grouping parentheses, and flat combinators (`ALL`, `ANY`, `AT_LEAST(k, d1, ..., dn)`).
- **Strong Kleene Three-Valued Evaluator ($K_3$):** Pure iterative AST evaluator (`TruthValue.TRUE`, `TruthValue.FALSE`, `TruthValue.UNKNOWN`) covering 9-row `AND`, 9-row `OR`, 3-row `NOT`, `ALL`, `ANY`, and quorum `AT_LEAST(k, ...)`, mapping missing and expired datasets to `UNKNOWN` rather than `FALSE` and returning structured dependency diagnostics.
- **Freshness Windows & Event-Time Semantics ([reports/event_time_freshness_contract.md](reports/event_time_freshness_contract.md)):** Optional per-dataset `freshness_windows_seconds` in configs with strict timezone-aware UTC normalization, deterministic clock injection (`clock` / `evaluation_time`), pre-mutation rejection of invalid/future incoming events, inclusive `0 <= age_seconds <= window_seconds` readiness checks integrated into both `ALL` orchestration (`PipelineDecision.expired_datasets` / `future_datasets`) and `evaluate_config_rule()`, plus startup recovery protection preserving existing `PENDING` runs while blocking new run creation from expired snapshots.
- **Partition-Aware Event-State & Ordering ([reports/partition_state_contract.md](reports/partition_state_contract.md)):** Optional `partition_mode` (`"UNPARTITIONED"` default or `"SAME_PARTITION"`) with explicit `partition_key` on `DatasetEvent`, `DatasetState`, `LogicalRun`, `PipelineDecision`, and `RuleEvaluationResult`; unambiguous tuple-keyed state storage (`(dataset_name, partition_key)`); independent per-partition sequence tracking allowing older-partition backfills without cross-partition interference; deterministic per-partition trigger keys and startup recovery; and single-partition slicing in `evaluate_config_rule()`.
- **Backward-Compatible Configuration Integration:** Optional `condition_rule`, `freshness_windows_seconds`, and `partition_mode` fields in JSON configs and `PipelineConfig` (validated at load/construction time against `required_datasets`, rejecting legacy `"ALL"` + `condition_rule` conflicts), with strict runtime guards preserving legacy unpartitioned `ALL` orchestration and the O2 benchmark/oracle baseline (which reject freshness/partitioned configs explicitly).
- **Optional PostgreSQL Transactional Backend ([reports/postgres_persistence_contract.md](reports/postgres_persistence_contract.md)):** `PostgresStorage` ([src/adapters/postgres_storage.py](src/adapters/postgres_storage.py)) and [postgres_schema.sql](src/adapters/sql/postgres_schema.sql) provide ACID single-transaction state + `PENDING` run persistence with `deai_pipeline_scopes` row locking (`FOR UPDATE`), parameterized SQL, and optional `psycopg[binary]` isolation in [requirements-postgres.txt](requirements-postgres.txt). Real external Kafka/Airflow execution remains simulated and pending.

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
Execute all unit, rule-language, freshness, partition, benchmark, and mocked DB tests:
```powershell
python -m pytest -v
```

### Optional PostgreSQL Persistence & Live Integration Tests
Install optional `psycopg` (`psycopg 3.3.9` tested with `PostgreSQL 16.16` and `pytest 9.2.0`) in an isolated `.venv` (never required for stdlib JSON/in-memory execution), start an isolated test PostgreSQL instance (for example via Docker bound only to `127.0.0.1:5433`), set session-only `DEAI05_POSTGRES_DSN`, and run live + full suites:
```powershell
python -m venv .venv
.\.venv\Scripts\pip install -r requirements-postgres.txt pytest
docker run -d --name deai05-pg-test -e POSTGRES_USER=deai05_test -e POSTGRES_PASSWORD=<temp_pw> -e POSTGRES_DB=deai05_test -p 127.0.0.1:5433:5432 postgres:16-alpine
$env:DEAI05_POSTGRES_DSN = "postgresql://deai05_test:<temp_pw>@127.0.0.1:5433/deai05_test"
.\.venv\Scripts\python -m pytest tests/test_postgres_integration.py -v
.\.venv\Scripts\python -m pytest -q
```
See [reports/postgres_persistence_contract.md](reports/postgres_persistence_contract.md) for schema constraints, `deai_pipeline_scopes` row locking (`FOR UPDATE`), rollback verification, concurrent `PENDING` dispatch idempotency requirements for Airflow (`dag_run_id = run_id`), and remaining external boundaries.

### Optional Apache Airflow REST API Trigger & Live Integration Tests
Core orchestration (`src/engine/`, `src/models/`, `src/baselines/`) stays 100% Python stdlib-only and defaults to the simulated trigger stub (`src/adapters/pipeline_trigger.py`). To opt into real **Apache Airflow `2.10.5`** dispatch over REST API v1 (`/api/v1`), pass `Orchestrator(..., pipeline_trigger=AirflowTriggerAdapter(...))` and run the isolated reproducible stack (kept separate from the DEAI-05 orchestration PostgreSQL instance on `127.0.0.1:5433`):
```powershell
docker compose -f docker/airflow/docker-compose.yml up -d
$env:DEAI05_AIRFLOW_URL = "http://127.0.0.1:8081"
$env:DEAI05_AIRFLOW_USER = "airflow"
$env:DEAI05_AIRFLOW_PASSWORD = "<demo_or_env_password>"
$env:DEAI05_AIRFLOW_DAG_ID = "deai05_movie_analytics_demo"
.\.venv\Scripts\python -m pytest tests/test_airflow_trigger.py tests/test_airflow_integration.py -v
```
- **Deterministic Idempotency:** `dag_run_id` is pinned directly to `logical_run.run_id`, with `conf` carrying `pipeline_name`, `logical_run_id`, `dataset_versions`, `partition_key`, and `trigger_key`.
- **Verified Conflict & Timeout Reconciliation:** HTTP `409 Conflict` or request timeouts never succeed blindly; `AirflowTriggerAdapter` reads back `GET /api/v1/dags/{dag_id}/dagRuns/{dag_run_id}` and verifies payload equivalence before reconciling `AIRFLOW_DAG_RUN_RECONCILED` (raising `AirflowMetadataConflictError` on mismatch).
- **Acceptance vs. Execution Boundary:** Transitioning `PENDING -> TRIGGERED` records verified Airflow REST API DAG-run acceptance; downstream task scheduling (`queued -> running -> success/failed`) executes asynchronously in Airflow's `LocalExecutor`.
- **Resource Footprint (Docker Desktop on Windows):** Airflow stack consumes ~`1.31 GiB` combined RAM (`airflow-webserver` `902.8 MiB`, `airflow-scheduler` `354.8 MiB`, `airflow-postgres` `56.62 MiB`).
- See [reports/airflow_integration_contract.md](reports/airflow_integration_contract.md) for endpoint contracts, live task log evidence, combined PostgreSQL + Airflow recovery verification, and remaining boundaries.

### End-to-End Vertical Slice Quick-Start (Scenarios A–E)
Run the full five-scenario demonstration (dependency control, replay/stale protection, partition isolation, freshness windows, and PostgreSQL `PENDING` → Airflow crash recovery) from a fresh checkout using simulated `make_event` ingestion + real PostgreSQL + real Apache Airflow `2.10.5`:
```powershell
# 1. Create virtual environment & install PostgreSQL driver
python -m venv .venv
.\.venv\Scripts\pip install -r requirements-postgres.txt pytest

# 2. Start isolated PostgreSQL (127.0.0.1:5433) and Airflow Compose stack (127.0.0.1:8081)
docker run -d --name deai05-pg-test -e POSTGRES_USER=deai05_test -e POSTGRES_PASSWORD=<temp_pw> -e POSTGRES_DB=deai05_test -p 127.0.0.1:5433:5432 postgres:16-alpine
docker compose -f docker/airflow/docker-compose.yml up -d

# 3. Export session credentials & run the vertical-slice demonstration
$env:DEAI05_POSTGRES_DSN = "postgresql://deai05_test:<temp_pw>@127.0.0.1:5433/deai05_test"
$env:DEAI05_AIRFLOW_URL = "http://127.0.0.1:8081"
$env:DEAI05_AIRFLOW_USER = "airflow"
$env:DEAI05_AIRFLOW_PASSWORD = "<airflow_password>"
$env:DEAI05_AIRFLOW_DAG_ID = "deai05_movie_analytics_demo"
.\.venv\Scripts\python vertical_slice_demo.py
```
Outputs sanitized machine-readable and human-readable reports to [reports/vertical_slice_evidence.json](reports/vertical_slice_evidence.json) and [reports/vertical_slice_verification.md](reports/vertical_slice_verification.md) using unique pipeline namespaces per invocation so existing database rows and Airflow DAG-run history are preserved. Legacy offline `python demo.py --config config/movie_analytics.json` remains unchanged.

To reproduce the separate 30-repetition live PostgreSQL + Apache Airflow latency/resource measurements and regenerate audited O2 + live KPI evidence:
```powershell
.\.venv\Scripts\python vertical_slice_demo.py --measure-live-kpis --live-repetitions 30 --live-warmup 3 --live-kpis-out reports/live_vertical_slice_kpis.json
.\.venv\Scripts\python -m src.baselines.benchmark_runner --config config/movie_analytics.json --trials 30 --warmup 5 --seed 42 --storage-mode both --live-kpis-json reports/live_vertical_slice_kpis.json
```

---

## 9. Repository Structure

```
DEAI05-Prototype/
├── .gitignore                      # Exclusion rules for caches, venvs, and runtime state
├── README.md                       # Comprehensive architecture and progress documentation
├── demo.py                         # Generic, configuration-driven offline CLI demonstration
├── vertical_slice_demo.py          # Reproducible end-to-end PostgreSQL + Airflow vertical slice CLI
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
- Implement optional HTTP REST API trigger adapter (`src/adapters/airflow_trigger.py`) for **Apache Airflow `2.10.5`** (`/api/v1/dags/{dag_id}/dagRuns`) with reproducible **Docker Compose** Airflow stack (`docker/airflow/`) and verified PostgreSQL + Airflow live tests, while keeping `pipeline_trigger.py` stub for offline deterministic runs (Completed).
- Implement an event-driven monitoring API (via FastAPI) to expose dependency DAG status.
- Build a **React** web dashboard providing real-time visual DAG monitoring and blocked dependency inspection.
- Package the complete architecture (Kafka + FastAPI + React + Airflow + PostgreSQL) into unified **Docker Compose** service definitions for multi-container deployment.
