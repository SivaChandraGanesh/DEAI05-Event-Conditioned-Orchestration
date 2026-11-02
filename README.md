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
1. **O1 — Declarative, Configuration-Driven Dependency Engine:** Create a generic orchestration engine that decouples pipeline dependencies from application source code using declarative JSON specifications.
2. **O2 — Event-Conditioned Reactive Triggering & Baseline Evaluation:** Replace periodic polling with event-driven state transitions, validating semantic correctness against an independent oracle and benchmarking evaluation efficiency against polling baselines.
3. **O3 — Flexible Dependency Condition Evaluation:** Support diverse dependency topologies, starting with full synchronization (`ALL`), with planned extensions for partial availability (`ANY`, `QUORUM`) and hierarchical Boolean logic.
4. **O4 — End-to-End Idempotency & Duplicate Suppression:** Ensure reliable execution guarantees by suppressing duplicate arrival events and ensuring single logical run creation through deterministic trigger hashing.
5. **O5 — Distributed Infrastructure Integration (Planned Architecture):** Scale the framework by integrating Apache Kafka for distributed messaging, PostgreSQL for durable transactional state, Apache Airflow for DAG execution, React for visibility, and Docker for reproducible containerization.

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
| `src/models/` | [dataset_event.py](file:///c:/Users/manna/Downloads/DEAI05-Prototype/src/models/dataset_event.py) | Immutable frozen dataclass `DatasetEvent(dataset_name, version, timestamp)`. Validates non-empty fields. |
| `src/models/` | [dataset_state.py](file:///c:/Users/manna/Downloads/DEAI05-Prototype/src/models/dataset_state.py) | Mutable dataclass `DatasetState` tracking `status` (`STATUS_MISSING` / `STATUS_READY`), `version`, and `last_updated`. Includes dict serialization helpers. |
| `src/models/` | [pipeline_config.py](file:///c:/Users/manna/Downloads/DEAI05-Prototype/src/models/pipeline_config.py) | Immutable dataclass `PipelineConfig(pipeline_name, required_datasets, trigger_condition)`. |
| `src/models/` | [pipeline_decision.py](file:///c:/Users/manna/Downloads/DEAI05-Prototype/src/models/pipeline_decision.py) | Immutable dataclass `PipelineDecision(pipeline_name, verdict, missing_datasets, evaluated_at)` with `VERDICT_TRIGGERED` and `VERDICT_BLOCKED`. |
| `src/models/` | [logical_run.py](file:///c:/Users/manna/Downloads/DEAI05-Prototype/src/models/logical_run.py) | Immutable dataclass `LogicalRun(run_id, pipeline_name, triggered_at, trigger_versions)`. |
| `src/models/` | [process_result.py](file:///c:/Users/manna/Downloads/DEAI05-Prototype/src/models/process_result.py) | Dataclass `ProcessResult` unifying event outcomes (`DUPLICATE_EVENT`, `BLOCKED`, `TRIGGERED`). |
| `src/engine/` | [config_loader.py](file:///c:/Users/manna/Downloads/DEAI05-Prototype/src/engine/config_loader.py) | Loads and validates JSON configurations; enforces schema integrity (non-empty names, non-empty dataset arrays, recognized conditions). |
| `src/engine/` | [condition_engine.py](file:///c:/Users/manna/Downloads/DEAI05-Prototype/src/engine/condition_engine.py) | Pure function `evaluate_condition()` executing rule-based condition logic. Extensible `_EVALUATORS` registry. |
| `src/engine/` | [state_store.py](file:///c:/Users/manna/Downloads/DEAI05-Prototype/src/engine/state_store.py) | Manages state persistence to `state/<pipeline>_state.json`. Ensures all required datasets are initialized as `MISSING`. |
| `src/engine/` | [run_registry.py](file:///c:/Users/manna/Downloads/DEAI05-Prototype/src/engine/run_registry.py) | Generates deterministic SHA-256 trigger keys over sorted `dataset=version` pairs; prevents duplicate run creation across restarts. |
| `src/engine/` | [orchestrator.py](file:///c:/Users/manna/Downloads/DEAI05-Prototype/src/engine/orchestrator.py) | Central orchestrator coordinating validation, deduplication, state updates, evaluation, run creation, and trigger invocation. |
| `src/adapters/` | [event_simulator.py](file:///c:/Users/manna/Downloads/DEAI05-Prototype/src/adapters/event_simulator.py) | In-process event factory `make_event(name, version)` with optional deterministic clock injection for testing. |
| `src/adapters/` | [pipeline_trigger.py](file:///c:/Users/manna/Downloads/DEAI05-Prototype/src/adapters/pipeline_trigger.py) | Deterministic simulated adapter returning `"SIMULATED_PIPELINE_TRIGGER"`. |
| `src/baselines/` | [oracle.py](file:///c:/Users/manna/Downloads/DEAI05-Prototype/src/baselines/oracle.py) | Independent ground-truth correctness oracle evaluating expected readiness without shared state. |
| `src/baselines/` | [polling_baseline.py](file:///c:/Users/manna/Downloads/DEAI05-Prototype/src/baselines/polling_baseline.py) | Discrete-event polling simulator modeling periodic sensors across swept intervals ($5\text{s}$ to $300\text{s}$). |
| `src/baselines/` | [benchmark_runner.py](file:///c:/Users/manna/Downloads/DEAI05-Prototype/src/baselines/benchmark_runner.py) | Statistical evaluation harness measuring correctness (KPI-1), duplicate rates (KPI-2), latency (KPI-3), and diagnosis time (KPI-4). |

---

## 5. Dependency Condition Support

The framework condition interface is designed to support arbitrary dependency logic. The current implementation status across condition types is as follows:

| Condition Type | Status | Semantics & Implementation Behavior |
|---|:---:|---|
| **`ALL`** | **Fully Implemented** | Evaluates to `TRIGGERED` if and only if **every** dataset declared in `PipelineConfig.required_datasets` is present in state with `status == STATUS_READY`. Returns `BLOCKED` with an explicit tuple of missing datasets if any are not ready. Implemented in [condition_engine.py:38-66](file:///c:/Users/manna/Downloads/DEAI05-Prototype/src/engine/condition_engine.py#L38-L66). |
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
- **Executable Test Files:** **9** (excluding `tests/__init__.py`)
- **Top-Level Tests Passed:** **199**
- **Parametric Subtests Passed:** **42** (across `test_condition_engine.py` and `test_oracle.py`)
- **Failures:** **0**
- **Skipped:** **0**
- **Warnings:** **0**
- **Execution Time:** ~1.70 seconds

### Benchmark Findings Summary (from 30-Trial Workload Sweep)

Under identical deterministic workloads comparing event-driven dispatch to periodic polling across swept intervals ($\Delta t \in \{5\text{s}, 15\text{s}, 30\text{s}, 60\text{s}, 300\text{s}\}$):
- **KPI-1 (Trigger Correctness):** Both approaches achieved **100.0% semantic agreement** against the independent correctness oracle ([src/baselines/oracle.py](file:///c:/Users/manna/Downloads/DEAI05-Prototype/src/baselines/oracle.py)), producing 0 false triggers and 0 false blocks.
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
2. **Harness Storage Asymmetry:** In the current harness, `EventDrivenBaseline` writes state and run files to disk via the real orchestrator, whereas `PollingBaseline` operates purely in an in-memory dictionary. Because of this asymmetry, physical wall-clock execution times (~5.5ms for event-driven vs. ~0.16ms for polling) and hardware CPU measurements cannot be fairly compared.
3. **No Hardware Resource Claims:** The project claims efficiency gains strictly in terms of **algorithmic evaluation count reduction**, not physical CPU or RAM reductions on the local host.
4. **Single-Node Execution:** The 0.0% duplicate-run rate was verified under sequential in-process execution and does not claim concurrent multi-worker idempotency.

---

## 7. Known Limitations

The current prototype is designed to prove the core orchestration mechanism. The following limitations are explicitly recognized:

1. **Non-Atomic File Persistence:** State persistence in `state_store.py` and `run_registry.py` is implemented via `Path.write_text()`. It overwrites existing files in place without atomic temporary-file renaming (`os.replace`) or `fsync()`. An unhandled crash during write could result in a corrupted JSON file.
2. **No Concurrency Protection:** The prototype does not implement multi-process file locking (e.g. `fcntl` or `msvcrt`) or database transactions. Concurrent orchestrator processes accessing the same state directory would face race conditions.
3. **Lack of Version Monotonicity:** Dataset versions are treated as opaque strings (`"v1"`, `"v2"`). If an older version arrives after a newer version (e.g. `v2` followed by `v1`), the engine does not reject the older version and will overwrite the state version to `v1` (though the SHA-256 run registry prevents duplicate runs for previously triggered sets).
4. **No Version Freshness / TTL:** Event timestamps are recorded as informational metadata; there is no automatic expiration or time-to-live (TTL) for ready states.
5. **Simulated Adapters:** Ingestion is performed via in-memory simulation (`make_event`), and pipeline execution is stubbed (`"SIMULATED_PIPELINE_TRIGGER"`).
6. **No Distributed Infrastructure:** Apache Kafka, PostgreSQL, Apache Airflow, React, and Docker are **not yet integrated**.
7. **CLI-Only Interface:** System monitoring is currently available solely via terminal stdout printouts.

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
Execute all 199 unit, integration, and benchmark tests:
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
│   │   └── state_store.py          # Local JSON dataset state persistence manager
│   └── models/                     # Immutable data contracts and models
│       ├── __init__.py             # Public re-exports
│       ├── dataset_event.py        # DatasetEvent dataclass
│       ├── dataset_state.py        # DatasetState dataclass & readiness status constants
│       ├── logical_run.py          # LogicalRun dataclass
│       ├── pipeline_config.py      # PipelineConfig dataclass
│       ├── pipeline_decision.py    # PipelineDecision dataclass & verdict constants
│       └── process_result.py       # ProcessResult envelope
├── state/                          # Local JSON state directory (runtime files gitignored)
│   └── .gitkeep
└── tests/                          # Automated test suite (199 tests, 42 subtests)
    ├── __init__.py
    ├── test_benchmark.py           # Benchmark harness and statistical distribution tests
    ├── test_condition_engine.py    # Pure ALL-condition engine unit tests
    ├── test_config_loader.py       # Configuration loading and schema validation tests
    ├── test_event_simulator.py     # Event adapter and clock injection tests
    ├── test_oracle.py              # Independent correctness oracle verification tests
    ├── test_orchestrator.py        # End-to-end event flow, duplicate, and trigger tests
    ├── test_polling_baseline.py    # Comparative polling baseline and boundary timing tests
    ├── test_run_registry.py        # Trigger-key derivation and run registry tests
    └── test_state_store.py         # State store persistence and recovery tests
```

---

## 10. Future Development Roadmap

The project is structured around progressive milestones moving from the verified prototype to a distributed, production-grade orchestration platform:

### Phase 1: Robust Local Core (Immediate Next Steps)
- Implement atomic file writes using temporary file creation and `os.replace()` in `state_store.py` and `run_registry.py`.
- Add file-level locking (`msvcrt` on Windows / `fcntl` on POSIX) to protect local JSON files against concurrent process corruption.
- Implement version history tracking and reject out-of-order older versions.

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
