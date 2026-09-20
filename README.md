# Event-Conditioned Data Pipeline Trigger and Dependency Orchestration Framework

**B.Tech Capstone Project — Initial Prototype**

## 1. Project Purpose

Data pipelines often depend on multiple datasets that arrive or get updated at different, unpredictable times. This framework provides a **configuration-driven orchestration engine** that:

1. Receives dataset update events.
2. Maintains the current state of each required dataset.
3. Evaluates a configurable trigger condition against those dependency states.
4. Decides whether the pipeline should remain **BLOCKED** or become **TRIGGERED**.
5. Creates an idempotent logical pipeline run when triggered.

A company configures **pipeline name**, **required dataset identities**, and **trigger condition**. The engine handles the rest:

```
dataset event → state update → dependency evaluation → trigger decision → pipeline run
```

## 2. Initial Prototype Scope

This prototype proves the **core mechanism only**:

| Capability | Status |
|---|---|
| Python orchestration engine | ✅ Implemented |
| Deterministic in-process event simulator | ✅ Implemented |
| JSON-file state persistence | ✅ Implemented |
| CLI demonstration | ✅ Implemented |
| `ALL` trigger condition | ✅ Implemented |
| Idempotent run creation | ✅ Implemented |
| Duplicate-event detection | ✅ Implemented |
| Apache Kafka | ⏳ Deferred |
| Apache Airflow | ⏳ Deferred |
| PostgreSQL state store | ⏳ Deferred |
| React dashboard | ⏳ Deferred |
| Docker/Kubernetes | ⏳ Deferred |

## 3. Configuration-Driven Architecture

Pipeline configurations are defined in JSON files under `config/`. The engine reads these at startup and uses them to determine required datasets and trigger conditions. **No dataset identity is hard-coded in the engine logic.**

We store pipeline configuration strictly in JSON (e.g. `config/movie_analytics.json` or `config/banking_fraud.json`).

```json
{
    "pipeline_name": "movie_analytics",
    "required_datasets": [
        "users",
        "watch_history",
        "ratings"
    ],
    "trigger_condition": "ALL"
}
```

The orchestration engine dynamically reads this configuration. This ensures that the identical orchestration engine logic can run different pipelines (e.g. a movie pipeline, a banking fraud pipeline) simply by pointing it to a different configuration. No movie-specific or banking-specific datasets are hard-coded in the Python source code.

The condition engine is designed to be **generic and extensible** — the `ALL` evaluator does not reference specific dataset names. Future conditions (`ANY`, quorum, nested Boolean) will plug into the same interface.

* **Generic & Config-Driven:** Required datasets and trigger conditions are defined in JSON, not hard-coded in Python.
* **Separation of concerns:** Event ingestion, dependency tracking, condition evaluation, and trigger execution are strictly decoupled.
* **Idempotency:** A deterministic logical run registry prevents duplicate triggers for the same configuration and dataset versions.

## 4. Event → State → Condition → Decision Flow

```
┌──────────────────┐
│  Dataset Event   │  (dataset_name, version, timestamp)
└────────┬─────────┘
         │
         ▼
┌──────────────────┐
│  State Manager   │  Update dataset state: MISSING → READY
│  (JSON files)    │  Detect duplicate events (same dataset + version)
└────────┬─────────┘
         │
         ▼
┌──────────────────┐
│ Condition Engine │  Evaluate trigger condition against current states
│  (ALL evaluator) │  Returns: TRIGGERED or BLOCKED + missing list
└────────┬─────────┘
         │
         ▼
┌──────────────────┐
│ Trigger Adapter  │  If TRIGGERED → create one logical run (idempotent)
│  (simulated)     │  If BLOCKED → log missing dependencies
└──────────────────┘
```

## 5. Movie Analytics Example

**Pipeline:** `movie_analytics`
**Required datasets:** `users`, `watch_history`, `ratings`
**Condition:** `ALL` (every dataset must be READY)

### Demonstration Walkthrough

**Step 1 — `users` arrives:**
```
users        = READY
watch_history = MISSING
ratings      = MISSING
→ BLOCKED: watch_history, ratings are missing
```

**Step 2 — `watch_history` arrives:**
```
users        = READY
watch_history = READY
ratings      = MISSING
→ BLOCKED: ratings is missing
```

**Step 3 — `ratings` arrives:**
```
users        = READY
watch_history = READY
ratings      = READY
→ ALL condition = TRUE
→ TRIGGERED
→ Logical run ID created (e.g., run-a1b2c3d4)
```

**Step 4 — Replay the same `ratings` event (same version):**
```
→ Duplicate event detected
→ Ignored — no state change, no new run created
```

## 6. Duplicate-Event and Idempotency Behavior

- Each event carries a **dataset name** and a **version identifier**.
- The state manager tracks the last-seen version for each dataset.
- If an incoming event matches the already-recorded version for that dataset, it is **silently ignored**.
- Once a pipeline transitions to TRIGGERED and a logical run is created, **the same trigger condition evaluation will not produce a second run** for the same set of dependency versions.

**Important:** Deduplication is based on event metadata (dataset name + version), **not** on file content inspection. The engine does not read, hash, or analyze CSV contents.

## 7. What Is Implemented Now

- Project directory structure with clear separation of concerns.
- Pipeline configuration schema (`config/`).
- Placeholder structure for engine, adapters, and models (`src/`).
- Sample dataset CSV files (`datasets/`) as arrival artifacts only.
- Runtime state directory (`state/`) for JSON persistence.
- This README documenting scope and architecture.

## 8. What Is Intentionally Deferred

The following are **planned for later objectives** and are deliberately excluded from this initial prototype:

| Feature | Reason for Deferral |
|---|---|
| `ANY` / quorum / nested Boolean conditions | Only `ALL` needed to prove core mechanism |
| Apache Kafka event bus | Simulated with deterministic in-process events first |
| Apache Airflow integration | Simulated with a stub trigger adapter first |
| PostgreSQL state persistence | JSON files sufficient for prototype |
| React monitoring dashboard | CLI demonstration sufficient for prototype |
| Docker / Docker Compose | Local execution sufficient for prototype |
| Kubernetes deployment | Not needed until production readiness |
| Dependency visualization | Not needed to prove core mechanism |
| Dry-run / replay / reconciliation | Future robustness features |
| Lineage tracking | Future observability feature |
| Fault injection testing | Future reliability feature |
| Authentication / authorization | Not applicable to local prototype |
| Cloud deployment | Local-first development |

## Project Structure

```
DEAI05-Prototype/
├── README.md
├── config/
│   └── movie_analytics.json        # Pipeline configuration
├── datasets/
│   ├── users.csv                   # Sample dataset artifact
│   ├── watch_history.csv           # Sample dataset artifact
│   └── ratings.csv                 # Sample dataset artifact
├── src/
│   ├── __init__.py
│   ├── engine/
│   │   ├── __init__.py
│   │   ├── config_loader.py        # JSON config → PipelineConfig
│   │   └── state_store.py          # initialize / load / save dataset states
│   ├── adapters/
│   │   └── __init__.py             # (event simulator & trigger adapter — next step)
│   └── models/
│       ├── __init__.py             # Public re-exports
│       ├── pipeline_config.py      # PipelineConfig dataclass
│       ├── dataset_event.py        # DatasetEvent dataclass
│       ├── dataset_state.py        # DatasetState + STATUS_* sentinels
│       ├── pipeline_decision.py    # PipelineDecision + VERDICT_* sentinels
│       └── logical_run.py          # LogicalRun dataclass
├── tests/
│   ├── __init__.py
│   ├── test_config_loader.py       # 18 tests: config loading & validation
│   └── test_state_store.py         # 19 tests: state persistence & DatasetState
└── state/                          # Runtime JSON state (gitignored)
    └── .gitkeep
```

---

## Step 2 — Configuration & Data-Model Foundation *(implemented)*

This step made the prototype configuration-driven and established all core data structures.

### What was added

| File | Purpose |
|---|---|
| `src/models/pipeline_config.py` | Immutable `PipelineConfig` dataclass (name, required datasets, condition) |
| `src/models/dataset_event.py` | Immutable `DatasetEvent` dataclass (name, version, timestamp) |
| `src/models/dataset_state.py` | Mutable `DatasetState` dataclass with `STATUS_MISSING`/`STATUS_READY` sentinels and JSON round-trip helpers |
| `src/models/pipeline_decision.py` | Immutable `PipelineDecision` dataclass with `VERDICT_TRIGGERED`/`VERDICT_BLOCKED` sentinels |
| `src/models/logical_run.py` | Immutable `LogicalRun` dataclass for idempotency records |
| `src/engine/config_loader.py` | Reads & validates a pipeline JSON file; returns `PipelineConfig`; raises `ConfigurationError` with clear messages |
| `src/engine/state_store.py` | `initialize_state` / `load_state` / `save_state` against `state/<pipeline>_state.json`; all required datasets always represented |
| `tests/test_config_loader.py` | 18 unit tests covering happy-path, all error cases, whitespace handling, and the real `movie_analytics.json` |
| `tests/test_state_store.py` | 19 unit tests covering round-trip persistence, missing-file handling, config expansion, and the Movie Analytics scenario |

### Test result

```
Ran 37 tests in 0.217s
OK
```

### Key design decisions

- **Standard library only** — `json`, `pathlib`, `dataclasses`, `datetime`, `unittest`, `tempfile`.

---

## Step 3 — ALL-Condition Evaluation Engine *(implemented)*

### What was added

| File | Purpose |
|---|---|
| `src/engine/condition_engine.py` | Pure `evaluate_condition()` function + `_EVALUATORS` registry + `UnsupportedConditionError` |
| `tests/test_condition_engine.py` | 24 tests across 5 test classes |

### How the algorithm works

1. **Look up the evaluator** for the configured condition type (`"ALL"`) in the `_EVALUATORS` registry. Raise `UnsupportedConditionError` immediately if the condition is unknown.
2. **Iterate the required datasets** declared in `PipelineConfig` (not in states, not hard-coded). For each one, check whether a `DatasetState` with `status == READY` exists. A dataset absent from the state dict is treated as `MISSING`.
3. Collect every dataset that is **not** READY into a `missing` list.
4. If `missing` is non-empty → return `PipelineDecision(verdict=BLOCKED, missing_datasets=tuple(missing), …)`.
5. If `missing` is empty → return `PipelineDecision(verdict=TRIGGERED, missing_datasets=(), …)`.
6. Extra datasets in the state dict (not in the config) are **silently ignored**.
7. The function is **pure** — it reads nothing from disk and writes nothing. No side effects.

### Test result

```
Ran 61 tests in 0.239s
OK
```

### Movie Analytics example (users + watch_history + ratings, condition=ALL)

| Event received | users | watch_history | ratings | Decision |
|---|---|---|---|---|
| `users` arrives | READY | MISSING | MISSING | **BLOCKED** — `watch_history, ratings` missing |
| `watch_history` arrives | READY | READY | MISSING | **BLOCKED** — `ratings` missing |
| `ratings` arrives | READY | READY | READY | **TRIGGERED** — all READY |
| Same states re-evaluated | READY | READY | READY | **TRIGGERED** — evaluation is pure/idempotent |

---

## Step 4 — Event Simulator, Orchestrator & Demo *(implemented)*

### What was added

| File | Purpose |
|---|---|
| `src/adapters/event_simulator.py` | `make_event(name, version)` — deterministic in-process event factory; no Kafka, no file watching |
| `src/engine/orchestrator.py` | `Orchestrator.process(event)` — wires event validation → state update → persist → condition evaluation |
| `tests/test_orchestrator.py` | 27 tests across 6 test classes covering the full event→decision flow |
| `demo.py` | Self-contained CLI demonstration of the three-step Movie Analytics scenario |

### Event → state → condition flow

```
make_event("ratings", "v1")
      │
      ▼
Orchestrator.process(event)
  ├─ 1. _validate_dataset()   — reject if not in PipelineConfig.required_datasets
  ├─ 2. _mark_ready()         — update in-memory DatasetState to READY + version
  ├─ 3. save_state()          — persist all states to state/movie_analytics_state.json
  └─ 4. evaluate_condition()  — run ALL evaluator → PipelineDecision
             │
             ├─ BLOCKED  → missing_datasets = ("ratings",)  [example]
             └─ TRIGGERED → missing_datasets = ()
```

### Demo output (excerpt)

```
Step 1  EVENT: users  version=v1
  STATE:  users=READY  watch_history=MISSING  ratings=MISSING
  DECISION: BLOCKED — waiting for [ratings, watch_history]

Step 2  EVENT: watch_history  version=v1
  STATE:  users=READY  watch_history=READY  ratings=MISSING
  DECISION: BLOCKED — waiting for [ratings]

Step 3  EVENT: ratings  version=v1
  STATE:  users=READY  watch_history=READY  ratings=READY
  DECISION: TRIGGERED
```

### Test result

```
Ran 88 tests in 0.278s
OK
```
*(61 existing + 27 new — zero regressions)*

---

## Step 5 — Duplicate-Event Handling & Idempotent Run Creation *(implemented)*

### What was added

| File | Action |
|---|---|
| `src/engine/run_registry.py` | `RunRegistry` + `build_trigger_key()` — deterministic SHA-256 trigger key + persistent LogicalRun store |
| `src/models/process_result.py` | `ProcessResult` — unified result envelope: `DUPLICATE_EVENT` / `BLOCKED` / `TRIGGERED` |
| `src/engine/orchestrator.py` | Updated — full 6-step flow with duplicate detection and idempotency check |
| `tests/test_orchestrator.py` | Updated — all old tests adapted + new A–H idempotency / duplicate tests |
| `tests/test_run_registry.py` | New — 26 unit tests for trigger-key derivation and run registry |
| `demo.py` | Updated — 5-step demo including duplicate and new-version steps |

### Duplicate-event handling

A duplicate event is identified by the pair `(dataset_name, version)`.

```
ratings v1  → first arrival  → state updated → condition evaluated
ratings v1  → replay         → DUPLICATE_EVENT (state unchanged, no run)
ratings v2  → new version    → processed normally
```

Detection logic is in `Orchestrator._is_duplicate_event()`:

```python
existing.is_ready() and existing.version == event.version
```

Because dataset state is loaded from disk at construction time, duplicate
detection survives program restarts.

### Idempotent logical-run creation

When the ALL condition is TRIGGERED, a deterministic **trigger key** is derived:

```
SHA-256( pipeline_name | dataset1=version1 | dataset2=version2 | ... )
```

Datasets are sorted alphabetically so the key is order-independent.  The same
pipeline + same dataset versions always produce the **same** 64-character hex key.

```
users=v1, watch_history=v1, ratings=v1  → trigger_key = 4a2f...
users=v1, watch_history=v1, ratings=v2  → trigger_key = 9c8b...  (new key, new run)
```

The `RunRegistry` maps `trigger_key → LogicalRun` in `state/<pipeline>_runs.json`.
Before creating a run, the orchestrator checks the registry — if the key already
exists, no second run is created.

### Why this is different from CSV-content deduplication

| This framework detects | NOT |
|---|---|
| Same **event metadata** (dataset name + version) replayed | Duplicate rows inside a CSV |
| Same **dataset-version combination** triggering again | Duplicate data content in a file |
| Same **trigger key** (pipeline + all versions) → same run | Identical file hashes |

Dataset identity and version come exclusively from event metadata and pipeline
configuration.  The CSV files are never opened, read, or hashed.

### Run registry JSON (example)

```json
{
  "pipeline_name": "movie_analytics",
  "runs": [
    {
      "run_id": "1da29283de5f",
      "pipeline_name": "movie_analytics",
      "triggered_at": "2026-09-14T...",
      "trigger_versions": { "ratings": "v1", "users": "v1", "watch_history": "v1" },
      "trigger_key": "4a2f..."
    }
  ]
}
```

### Demo steps

| Step | Event | Outcome | Runs |
|---|---|---|---|
| 1 | `users v1` | BLOCKED — `ratings, watch_history` missing | 0 |
| 2 | `watch_history v1` | BLOCKED — `ratings` missing | 0 |
| 3 | `ratings v1` | TRIGGERED — run CREATED | 1 |
| 4 | `ratings v1` | DUPLICATE_EVENT — ignored | 1 |
| 5 | `ratings v2` | TRIGGERED — new version, new run CREATED | 2 |

### Test result

```
Ran 133 tests in 0.448s
OK
```
*(88 existing + 45 new — zero regressions)*

---

## Step 6 — Simulated Pipeline Trigger *(implemented)*

### What was added

| File | Action |
|---|---|
| `src/adapters/pipeline_trigger.py` | **New** — `trigger_pipeline()` function |
| `src/models/process_result.py` | Updated — Added `pipeline_trigger_result` field |
| `src/engine/orchestrator.py` | Updated — calls trigger adapter for new runs |
| `demo.py` | Updated — displays trigger result |
| `tests/test_orchestrator.py` | Updated — 5 new tests for the simulated trigger |

### Simulated trigger approach
The orchestrator now invokes `trigger_pipeline(pipeline_name, run_id, dataset_versions)` ONLY when a **new** logical run is created (`run_was_new=True`).

If the outcome is `BLOCKED`, `DUPLICATE_EVENT`, or if an `EXISTING` logical run was found, the trigger is completely skipped. 
The prototype intentionally uses a simulated adapter returning `"SIMULATED_PIPELINE_TRIGGER"`. 
Real Apache Airflow integration, Kafka consumption, and PostgreSQL tracking are explicitly reserved for future objectives and are not implemented here. 

### Demo steps (Updated)

| Step | Event | Outcome | Runs | Trigger |
|---|---|---|---|---|
| 1..N-1 | `dataset_name v1` | BLOCKED | 0 | - |
| N | `last_dataset v1` | TRIGGERED — run CREATED | 1 | SIMULATED_PIPELINE_TRIGGER |
| N+1 | `last_dataset v1` | DUPLICATE_EVENT — ignored | 1 | - |
| N+2 | `last_dataset v2` | TRIGGERED — new version, new run CREATED | 2 | SIMULATED_PIPELINE_TRIGGER |
