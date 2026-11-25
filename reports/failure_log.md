# DEAI-05 Structured Failure and Error-Handling Log (O2 Evidence)

> **Document Version:** 1.0.0  
> **Evaluation Milestone:** Objective O2 (Baseline Orchestration, Negative Tests & Guardrails)  
> **Source of Truth:** Automated Test Suite (`tests/test_*.py`)  

---

## 1. Purpose & Scope

This artifact establishes the formal **Failure and Error-Handling Log** required under capstone Objective O2 and deliverable D2. It documents:
1. **Verified Negative Behaviors:** Error handling, input validation, and failure prevention verified by automated passing unit tests in the codebase.
2. **Untested Negative Scenarios:** Negative tests specified in the capstone charter (NT-1 through NT-5) that remain out-of-scope for the O2 prototype and are slated for subsequent development milestones.

---

## 2. Verified Negative & Error-Handling Behaviors

The table below catalogs every negative test condition verified by passing automated unit tests.

| Failure Category | Trigger Condition | Expected System Response | State Invariant Preserved | Test Identification |
|---|---|---|---|---|
| **Unknown Dataset Identity** | Event arrives for a dataset not declared in `PipelineConfig.required_datasets`. | Raises `UnknownDatasetError` with pipeline name and configured dataset list. | In-memory and persisted JSON state stores remain unmodified; no spurious datasets added. | `test_orchestrator.py::<br>TestOrchestratorUnknownDataset::<br>test_unknown_dataset_raises_unknown_dataset_error` |
| **Duplicate Event Replay** | Identical `(dataset_name, version)` arrives after being previously applied. | Returns `ProcessResult(outcome="DUPLICATE_EVENT")`; no condition evaluation is invoked. | Dataset state remains `READY` with original timestamp; no duplicate logical run created. | `test_orchestrator.py::<br>TestDuplicateEventHandling::<br>test_exact_replay_is_detected_as_duplicate` |
| **Duplicate Replay After Restart** | Duplicate event arrives after orchestrator is reloaded from disk. | Detects duplicate from reloaded state store; suppresses re-trigger. | Persistent state and run registry remain unchanged across restarts. | `test_orchestrator.py::<br>TestDuplicateEventHandling::<br>test_duplicate_detection_survives_restart` |
| **Missing Config File** | Non-existent path provided to `load_pipeline_config()`. | Raises `FileNotFoundError` with path in message. | Process fails fast before allocating state resources. | `test_config_loader.py::<br>TestLoadPipelineConfigErrors::<br>test_missing_file_raises_file_not_found_error` |
| **Malformed JSON Config** | Syntax error in configuration file (e.g., trailing comma, unmatched braces). | Raises `ConfigParseError` wrapping standard `json.JSONDecodeError`. | No partial or corrupt configuration is initialized. | `test_config_loader.py::<br>TestLoadPipelineConfigErrors::<br>test_invalid_json_raises_config_parse_error` |
| **Missing Pipeline Name** | Config JSON missing `"pipeline_name"` or provides empty string. | Raises `ConfigValidationError` specifying `"pipeline_name"` must be non-empty. | Config rejected at load boundary. | `test_config_loader.py::<br>TestLoadPipelineConfigErrors::<br>test_missing_pipeline_name_raises_config_validation_error` |
| **Empty Required Datasets** | Config JSON has empty array `"required_datasets": []` or key missing. | Raises `ConfigValidationError` specifying at least one required dataset needed. | Empty dependency pipelines are prevented. | `test_config_loader.py::<br>TestLoadPipelineConfigErrors::<br>test_empty_required_datasets_raises_config_validation_error` |
| **Missing Trigger Condition** | Config JSON missing `"trigger_condition"` or empty string. | Raises `ConfigValidationError` specifying condition must be provided. | Ambiguous evaluation rules prevented. | `test_config_loader.py::<br>TestLoadPipelineConfigErrors::<br>test_missing_trigger_condition_raises_config_validation_error` |
| **Unsupported Condition Type** | Config specifies unimplemented condition (e.g., `"ANY"`, `"QUORUM"`). | Raises `UnsupportedConditionError` listing currently supported conditions (`["ALL"]`). | Engine prevents execution of unsupported logic. | `test_condition_engine.py::<br>TestUnsupportedCondition::<br>test_unknown_condition_raises_unsupported_condition_error` |
| **Empty Event Field** | Attempting to create `DatasetEvent` with empty `dataset_name`, `version`, or `timestamp`. | Raises `ValueError` in `DatasetEvent.__post_init__`. | Malformed event records are rejected before entering the engine. | `test_event_simulator.py::<br>TestMakeEvent::<br>test_empty_dataset_name_raises_value_error` |
| **Invalid Polling Interval** | Initializing `PollingBaseline` with $\le 0$ interval (e.g. $0\text{s}$, $-5\text{s}$). | Raises `ValueError` specifying polling interval must be strictly positive. | Infinite loops or negative time progressions are rejected at construction. | `test_polling_baseline.py::<br>TestPollingBaselineUnit::<br>test_invalid_polling_interval_raises_value_error` |
| **Atomic State Write Failure** | Mid-write failure / `os.replace` error during state persistence. | Raises `StateStoreError`; cleans up `.tmp` file; leaves original state file unmodified. | Pre-existing state file is preserved byte-for-byte; no truncated JSON is visible. | `test_state_store.py::<br>TestAtomicStatePersistence::<br>test_existing_state_preserved_when_replacement_fails` |
| **Atomic Run Registry Write Failure** | Mid-write failure / `os.replace` error during run registry save. | Raises `RunRegistryError`; cleans up `.tmp` file; preserves prior registry. | Pre-existing run registry file is preserved; no corrupted JSON runs. | `test_run_registry.py::<br>TestAtomicRunRegistryPersistence::<br>test_existing_runs_preserved_when_replacement_fails` |
| **Stale Out-of-Order Event** | Lower sequence number event arrives after newer sequence already accepted. | Returns `ProcessResult(outcome="STALE_EVENT")`; suppresses trigger and state update. | Accepted higher sequence version and timestamp remain untouched; no obsolete run created. | `test_bugs.py::<br>TestVersionOrderingAndCrashBugs::<br>test_older_version_does_not_trigger` |
| **Crash Before Run Creation** | Final event persists READY state, but crash occurs before `create_run` records run. | On restart, redelivery of accepted event identifies missing run, creating it idempotently. | Exactly one logical run created; repeated redeliveries return `DUPLICATE_EVENT`. | `tests/test_bugs.py::<br>test_crash_does_not_lose_run`, `tests/test_crash_recovery.py` |
| **Failure Before Adapter Completion** | Logical run persisted in `PENDING` status, but external trigger adapter fails. | Run remains `PENDING` on disk; reconciled on restart or subsequent redelivery with identical `run_id`. | External adapter receives original run_id as idempotency key; run transitions to `TRIGGERED`. | `tests/test_crash_recovery.py::<br>test_5_failure_after_run_persistence_before_adapter_completion` |
| **Failed State Save Prevents Run** | `save_state` fails with `StateStoreError` during event processing. | Exception bubbles up; candidate in-memory state is discarded; no logical run is created. | In-memory and disk states stay in sync; no orphan runs without persisted ready states. | `tests/test_crash_recovery.py::<br>test_8_failed_state_persistence_does_not_silently_create_logical_run` |
| **Replay After Trigger** | Complete workload replayed after successful pipeline trigger. | Detects duplicate events via sequence/event_id; returns `DUPLICATE_EVENT` for all events. | Initial triggered run and accepted states remain unmodified; zero duplicate runs created. | `tests/test_benchmark.py::<br>TestDeterministicScenarios::<br>test_replay_after_trigger_pattern`,<br>`tests/test_oracle.py::<br>TestOracleWorkloadEvaluation::<br>test_replay_after_trigger_suppressed` |
| **Mid-Trace Crash & Recovery** | Process crashes midway through dataset arrival sequence; restarted from disk. | Reloads partial state from disk; remaining arrivals complete condition and trigger run. | State transitions cleanly from partial to READY; exactly one run triggered; no run lost. | `tests/test_benchmark.py::<br>TestBenchmarkRunnerScenarios::<br>test_benchmark_scenario_crash_restart_polling_not_measured`,<br>`tests/test_storage.py::<br>TestStorageAbstraction::<br>test_crash_recovery_works_in_durable_storage_mode` |
| **Ephemeral Memory Crash Rejection** | Process restart attempted when using `InMemoryStorage`. | Explicitly rejected as `NOT_MEASURED` with reason explaining memory volatility. | System never falsely reports volatile memory as surviving process crash. | `tests/test_storage.py::<br>TestStorageAbstraction::<br>test_unsupported_restart_combinations_not_misrepresented` |
| **In-Memory State Mutation Bleed** | Caller mutates returned or saved `DatasetState` in memory. | Defensive deep copies (`DatasetState.from_dict(v.to_dict())`) isolate internal store. | Internal storage state remains completely unmutated; no shared state between runs. | `tests/test_storage.py::<br>TestStorageAbstraction::<br>test_in_memory_storage_round_trip`,<br>`tests/test_storage.py::<br>test_independent_memory_storage_instances_do_not_leak_state` |
| **Duplicate / Stale Latency Exclusion** | Duplicate or stale event arrives and is rejected. | Rejection latency recorded on `ProcessResult.processing_latency_ms`; excluded from trigger latency sample population. | Trigger latency sample population reflects only genuine condition-satisfying triggers. | `tests/test_processing_latency.py::<br>TestProcessingLatency::<br>test_duplicate_and_stale_measurement_policy` |
| **Recovery Latency Isolation** | Process recovers pending run or missing run following restart. | Result flagged with `is_recovery=True`; excluded from ordinary event-to-trigger latency population. | Ordinary trigger latency is not contaminated by startup reconciliation overhead. | `tests/test_processing_latency.py::<br>TestProcessingLatency::<br>test_recovery_latency_not_mixed_into_ordinary_trigger_latency` |
| **Empty / Single-Sample Percentile Robustness** | Empty list or single sample passed to percentile or distribution calculators. | Gracefully returns 0.0 for empty or exact sample value without ZeroDivisionError or index faults. | Statistical calculations preserve $p50 \le p95 \le p99$ invariant without fabricated values. | `tests/test_processing_latency.py::<br>TestProcessingLatency::<br>test_empty_and_single_sample_percentile_behavior`,<br>`test_percentile_ordering_invariant` |
| **Empty KPI-3b Null Serialization** | Latency distribution computed on empty sample population with `allow_none=True`. | Emits `status="NOT_MEASURED"`, `sample_count=0`, and `None` (`null` in JSON) for percentiles; rendered as `NOT MEASURED` in reports. | Avoids fabricating zero or non-existent latency metrics; preserves explicit missingness. | `tests/test_processing_latency.py::<br>TestProcessingLatency::<br>test_empty_kpi3b_result_and_json_serialization` |

---

## 3. Untested Negative Scenarios (Out of Scope for O2)

The following negative tests from the official DEAI-05 charter (NT-1 through NT-5) have not yet been implemented or tested in the O2 prototype. They are explicitly acknowledged as open gaps to be addressed in subsequent milestones:

1. **NT-1: Concurrent Worker Race Conditions:**
   - *Status:* **Untested.**
   - *Gap:* The current state store (`state_store.py`) and run registry (`run_registry.py`) do not use multi-process file locks or transactional databases. Two concurrent orchestrator instances processing events simultaneously could potentially read stale state and create duplicate runs.
2. **NT-2: Temporal Leakage & Freshness Window Violations:**
   - *Status:* **Untested.**
   - *Gap:* `DatasetEvent.timestamp` is stored as metadata only. The engine does not validate event freshness windows (e.g., rejecting an event timestamped 24 hours in the past) or handle clock skew.
3. **NT-3: Multi-File Distributed Crash Consistency:**
   - *Status:* **Partially Verified (Local Atomic Persistence & Restart Recovery Implemented).**
   - *Evidence:* Single-file writes in `state_store.py` and `run_registry.py` are atomic via temporary files, `fsync()`, and `os.replace()`. Restart recovery handles mid-cycle crashes before run persistence and before adapter completion (reconciling `PENDING` runs).
   - *Remaining Gap:* The system does not provide a multi-file cross-entity transaction (such as a database WAL or two-phase commit) spanning both `*_state.json` and `*_runs.json` simultaneously. If an unhandled crash or kill happens between `save_state` and `create_run`, recovery relies on redelivery of an accepted event or explicit reconciliation, rather than an automatic transaction rollback. Furthermore, external adapter execution uncertainty remains subject to downstream idempotency key deduplication.
4. **NT-4: Sensitive Evidence Exposure & Access Control:**
   - *Status:* **Untested.**
   - *Gap:* State files and run registries are plain unencrypted JSON files with no role-based access control (RBAC) or governance checks.
5. **NT-5: Downstream Schema Evolution & Column Corruption:**
   - *Status:* **Untested.**
   - *Gap:* The orchestrator operates strictly at the metadata level (dataset identity and opaque version strings). It does not inspect CSV schemas or detect column type drift.

---

## 4. Maintenance & Audit Protocol

- Whenever a new negative test is implemented (e.g., under O3 for ANY conditions or O5 for fault injection), this log must be updated with the exact test function name and state invariant verification.
- Untested items must never be marked as verified without corresponding automated test evidence in `tests/`.
