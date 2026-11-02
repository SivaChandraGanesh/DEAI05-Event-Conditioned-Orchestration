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

---

## 3. Untested Negative Scenarios (Out of Scope for O2)

The following negative tests from the official DEAI-05 charter (NT-1 through NT-5) have not yet been implemented or tested in the O2 prototype. They are explicitly acknowledged as open gaps to be addressed in subsequent milestones:

1. **NT-1: Concurrent Worker Race Conditions:**
   - *Status:* **Untested.**
   - *Gap:* The current state store (`state_store.py`) and run registry (`run_registry.py`) do not use multi-process file locks or transactional databases. Two concurrent orchestrator instances processing events simultaneously could potentially read stale state and create duplicate runs.
2. **NT-2: Temporal Leakage & Freshness Window Violations:**
   - *Status:* **Untested.**
   - *Gap:* `DatasetEvent.timestamp` is stored as metadata only. The engine does not validate event freshness windows (e.g., rejecting an event timestamped 24 hours in the past) or handle clock skew.
3. **NT-3: Fault Injection & Mid-Write Crash Recovery:**
   - *Status:* **Untested.**
   - *Gap:* No write-ahead log (WAL) or crash-recovery protocol is implemented. A process crash midway through writing `state/pipeline.json` could result in a truncated JSON file.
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
