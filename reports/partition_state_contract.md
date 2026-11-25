# DEAI-05: Partition-Aware Event-State, Ordering & Dependency Contract

**Status:** Implemented (Engine Storage, Ordering, `ALL`-Only Orchestration, Recovery, and Standalone $K_3$ Scoping)  
**Configuration Policy:** `partition_mode` (`"UNPARTITIONED"` default or `"SAME_PARTITION"`)

---

## 1. Identity Distinction
1. **Dataset Identity (`dataset_name`):** Logical upstream feed name declared in `PipelineConfig.required_datasets` (e.g., `ratings`, `users`).
2. **Partition Identity (`partition_key`):** Optional opaque slice identifier (`None` for unpartitioned pipelines, or validated non-empty string with no whitespace/control chars such as `"2026-11-25"`). Never inferred silently from timestamp or version strings.
3. **Dataset Version (`version`):** Producer-assigned delivery identifier per `(dataset_name, partition_key)`. Different datasets in the same partition are not required to share identical version strings.
4. **Event Sequence (`sequence`):** Per-`(dataset_name, partition_key)` monotonic counter governing staleness independently for each partition. Backfilling an older partition never regresses another partition's sequence state.
5. **Event Identity (`event_id`):** Deterministic digest of `(dataset_name, version, timestamp)` for unpartitioned events (legacy-compatible) and canonical JSON `[dataset_name, partition_key, version, timestamp]` for partitioned events.
6. **Logical Run Identity (`trigger_key`, `run_id`):** Deterministic run key tying a logical execution to `(pipeline_name, partition_key, sorted trigger_versions)`. Distinct partitions with identical version maps (`ratings=v1, users=v1`) produce distinct `trigger_key` hashes and independent `LogicalRun` records.

---

## 2. Partition Configuration & Storage Contract
- **`UNPARTITIONED` (default):** Events with `partition_key != None` are rejected pre-mutation (`PartitionMismatchError`); state keys remain unpartitioned legacy records.
- **`SAME_PARTITION`:** Every required dataset dependency must be satisfied within the **same** `partition_key`. Unpartitioned events (`partition_key=None`) are rejected pre-mutation.
- **Unambiguous State Storage:** Runtime state uses tuple keys `(dataset_name, partition_key)` inside `Orchestrator` and `InMemoryStorage`, and JSON record lists (`"datasets": [...]` storing optional `"partition_key"`) inside `JsonFileStorage`, avoiding delimiter-based composite string keys. Legacy records without `"partition_key"` deserialize seamlessly with `partition_key=None`.

---

## 3. Event Ordering, Freshness & Future-Time Safety
- **Partition-Isolated Ordering:** `classify_event_against_state()` evaluates against `(dataset_name, partition_key)` only. Lexicographic comparisons on `partition_key` are never used to reject backfills.
- **Partition-Specific Freshness:** Each dataset-partition state checks `0 <= (evaluation_time_utc - event_time_utc) <= freshness_window_seconds` independently.
- **Pre-Mutation Future Timestamp Protection (Task 7 Fix):** In freshness-enabled operation, an incoming `DatasetEvent` with `event_time_utc > evaluation_time_utc` is rejected pre-mutation (`FreshnessTimestampError`) before `accepted_sequence` advancement or storage writes, preventing high-sequence future events from poisoning valid current-time events. Historical persisted `DatasetState` records carrying future timestamps continue evaluating safely as `FreshnessStatus.FUTURE`.

---

## 4. Recovery & Dispatch Boundaries
- **Trigger Adapter:** `trigger_pipeline(pipeline_name, run_id, dataset_versions, partition_key=None)` receives `partition_key` for partitioned runs while keeping 3-argument compatibility for unpartitioned callers.
- **Startup Recovery:** Existing `PENDING` runs recover with their persisted `run_id` and `partition_key`. Missing eligible runs recover independently per observed partition scope; incomplete or expired partitions never trigger or cross-combine across partitions.
- **Remaining Scope Limits:** Arbitrary cross-partition joins, partition retention/compaction, generalized Boolean dispatch (`condition_rule`), freshness/partitioned benchmark parity (`PollingBaseline` / `oracle.py` reject partitioned configs explicitly), and distributed locking remain outside this contract.

