# DEAI-05: Event-Time and Freshness-Window Semantics Contract

**Status:** Implemented (Engine-Layer Evaluation & Config Support; Legacy `ALL` Orchestration & K3 Standalone Evaluator)  
**Module:** `src/engine/freshness.py`

---

## 1. Time Domains
1. **Event Time (`DatasetEvent.timestamp` / `DatasetState.last_updated`):** When the dataset update occurred at the source producer.
2. **Processing Time:** When `Orchestrator.process()` executes (`time.perf_counter()` is reserved exclusively for KPI-3b processing latency, **never** data age).
3. **Evaluation Time:** Deterministic reference UTC `datetime` supplied via `clock` injection (`Orchestrator(..., clock=...)` or `evaluation_time=...`), defaulting in production to `datetime.now(timezone.utc)` and resolved **once** per evaluation pass so all required datasets share one consistent cutoff.

---

## 2. Timestamp Parsing & UTC Normalization Rules
- Every dataset with an active freshness window requires a **timezone-aware ISO-8601 timestamp** (`+00:00`, `-04:00`, `+05:30`, `Z`, `z`), normalized via `.astimezone(timezone.utc)`.
- **Malformed strings** and **timezone-naive timestamps** (e.g., `"2025-01-01T12:00:00"`, date-only `"2025-01-01"`, non-ISO strings) are **rejected explicitly** with `FreshnessTimestampError(ValueError)`. Timezone-naive strings are never silently assumed to be UTC.
- **Future timestamps** (`dataset_event_time > evaluation_time`, i.e., `age_seconds < 0`) never silently count as fresh; they yield `FreshnessStatus.FUTURE` (`is_fresh=False`), blocking pipeline triggering.
- **Legacy Compatibility:** Pipelines without `freshness_windows_seconds` preserve historical benchmark/fixture behavior unchanged without validating timestamps against real wall clock.

---

## 3. Freshness Window Configuration & Boundary
- Configured optionally via `freshness_windows_seconds: Mapping[str, float]` on `PipelineConfig` and JSON configs:
  - Keys must belong to `required_datasets`.
  - Durations must be finite numeric values strictly `> 0` (booleans, `0`, negatives, `NaN`, and infinity rejected).
  - Stored as an immutable `MappingProxyType` copy (or `None` when unset/`{}`).
- **Inclusive boundary formula:**
  $$\text{age\_seconds} = (\text{evaluation\_time\_utc} - \text{event\_time\_utc}).\text{total\_seconds}()$$
  A `READY` dataset is **fresh** iff $0 \le \text{age\_seconds} \le \text{freshness\_window\_seconds}$.

---

## 4. State Model & Three-Valued Semantics
- Freshness is **derived at evaluation time** rather than overwriting durable `STATUS_READY` on disk when clocks advance; therefore:
  - `accepted_sequence` and `last_event_id` ordering/replay protections remain intact after expiration.
  - A newer valid event (`sequence > accepted_sequence`) restores freshness.
- **Missing vs. Expired vs. Future Diagnostics:**
  - `PipelineDecision` strictly separates `missing_datasets` (absent / `STATUS_MISSING` / failed), `expired_datasets` (`READY` with `age > window`), and `future_datasets` (`READY` with `age < 0`).
- **Kleene Three-Valued Mapping (`evaluator.py`):**
  - Fresh `READY` (or unconfigured `READY`) $\rightarrow$ `TruthValue.TRUE`
  - `MISSING` / absent $\rightarrow$ `TruthValue.UNKNOWN`
  - `EXPIRED` / `FUTURE` $\rightarrow$ `TruthValue.UNKNOWN` (stale/insufficient current fresh evidence; ensures `NOT expired_ds` evaluates to `UNKNOWN`, never creating a spurious negative trigger merely from time passing)
  - Explicit failure status (`CORRUPTED` / `FAILED`) $\rightarrow$ `TruthValue.FALSE`

---

## 5. Crash Recovery & Remaining Limitations
- **Existing `PENDING` runs:** Reconciled to `TRIGGERED` using their persisted identity even if inputs subsequently expired before recovery ran.
- **Missing logical runs (no persisted run):** Startup recovery evaluates freshness and refuses to create a new run from an expired snapshot.
- **Existing `TRIGGERED` runs:** Remain terminal and are never reset upon later expiration.
- **Current Boundaries:** Freshness is pull-evaluated on `process()` / startup recovery / `evaluate_condition()` (no background timer thread or proactive cron expiration); `PollingBaseline`, `benchmark_runner`, and the independent oracle reject freshness-enabled configs until freshness-aware O2 baselines are explicitly scoped; generalized rule dispatch and partition storage remain pending.

