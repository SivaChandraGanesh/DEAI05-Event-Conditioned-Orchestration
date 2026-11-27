# DEAI-05: Objective O1 Engineering Contract (Semester VII)

**Project:** Event-Conditioned Data Pipeline Trigger and Dependency Orchestration Framework Using Python, Apache Kafka and Apache Airflow  
**Objective:** O1 — Declarative Trigger-Expression Language, Three-Valued Evaluation & Event-State / Partition / Freshness Semantics  
**Branch:** `feature/rule-language`  
**Status:** Core local rule language, K3 evaluator, freshness windows, partition isolation, and `ALL`-equivalent runtime execution implemented in Python stdlib; generalized Boolean dispatch (`ANY` / `AT_LEAST` / `OR` / `NOT`) and non-code O1 artifacts remain pending.

---

## 1. Trigger-Expression Syntax & EBNF Reference
- Formal EBNF grammar, lexical rules, case-sensitive uppercase keywords (`ALL`, `ANY`, `AT_LEAST`, `AND`, `OR`, `NOT`), operator precedence (`NOT > AND > OR`), and grouping parentheses are defined in [condition_rule_grammar_draft.md](condition_rule_grammar_draft.md).

## 2. Implemented Tokenizer and Immutable AST
- Tokenizer (`src/engine/grammar/lexer.py`): deterministic stdlib lexer (`tokenize`, `Token`, `TokenType`, `RESERVED_KEYWORDS`) tracking 1-based line/column and 0-based character offsets, rejecting unsupported characters and malformed numeric-identifier tokens (`ERR_GRAM_009`).
- AST (`src/engine/grammar/ast.py`): frozen dataclasses `DatasetNode`, `AllNode`, `AnyNode`, `AtLeastNode`, `AndNode`, `OrNode`, `NotNode`, and iterative `collect_datasets(node)` immune to recursion limits on long flat Boolean chains.

## 3. Parser and Static Validation
- Parser (`src/engine/grammar/parser.py`): recursive-descent `RuleParser` / `parse_rule(..., allowed_datasets=..., max_depth=DEFAULT_MAX_DEPTH)` supporting flat combinator dataset lists, chained right-recursive `NOT`, duplicate-within-combinator rejection (`ERR_GRAM_006`), quorum bounds (`ERR_GRAM_003`, `ERR_GRAM_004`), unknown-dataset rejection (`validate_rule_datasets`, `ERR_GRAM_001`), nesting-depth limits (`ERR_GRAM_010`), and structured errors (`src/engine/grammar/errors.py`, `ERR_GRAM_001`–`ERR_GRAM_010`).

## 4. Strong Kleene ($K_3$) Truth Tables & Combinator Semantics
- Evaluator (`src/engine/grammar/evaluator.py`): iterative post-order AST evaluator over `TruthValue` (`TRUE`, `FALSE`, `UNKNOWN`, with Python `bool()` conversion explicitly disallowed via `TypeError`).
- Implements the 9-row `AND`, 9-row `OR`, and 3-row `NOT` Kleene $K_3$ truth tables plus `ALL`, `ANY`, and quorum `AT_LEAST(k, ...)` ($T \ge k \Rightarrow \text{TRUE}$, $T+U < k \Rightarrow \text{FALSE}$, else $\text{UNKNOWN}$).

## 5. Standalone Evaluation Capability vs. Runtime Execution Capability
| Capability | Standalone Parser & Evaluator (`evaluate_config_rule`) | Runtime Orchestration (`Orchestrator` / `evaluate_condition`) |
| :--- | :--- | :--- |
| Legacy `trigger_condition="ALL"` | Supported | Supported (unchanged O2 reference path) |
| Explicit `ALL(...)`, single-dataset `d`, non-duplicate `d1 AND ... AND dn` matching `required_datasets` | Supported | **Supported** (executes through parsed AST $\rightarrow$ `evaluate_config_rule()` $\rightarrow$ `evaluate_rule()`) |
| `ANY(...)`, `AT_LEAST(k, ...)`, `OR`, `NOT`, subset rules, duplicate `AND` leaves | **Supported** | **Explicitly Rejected (`UnsupportedConditionError`) before storage write or dispatch** |

## 6. Dataset Event Schema
- `DatasetEvent` (`src/models/dataset_event.py`): immutable record with `dataset_name`, `version`, `timestamp`, `event_id`, `sequence`, and optional `partition_key`. Constructed directly or via deterministic `make_event()` (`src/adapters/event_simulator.py`).

## 7. Event Identity & Sequence Ordering
- Unpartitioned `event_id` preserves legacy `sha256(f"{dataset}:{version}:{timestamp}")[:16]`. Partitioned `event_id` hashes canonical JSON `[dataset_name, partition_key, version, timestamp]`.
- `classify_event_against_state()` enforces replay (`OUTCOME_DUPLICATE_EVENT`), monotonic sequence ordering (`OUTCOME_STALE_EVENT`), equal-sequence version-conflict rejection, mixed unsequenced/sequenced safety, and legacy unsequenced version-equality checks per `(dataset_name, partition_key)`.

## 8. Dataset Version Semantics
- Versions (`v1`, date strings, UUIDs) are opaque producer tokens—never parsed lexicographically for ordering and never compared across dataset contents (zero file hashing/CSV inspection). Different datasets in the same run/partition may hold independent version strings.

## 9. Partition Identity & Same-Partition Dependency Rules
- Governed by [partition_state_contract.md](partition_state_contract.md): `partition_mode` is `"UNPARTITIONED"` (default) or `"SAME_PARTITION"`.
- Partition keys are opaque whitespace/control-free strings validated via `validate_partition_key()`. State storage uses unambiguous tuple keys `(dataset_name, partition_key)` in memory and JSON record lists on disk; `Orchestrator` strictly rejects cross-mode events and cross-partition dependency mixing.

## 10. UTC Event-Time & Evaluation-Time Semantics
- Governed by [event_time_freshness_contract.md](event_time_freshness_contract.md): `parse_utc_timestamp()` strictly accepts timezone-aware ISO-8601 strings normalized to UTC; timezone-naive and malformed timestamps raise `FreshnessTimestampError`. Single-pass `resolve_evaluation_time(clock)` provides deterministic evaluation clocks (defaulting to `datetime.now(timezone.utc)`). `time.perf_counter()` is isolated to KPI-3b latency only.

## 11. Freshness-Window Boundaries
- Optional per-dataset `freshness_windows_seconds` (> 0, finite floats frozen in `MappingProxyType`).
- Inclusive readiness check: $0 \le \text{evaluation\_time\_utc} - \text{event\_time\_utc} \le \text{window\_seconds}$.
- Freshness is derived non-destructively at evaluation time so durable `STATUS_READY` and `accepted_sequence` remain intact; `MISSING`, `EXPIRED`, `FUTURE`, and `FAILED` remain distinguishable in both `PipelineDecision` and `RuleEvaluationResult`. Expired/future states map to `TruthValue.UNKNOWN` in $K_3$ so `NOT` never triggers from expiration alone.

## 12. Trigger-Key Identity
- `build_trigger_key()` (`src/engine/run_registry.py`):
  - Unpartitioned legacy & `ALL`-equivalent explicit rules share the canonical SHA-256 key `sha256(pipeline|ds1=v1|ds2=v2|...)`, preserving run identity seamlessly when migrating between `trigger_condition="ALL"` and `ALL(...)` / `d1 AND d2`.
  - Partitioned runs hash canonical JSON `{"pipeline_name", "partition_key", "versions"}`, keeping runs distinct across partitions even with identical dataset versions.

## 13. Replay Protection & Local Crash Recovery
- Atomic temp-file + `fsync` + `os.replace` writes for state and runs (`JsonFileStorage`); isolated deep-copy `InMemoryStorage`.
- `LogicalRun` follows `PENDING` $\rightarrow$ external trigger $\rightarrow$ `TRIGGERED` with `DuplicateRunConflictError` protection. Startup recovery reconciles persisted `PENDING` runs cleanly (even after freshness expiry) while creating missing eligible runs only when currently fresh and satisfied within each partition scope.

## 14. Invalid Input Handling
- Unknown datasets (`UnknownDatasetError`), grammar errors (`ERR_GRAM_001`–`ERR_GRAM_010`), configuration conflicts (`ConfigurationError` / `ValueError`), partition mismatches (`PartitionMismatchError`), unsupported rules (`UnsupportedConditionError`), invalid/naive/future incoming timestamps (`FreshnessTimestampError`), and invalid state/truth types (`RuleEvaluationError`) all fail before storage writes, sequence updates, run creation, or dispatch.

## 15. Explicit System Boundaries
- Pull-evaluated only (no timer daemon).
- `PollingBaseline`, `benchmark_runner`, and `oracle.py` preserve unpartitioned, no-freshness, legacy `ALL`-only O2 reproducibility and reject unsupported rule/freshness/partition configs explicitly rather than ignoring them.

## 16. Known Limitations, Missing Evidence & Deferred Semester VIII Work
- **Still pending before claiming unconditional O1/O2 CP1 sign-off:**
  - Generalized runtime dispatch and witness/epoch trigger keys for `ANY`, `AT_LEAST`, `OR`, and `NOT` (guarded cleanly in `Orchestrator` for CP2; parser/AST/`K_3` evaluator complete).
  - Cross-partition alignment / retention / compaction policies.
  - External human/supervisor approvals and pre-O2 KPI-5 scoring (documented honestly in Sections 18–22 and [reports/semester_vii_completion_audit.md](semester_vii_completion_audit.md)).
- **Deferred to Semester VIII (CP2):** Apache Kafka distributed consumer group integration (`AC-1` broker telemetry), React/FastAPI monitoring dashboard (`O4`), `NT-5` schema-drift/column-level `OpenLineage` graph, and multi-rule generalized benchmark oracle.

## 17. Relevant Source-Code & Test References
- **Models:** `src/models/dataset_event.py`, `src/models/dataset_state.py`, `src/models/logical_run.py`, `src/models/pipeline_config.py`, `src/models/pipeline_decision.py`, `src/models/process_result.py`
- **Engine & Grammar:** `src/engine/grammar/` (`errors.py`, `lexer.py`, `ast.py`, `parser.py`, `evaluator.py`), `src/engine/freshness.py`, `src/engine/condition_engine.py`, `src/engine/config_loader.py`, `src/engine/orchestrator.py`, `src/engine/run_registry.py`, `src/engine/storage.py`
- **Adapters:** `src/adapters/event_simulator.py`, `src/adapters/pipeline_trigger.py`, `src/adapters/postgres_storage.py`, `src/adapters/airflow_trigger.py`, `src/adapters/sql/postgres_schema.sql`
- **Tests:** `tests/test_rule_lexer.py`, `tests/test_rule_parser.py`, `tests/test_rule_evaluator.py`, `tests/test_rule_runtime.py`, `tests/test_freshness.py`, `tests/test_partitions.py`, `tests/test_postgres_storage.py`, `tests/test_postgres_integration.py`, `tests/test_airflow_trigger.py`, `tests/test_airflow_integration.py`, `tests/test_vertical_slice_demo.py`, `tests/test_source_reproduction.py`, `tests/test_benchmark.py`, `tests/test_oracle.py`

---

## 18. Project Boundary, Stakeholder & Approval Register

> [!NOTE]
> No fabricated supervisor names, approval dates, or verbal permissions are recorded. Unresolved sign-offs are explicitly logged as `PENDING`.

| Boundary / Decision Item | Owner Role | Current Evidence in Repository | Approval Status | Action Required |
|---|---|---|---|---|
| **CP1 Gate 1: Architecture & O1 Contract Sign-Off** | Capstone Supervisor / Faculty Reviewer | `reports/o1_engineering_contract.md`, `reports/ADR-001-event-driven-vs-polling.md`, `reports/source_to_claim_map.md` | **PENDING REVIEW** | Supervisor review of O1 grammar/`K_3`/freshness/partition contract and confirmation of CP1 runtime guardrails |
| **Synthetic Ingestion vs Live Apache Kafka Broker Scope (`AC-1`)** | Capstone Supervisor / Project Lead | Deterministic `make_event()` in `src/adapters/event_simulator.py`; real `PostgreSQL 16.16` + `Airflow 2.10.5` vertical slice; no Kafka broker in CP1 | **PENDING CONFIRMATION** | Confirm whether simulated `make_event()` satisfies CP1 Gate 2 with Kafka broker integration deferred to CP2 |
| **Pre-O2 KPI-5 Rubric Freeze & 2-Rater Evaluation** | Capstone Supervisor + 2 Independent Raters | **Missed pre-O2 freeze**; draft 0–100 rubric proposed in Section 22 | **UNAPPROVED / MISSED PRE-O2 FREEZE** | Review & freeze Section 22 rubric, then assign 2 independent raters to score & record agreement |
| **CP1 Gate 2: Benchmark Baseline & Vertical Slice Acceptance** | Capstone Supervisor / Faculty Examiner | `reports/o2_tradeoff_report.md`, `reports/live_vertical_slice_kpis.json`, `reports/vertical_slice_verification.md` | **PENDING REVIEW** | Examiner verification of regenerated O2 trade-off results & 5-scenario live vertical slice demo |

---

## 19. Project Risk Register

| Risk ID | Risk Description | Impact | Likelihood | Mitigation Implemented | Evidence Source | Residual Risk | Status |
|---|---|---|---|---|---|---|---|
| **RSK-01** | Generalized condition runtime (`ANY`/`AT_LEAST`/`OR`/`NOT`) could create premature or duplicate runs under incomplete multi-branch state without witness/epoch trigger keys | High | Medium (if unlocked prematurely) | Runtime `Orchestrator` strictly permits `ALL`-equivalent expressions and raises `UnsupportedConditionError` before storage mutation; standalone `evaluate_config_rule()` remains pure and tested | `src/engine/condition_engine.py`, `tests/test_rule_runtime.py` | Low during CP1; requires epoch/witness trigger-key design in CP2 | **MITIGATED (Guarded)** |
| **RSK-02** | Missed pre-O2 KPI-5 rubric freeze invalidates retrospective human-scored claim in CP1 audit | Medium-High | High (already occurred) | Disclose missed freeze transparently; separate objective footprint measurements from proposed `UNAPPROVED` draft rubric in Section 22 | `reports/o2_tradeoff_report.md`, Section 22 below | Medium until supervisor freezes rubric & 2 independent raters score | **OPEN (Governance Action Required)** |
| **RSK-03** | Synthetic `make_event` simulator hides network backpressure, consumer-group rebalances, and Kafka offset-commit faults (`AC-1`) | High | Medium | Explicitly separate synthetic stdlib simulator results from live Postgres+Airflow vertical-slice measurements and disclose Kafka deferral | `reports/o2_tradeoff_report.md` (Section 10), `src/adapters/event_simulator.py` | High for distributed production until Kafka consumer added in CP2 | **ACCEPTED FOR CP1 / DEFERRED TO CP2** |
| **RSK-04** | Multi-process JSON state/run writes lack OS file locking and cross-file atomic transactions | High | Medium (multi-worker) | Provided transactional `PostgresStorage` backend (`deai_pipeline_scopes FOR UPDATE` row lock + atomic commit + `UNIQUE` constraints) verified under concurrent threads | `src/adapters/postgres_storage.py`, `tests/test_postgres_integration.py` | Low when using `PostgresStorage`; remains single-process only for `JsonFileStorage` | **MITIGATED (Postgres Option)** |
| **RSK-05** | Producers omitting `sequence` on legacy streams fall back to opaque string version checks where older versions cannot be ranked chronologically | Medium | Low-Medium | Added explicit `sequence` monotonicity and mixed-stream rejection (`STALE_EVENT`); documented fallback boundary | `src/engine/event_ordering.py`, `tests/test_event_ordering.py` | Low for sequenced producers; present for sequence-free legacy streams | **MITIGATED WITH BOUNDARY** |
| **RSK-06** | Clock skew or naive producer timestamps corrupt freshness evaluation | Medium | Medium | Strict timezone-aware UTC normalization, rejection of naive/future timestamps (`FreshnessTimestampError`), and injectable deterministic clock | `src/engine/freshness.py`, `reports/event_time_freshness_contract.md` | Low within bounded producer skew | **MITIGATED** |
| **RSK-07** | Partitioned backfill events overwrite newer partitions or leak sequence bounds across partitions | Medium | Low | Isolated `(dataset_name, partition_key)` state keys, canonical JSON partitioned `event_id`, and partition-scoped `accepted_sequence` and `trigger_key` | `reports/partition_state_contract.md`, `tests/test_partitions.py` | Cross-partition joins & state retention/compaction still pending | **MITIGATED (`SAME_PARTITION`)** |
| **RSK-08** | Problem statement could overclaim upstream Airflow `ANY` limitation against modern Airflow `2.9+`/`2.10.5` | Medium | Low | Anchored historical gap (`#34534`, `2.4–2.8`, fixed by PR `#37101` in `2.9.0`) and verified live `2.10.5` `DatasetAll`/`DatasetAny` vs DEAI-05 differentiators | `reports/source_to_claim_map.md`, `tests/test_source_reproduction.py` | Low | **MITIGATED** |
| **RSK-09** | Transient Windows NTFS `os.replace()` file-lock contention (`PermissionError: [WinError 5]` / `[WinError 32]`) during rapid sequential atomic JSON writes (e.g., AV real-time scan or indexer handles) | Medium | Medium (on Windows NTFS) | Bounded retry helper (`atomic_replace_with_retry`, `8` retries / `0.317s` max total delay) shared by `JsonFileStorage._atomic_write_json` and `vertical_slice_demo._atomic_write_text`; non-transient `OSError` (`ENOSPC`/`ENOENT`) fails on attempt `1`; preserves prior JSON, unlinks `.tmp`, keeps `stats` & memory atomic | `src/engine/storage.py`, `vertical_slice_demo.py`, `tests/test_storage.py::TestAtomicWriteRetryAndReliability` | Low for transient handle contention; permanent ACL failures raise `StateStoreError`/`RunRegistryError` cleanly after bounded retries | **MITIGATED (Task 14)** |

---

## 20. Complete Schema, Event-Time, Data-Quality & Metadata Lineage Contract

### 20.1 Authoritative In-Memory & Persistent Schemas

| Entity / Artifact | Authoritative Fields & Types | Constraints & Invariants |
|---|---|---|
| **`DatasetEvent`** (`src/models/dataset_event.py`) | `dataset_name: str`, `version: str`, `timestamp: str`, `event_id: str`, `sequence: Optional[int]`, `partition_key: Optional[str]` | Frozen dataclass; `sequence >= 0` when provided; `event_id` auto-derived deterministically via SHA-256[:16] (`dataset:version:timestamp` unpartitioned, or canonical JSON when partitioned). |
| **`DatasetState`** (`src/models/dataset_state.py`) | `dataset_name: str`, `status: str` (`MISSING`/`READY`), `version: Optional[str]`, `last_updated: Optional[str]`, `accepted_sequence: Optional[int]`, `last_event_id: Optional[str]`, `partition_key: Optional[str]` | Normalized via `validate_partition_key()`; `is_ready()` checks exact `STATUS_READY`. |
| **`LogicalRun`** (`src/models/logical_run.py`) | `run_id: str`, `pipeline_name: str`, `triggered_at: str`, `trigger_versions: Dict[str, str]`, `status: str` (`PENDING`/`TRIGGERED`), `partition_key: Optional[str]` | Frozen dataclass; `trigger_versions` immutably copied (`MappingProxyType` / dict snapshot in serialization). |
| **`PipelineConfig`** (`src/models/pipeline_config.py`) | `pipeline_name: str`, `required_datasets: FrozenSet[str]`, `trigger_rule: str` (`ALL`), `condition_rule: Optional[str]`, `freshness_windows_seconds: Optional[Dict[str, float]]`, `partition_mode: str` (`UNPARTITIONED`/`SAME_PARTITION`) | Non-empty datasets; `condition_rule` AST references validated against `required_datasets`; conflicts between `condition_rule` and non-`ALL` `trigger_rule` rejected. |
| **PostgreSQL Tables** (`src/adapters/sql/postgres_schema.sql`) | `deai_pipeline_scopes` (`pipeline_name` PK, `updated_at`), `deai_dataset_states` (`PK(pipeline_name, is_partitioned, partition_key, dataset_name)`), `deai_logical_runs` (`PK(pipeline_name, trigger_key)`, `UNIQUE(pipeline_name, run_id)`, `CHECK status IN ('PENDING','TRIGGERED')`, `trigger_versions JSONB`) | Transactional row lock on `deai_pipeline_scopes` (`SELECT ... FOR UPDATE`) serializes concurrent writers per pipeline without losing concurrent replay uniqueness. |

### 20.2 Data-Quality, Event-Time & Malformed Input Handling

| Condition / Failure Mode | Detection Layer | Outcome / Exception | State Mutation? |
|---|---|---|---|
| **Missing dataset** | Condition evaluator / `Orchestrator` | `TruthValue.UNKNOWN`, `BLOCKED` with `missing_datasets` | No spurious run |
| **Expired dataset (`age > window`)** | `src/engine/freshness.py` | `TruthValue.UNKNOWN`, `BLOCKED` with `expired_datasets` | Incoming fresh write updates state if sequenced; no trigger until fresh |
| **Future / naive / malformed timestamp** | `parse_utc_timestamp()` / `FreshnessTimestampError` | Rejected immediately before persistence | Zero mutation |
| **Duplicate `event_id` or `(sequence, version)`** | `classify_event_against_state()` | `DUPLICATE_EVENT` | Zero mutation |
| **Out-of-order / conflicting `sequence`** | `classify_event_against_state()` | `STALE_EVENT` | Zero mutation |
| **Partition mismatch or blank partition key** | `validate_partition_key()` | `PartitionMismatchError` / `ValueError` | Zero mutation |
| **Airflow REST `409 Conflict` / timeout** | `AirflowTriggerAdapter` | `GET` read-back reconciliation (`AIRFLOW_DAG_RUN_RECONCILED` or `AirflowMetadataConflictError`) | Fails safely without silent duplicate trigger |

### 20.3 Metadata Lineage Correlation (`KPI-6`) vs. Missing Scope Boundary

- **Implemented & Verified Metadata Lineage (`KPI-6 PARTIALLY VERIFIED`):**
  1. Producer ingestion derives deterministic `event_id` bound to `(dataset_name, version, timestamp[, partition_key])`.
  2. Accepted dataset snapshots bind `(dataset_name, partition_key, version, accepted_sequence, last_event_id)` in `DatasetState` / `deai_dataset_states`.
  3. Trigger creation binds `trigger_key = SHA-256({pipeline_name, trigger_versions, partition_key?})` and unique `run_id` in `LogicalRun` / `deai_logical_runs`.
  4. External Airflow execution binds `dag_run_id = run_id` and JSON `conf` carrying `pipeline_name`, `logical_run_id`, `trigger_key`, `partition_key`, `dataset_versions`, plus task execution computing metadata-only `manifest_digest` without mutating or inspecting source CSV contents (`deai05_movie_analytics_demo` DAG).
- **Explicitly NOT Implemented (`CP2 / Semester VIII`):** Column-level lineage graphs, row-level transformations, downstream sink table/catalog emissions (`OpenLineage`), and schema-drift / null-rate validation checks (`NT-5`).

---

## 21. Versioned Evidence Manifest

| Evidence ID | Artifact / Reference | Location / URL | Access / Gen Date | License / Origin | Custodian / Role | Scope & Key Parameters / Exclusions | Linked KPIs / Obj |
|---|---|---|---|---|---|---|---|
| **EV-01** | Upstream Airflow Issue `#34534` | `https://github.com/apache/airflow/issues/34534` | `2026-11-26` | Apache-2.0 (ASF GitHub) | Upstream Apache Airflow Project | Historical `2.4–2.8` `ALL`-only doc quote & feature request; excluded post-`2.9` release claims | `O1`, `CLM-01` |
| **EV-02** | Upstream Airflow PR `#37101` | `https://github.com/apache/airflow/pull/37101` | `2026-11-26` | Apache-2.0 (ASF GitHub) | Upstream Apache Airflow Project | AIP-60 `&`/`|` landed in `2.9.0`; reproduced live on `2.10.5` | `O1`, `CLM-01`, `CLM-02` |
| **EV-03** | Regenerated O2 Benchmark Suite | `reports/benchmark_results.json`, `reports/o2_tradeoff_report.md` | `2026-11-26` | Repository artifact | DEAI-05 Project Team | `--config config/movie_analytics.json --trials 30 --warmup 5 --seed 42 --storage-mode both --live-kpis-json reports/live_vertical_slice_kpis.json`; excludes stale/dup/recovery events from normal KPI-3b; `crash_restart` polling in memory=`NOT MEASURED` | `O2`, `KPI-1..4`, `KPI-5 (footprint)` |
| **EV-04** | Live Vertical Slice Evidence | `reports/vertical_slice_evidence.json`, `reports/live_vertical_slice_kpis.json` | `2026-11-26` | Local Docker test run | DEAI-05 Project Team | `3` warmup + `30` isolated live PostgreSQL `16.16` + Airflow `2.10.5` triggers (`vs_20261126T144629Z_75e339`); uses `make_event()`, excludes Kafka | `O2`, `KPI-1..3`, `KPI-6` |
| **EV-05** | Negative-Test & Failure Guard Log | `reports/failure_log.md` | `2026-11-26` | Repository artifact | DEAI-05 Project Team | Verified `stale`, `dup`, `crash_restart`, `409` conflict, `psycopg` concurrency rollback tests; `NT-1..5` charter gaps tracked | `O1`, `O2`, `NT-1..5` |
| **EV-06** | Upstream Reproduction Test Suite | `tests/test_source_reproduction.py` | `2026-11-26` | Repository artifact | DEAI-05 Project Team | Offline `ALL`/`ANY`/`AT_LEAST` + opt-in live `Airflow 2.10.5` container assertion | `O1`, `CLM-02` |

---

## 22. PROPOSED / UNAPPROVED KPI-5 State-Size & Resource Evaluation Rubric (0–100)

> [!CAUTION]
> **GOVERNANCE DISCLOSURE — MISSED PRE-O2 FREEZE (`PENDING SUPERVISOR APPROVAL`):**
> The KL University DEAI-05 charter specifies that KPI-5 uses a `0–100` state-size / resource rubric with `>=5` criteria and `0 / 50 / 80 / 100` anchors **frozen prior to Objective O2 benchmarking**, evaluated independently by **2 human raters** with inter-rater agreement recorded. **No frozen rubric or rater record existed before O2 execution.** Therefore, the rubric below is explicitly marked **PROPOSED / UNAPPROVED** and contains **NO fabricated human rater scores**.

| # | Criterion (20 pts max each; 100 total) | Observable Basis | Score `0` Anchor | Score `50` Anchor | Score `80` Anchor | Score `100` Anchor |
|---|---|---|---|---|---|---|
| **C1** | **Serialized State & Run Footprint Bounds** | Measured JSON byte averages (`state_bytes_avg`, `runs_bytes_avg`) & Postgres `pg_total_relation_size` across bounded trial runs | Unbounded file/table growth without per-dataset/partition scoping or deduplication | Single-pipeline state/run files remain `< 10 KB` for 3-dataset 30-trial demo without pruning | Deterministic per-dataset/partition sizing measured across JSON + Postgres tables (`1315 B` combined JSON in 3-dataset O2 run) with bounded index constraints | Bounded state/run schema plus automated retention/compaction policy keeping long-running footprint flat |
| **C2** | **Memory Allocation & Container Resource Envelope** | `tracemalloc` peak heap KB, host spec (`resource_envelope.json`), & Docker `stats` baseline vs peak memory/CPU | Unbounded in-memory caching or OOM risk without documented host/container resource profile | Host or container memory measured for one configuration only without baseline comparison | Both Python `tracemalloc` peak heap and Docker container baseline/peak Mem & CPU measured and published | Measured under multi-worker concurrent load and sustained soak test within explicit memory SLO budget |
| **C3** | **Evaluation & Storage I/O Parity Efficiency** | Exact `eval_count`, `poll_count`, and per-trial `storage_ops` (`state_reads/writes`, `run_reads/writes`) across disk & memory modes | Polling evaluates blindly on fixed ticks with unmeasured or broken storage parity | Event-driven avoids idle evaluations, but storage writes are unmeasured or asymmetric vs baseline | Audited disk & memory parity (`120` vs `361` 5s-poll evals; `66.8%` fewer evals) with measured per-trial I/O accounting (`6.00` ED vs `5.00` 5s-poll writes) | Documented write-amplification optimization (e.g., batching/WAL/Postgres upsert efficiency) proven under multi-pipeline fan-in |
| **C4** | **Partition & Freshness State Isolation** | Verification of tuple-keyed `(dataset_name, partition_key)` storage, sequence monotonicity, & freshness metadata overhead | Cross-partition collisions overwrite state or unpartitioned keys leak across slices | Partition keys supported but lack isolation or recovery guarantees under backfill | Verified partition-isolated state, `accepted_sequence`, and `freshness_windows_seconds` evaluation with pre-mutation rejection | Verified partition pruning/compaction policy preventing unbounded partition cardinality growth |
| **C5** | **Crash-Recovery State Overhead & Cleanliness** | `PENDING -> TRIGGERED` state transitions, no orphaned tmp files, exact post-restart run reconciliation count | Restart corrupts state JSON, orphans `.tmp` files, or triggers duplicate downstream DAG runs | Recovery works manually or via ad-hoc script with partial state loss | Atomic `os.replace()` + `PostgresStorage` `PENDING` recovery reconciles cleanly (`0` dup runs) across simulated crash & live Airflow | Automated end-to-end soak recovery tested across concurrent processes + broker offset commits with zero residual clutter |

### Independent Dual-Rater Record Template (UNSCORED — Pending Supervisor Freeze & Scoring)

| Criterion | Max Points | Rater 1 Score (`UNSCORED`) | Rater 2 Score (`UNSCORED`) | Difference | Consensus / Notes |
|---|---:|:---:|:---:|:---:|---|
| C1: Serialized State & Run Footprint Bounds | 20 | `PENDING` | `PENDING` | `N/A` | Pending pre-scoring supervisor freeze |
| C2: Memory Allocation & Container Envelope | 20 | `PENDING` | `PENDING` | `N/A` | Pending pre-scoring supervisor freeze |
| C3: Evaluation & Storage I/O Parity Efficiency | 20 | `PENDING` | `PENDING` | `N/A` | Pending pre-scoring supervisor freeze |
| C4: Partition & Freshness State Isolation | 20 | `PENDING` | `PENDING` | `N/A` | Pending pre-scoring supervisor freeze |
| C5: Crash-Recovery State Overhead & Cleanliness | 20 | `PENDING` | `PENDING` | `N/A` | Pending pre-scoring supervisor freeze |
| **Total Score (0–100)** | **100** | **`UNSCORED`** | **`UNSCORED`** | **`N/A`** | **Inter-rater agreement (`Weighted Cohen's kappa` / `ICC`): `PENDING`** |

