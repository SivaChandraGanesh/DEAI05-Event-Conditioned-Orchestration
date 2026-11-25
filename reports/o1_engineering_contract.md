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

## 16. Known Limitations, Missing O1 Evidence & Deferred Semester VIII Work
- **Still pending in code / docs before claiming full O1 completion:**
  - Generalized runtime dispatch and witness/epoch trigger keys for `ANY`, `AT_LEAST`, `OR`, and `NOT`.
  - Cross-partition alignment / retention / compaction policies.
  - Non-code O1 capstone evidence: formal **source-to-claim mapping**, **stakeholder/source reproduction notes**, project **risk register**, broader **data-quality schema/drift rules**, and **lineage verification** (these do not yet exist in the repository).
- **Deferred to Semester VIII:** Apache Kafka consumer integration, Apache Airflow operator/DAG trigger integration, PostgreSQL backend, Docker packaging, and React monitoring UI.

## 17. Relevant Source-Code & Test References
- **Models:** `src/models/dataset_event.py`, `src/models/dataset_state.py`, `src/models/logical_run.py`, `src/models/pipeline_config.py`, `src/models/pipeline_decision.py`, `src/models/process_result.py`
- **Engine & Grammar:** `src/engine/grammar/` (`errors.py`, `lexer.py`, `ast.py`, `parser.py`, `evaluator.py`), `src/engine/freshness.py`, `src/engine/condition_engine.py`, `src/engine/config_loader.py`, `src/engine/orchestrator.py`, `src/engine/run_registry.py`, `src/engine/storage.py`
- **Tests:** `tests/test_rule_lexer.py`, `tests/test_rule_parser.py`, `tests/test_rule_evaluator.py`, `tests/test_rule_runtime.py`, `tests/test_freshness.py`, `tests/test_partitions.py`, `tests/test_condition_engine.py`, `tests/test_config_loader.py`, `tests/test_orchestrator.py`, `tests/test_crash_recovery.py`, `tests/test_event_ordering.py`, `tests/test_run_registry.py`, `tests/test_storage.py`, `tests/test_benchmark.py`, `tests/test_oracle.py`

