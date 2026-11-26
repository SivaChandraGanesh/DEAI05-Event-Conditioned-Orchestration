"""
Pipeline orchestrator.

Single public class: ``Orchestrator``

Complete flow
-------------
DatasetEvent
  1. Validate dataset identity          (UnknownDatasetError if not in config)
  2. Sequence / staleness check         (requires event.sequence to be set)
       → STALE (seq < accepted):   return ProcessResult(STALE_EVENT)
       → STALE (seq == accepted, different version — conflict):
                                   return ProcessResult(STALE_EVENT)
  3. Duplicate check against accepted state
       → IF DUPLICATE:
           Check if condition is satisfied AND logical run is missing/pending
           (crash recovery path):
             → Missing run: create PENDING run, invoke trigger, mark TRIGGERED
             → Pending run: reconcile trigger, mark TRIGGERED
             → Completed run (or condition blocked): return ProcessResult(DUPLICATE_EVENT)
  4. Genuine advancement (not duplicate)
       → Persist state update atomically via temporary file and os.replace()
       → Update in-memory state after successful save
  5. Evaluate condition                 (via condition_engine.evaluate_condition)
       → BLOCKED: return ProcessResult(BLOCKED, decision)
       → TRIGGERED: continue
  6. Build deterministic trigger key    (pipeline + dataset versions)
  7. Idempotency check in run registry  (trigger key already exists?)
       → YES (TRIGGERED): return ProcessResult(TRIGGERED, run_was_new=False, existing run)
       → YES (PENDING):   reconcile trigger, mark TRIGGERED, return ProcessResult(TRIGGERED, run_was_new=False)
       → NO:  create PENDING run in registry, invoke pipeline trigger adapter,
              transition run to TRIGGERED, return ProcessResult(TRIGGERED, run_was_new=True)

Duplicate detection scope
-------------------------
Duplicate = same event_id OR same (dataset_name, version) pair already applied.
This is EVENT-level deduplication based on metadata.
The orchestrator never inspects CSV file contents, never hashes files.

Stale event scope
-----------------
Stale = incoming event sequence < last accepted sequence for that dataset, OR
        same sequence with a conflicting version string.
Stale events are discarded silently — no state update, no condition evaluation.

Crash recovery & Idempotency scope
----------------------------------
Idempotency = same pipeline + same set of dataset versions → same trigger key.
If a crash occurs between state persistence and run completion, redelivery of
any accepted event or an orchestrator restart safely completes or creates the
missing logical run without duplicating external execution or runs.

What is NOT done here
---------------------
- Real Kafka / PostgreSQL / Airflow / React / Docker (future)
- Distributed multi-process locking / distributed exactly-once
- ANY / quorum / nested conditions (future)
"""

from dataclasses import dataclass
from datetime import datetime, timezone
import logging
from pathlib import Path
import time
from typing import Any, Callable, Dict, List, Optional, Tuple
import uuid

from src.adapters.pipeline_trigger import trigger_pipeline
from src.engine.condition_engine import (
    PartitionMismatchError,
    UnsupportedConditionError,
    evaluate_condition,
)
from src.engine.freshness import (
    FreshnessTimestampError,
    parse_utc_timestamp,
    resolve_evaluation_time,
)
from src.engine.run_registry import RunRegistry, build_trigger_key
from src.engine.storage import StorageBackend, JsonFileStorage, PartitionStateKey
from src.models.dataset_event import DatasetEvent
from src.models.dataset_state import (
    DatasetState,
    STATUS_MISSING,
    STATUS_READY,
    validate_partition_key,
)
from src.models.logical_run import LogicalRun, RUN_STATUS_PENDING, RUN_STATUS_TRIGGERED
from src.models.pipeline_config import PipelineConfig
from src.models.pipeline_decision import PipelineDecision
from src.models.process_result import (
    ProcessResult,
    OUTCOME_DUPLICATE_EVENT,
    OUTCOME_STALE_EVENT,
    OUTCOME_BLOCKED,
    OUTCOME_TRIGGERED,
)


logger = logging.getLogger(__name__)

RECOVERY_STATUS_RECOVERED: str = "RECOVERED"
RECOVERY_STATUS_FAILED: str = "FAILED"
RECOVERY_KIND_PENDING_RUN: str = "PENDING_RUN"
RECOVERY_KIND_MISSING_RUN: str = "MISSING_RUN"


@dataclass(frozen=True)
class StartupRecoveryRecord:
    """Structured diagnostic record describing a startup recovery attempt."""

    status: str
    recovery_kind: str
    trigger_key: str
    run_id: Optional[str] = None
    error: Optional[str] = None
    trigger_result: Optional[str] = None


def classify_event_against_state(
    event: DatasetEvent, existing: Optional[DatasetState]
) -> str:
    """Classify an incoming DatasetEvent against the current accepted DatasetState.

    Mixed-sequence safety contract:
    - Exact event_id replay returns OUTCOME_DUPLICATE_EVENT.
    - Once accepted_sequence is established, any unsequenced event (sequence=None)
      is rejected as OUTCOME_STALE_EVENT without overwriting ordered state.
    - Lower sequence or equal-sequence conflicting version returns OUTCOME_STALE_EVENT;
      equal sequence with matching version returns OUTCOME_DUPLICATE_EVENT;
      strictly higher sequence returns "ACCEPT".
    - Transitioning from legacy unsequenced state (accepted_sequence=None) to a
      sequenced event (sequence!=None) returns "ACCEPT" to establish an explicit
      sequence-tracking boundary.
    - Purely legacy unsequenced streams retain version-equality duplicate checking.
    """
    if (
        event.event_id
        and existing is not None
        and existing.last_event_id is not None
        and event.event_id == existing.last_event_id
    ):
        return OUTCOME_DUPLICATE_EVENT

    if existing is not None and existing.accepted_sequence is not None:
        if event.sequence is None:
            return OUTCOME_STALE_EVENT
        if event.sequence < existing.accepted_sequence:
            return OUTCOME_STALE_EVENT
        if event.sequence == existing.accepted_sequence:
            if event.version == existing.version:
                return OUTCOME_DUPLICATE_EVENT
            return OUTCOME_STALE_EVENT
        return "ACCEPT"

    if event.sequence is not None:
        return "ACCEPT"

    if existing is not None and existing.is_ready() and existing.version == event.version:
        return OUTCOME_DUPLICATE_EVENT

    return "ACCEPT"


class UnknownDatasetError(ValueError):
    """Raised when an event arrives for a dataset not declared in the pipeline
    configuration.  This prevents the state store from accumulating noise from
    events that belong to a different pipeline or are simply misconfigured."""


class Orchestrator:
    """Connects dataset events to state management and condition evaluation.

    Incorporates event-id deduplication, sequence-based stale-event rejection,
    legacy version-equality duplicate detection, atomic state persistence,
    crash recovery, and idempotent run creation.

    Args:
        config:    Validated, immutable pipeline configuration.
        state_dir: Directory where JSON state files are stored (when storage is
                   not explicitly injected).
        storage:   Optional StorageBackend instance (e.g. JsonFileStorage or
                   InMemoryStorage). Defaults to JsonFileStorage(state_dir).
    """

    def __init__(
        self,
        config: PipelineConfig,
        state_dir: Optional[Path] = None,
        storage: Optional[StorageBackend] = None,
        clock: Optional[Callable[[], datetime]] = None,
        pipeline_trigger: Optional[Any] = None,
    ) -> None:
        self._ensure_supported_orchestration_config(config)
        self._config = config
        self._clock = clock
        self._pipeline_trigger = pipeline_trigger
        if storage is not None:
            self._storage = storage
            raw_dir = getattr(storage, "state_dir", state_dir or Path("state"))
            self._state_dir = Path(raw_dir)
        else:
            self._state_dir = Path(state_dir) if state_dir is not None else Path("state")
            self._storage = JsonFileStorage(self._state_dir)

        # Load (or initialize) dataset states from storage using unambiguous tuple keys.
        self._partition_states: Dict[PartitionStateKey, DatasetState] = {}
        if config.is_partitioned:
            loaded = self._storage.load_partitioned_state(config.pipeline_name)
            for (ds_name, pk), ds in loaded.items():
                if pk is None:
                    raise PartitionMismatchError(
                        f"Persisted unpartitioned state for '{ds_name}' cannot be loaded "
                        f"by partition-aware pipeline '{config.pipeline_name}'."
                    )
                self._partition_states[(ds_name, pk)] = ds
        else:
            legacy_states = self._storage.initialize_state(
                config.pipeline_name, config.required_datasets
            )
            self._partition_states = {
                (name, None): ds for name, ds in legacy_states.items()
            }

        # Load (or initialize) the run registry from storage.
        self._run_registry = RunRegistry(
            config.pipeline_name,
            state_dir=self._state_dir,
            storage=self._storage,
        )
        self._startup_recovery_results: List[StartupRecoveryRecord] = []
        # Reconcile any PENDING runs or missing runs for satisfied persisted state.
        self.reconcile_pending_runs()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    @property
    def config(self) -> PipelineConfig:
        """The pipeline configuration this orchestrator is serving."""
        return self._config

    @property
    def states(self) -> Dict[str, DatasetState]:
        """A defensive deep-copied snapshot of the current unpartitioned dataset states."""
        if self._config.is_partitioned:
            raise PartitionMismatchError(
                f"Pipeline '{self._config.pipeline_name}' is partition-aware; "
                f"use partition_states or get_partition_states(partition_key)."
            )
        if self._storage.supports_transactions:
            self._sync_partition_states_from_storage()
        return {
            ds_name: DatasetState.from_dict(ds.to_dict())
            for (ds_name, pk), ds in self._partition_states.items()
            if pk is None
        }

    @property
    def partition_states(self) -> Dict[Tuple[str, str], DatasetState]:
        """Defensive deep-copied snapshot of all known partitioned dataset states."""
        if self._storage.supports_transactions:
            self._sync_partition_states_from_storage()
        return {
            (ds_name, pk): DatasetState.from_dict(ds.to_dict())
            for (ds_name, pk), ds in self._partition_states.items()
            if pk is not None
        }

    def get_partition_states(self, partition_key: str) -> Dict[str, DatasetState]:
        """Return a defensive single-partition state dict across required datasets."""
        if not self._config.is_partitioned:
            raise PartitionMismatchError(
                f"Pipeline '{self._config.pipeline_name}' is unpartitioned."
            )
        validated_pk = validate_partition_key(partition_key)
        if validated_pk is None:
            raise ValueError("partition_key must be a non-empty string.")
        if self._storage.supports_transactions:
            self._sync_partition_states_from_storage()
        return {
            name: DatasetState.from_dict(st.to_dict())
            for name, st in self._scope_states_for(validated_pk).items()
        }

    def _sync_partition_states_from_storage(self) -> None:
        """Refresh local state snapshot from authoritative transactional storage."""
        if self._config.is_partitioned:
            self._partition_states = self._storage.load_partitioned_state(
                self._config.pipeline_name
            )
        else:
            loaded = self._storage.load_state(
                self._config.pipeline_name, self._config.required_datasets
            )
            self._partition_states = {
                (ds_name, None): st for ds_name, st in loaded.items()
            }

    def _build_scoped_states(
        self,
        source_states: Dict[PartitionStateKey, DatasetState],
        partition_key: Optional[str],
    ) -> Dict[str, DatasetState]:
        """Build a single-partition DatasetState mapping from ``source_states``."""
        scoped: Dict[str, DatasetState] = {}
        for name in sorted(self._config.required_datasets):
            existing = source_states.get((name, partition_key))
            if existing is not None:
                scoped[name] = existing
            else:
                scoped[name] = DatasetState(
                    dataset_name=name,
                    status=STATUS_MISSING,
                    partition_key=partition_key,
                )
        return scoped

    def _scope_states_for(
        self, partition_key: Optional[str]
    ) -> Dict[str, DatasetState]:
        """Build the dataset state mapping for a single partition scope."""
        return self._build_scoped_states(self._partition_states, partition_key)

    @property
    def run_registry(self) -> RunRegistry:
        """The run registry for this pipeline."""
        return self._run_registry

    @property
    def storage(self) -> StorageBackend:
        """The storage backend used by this orchestrator."""
        return self._storage

    @property
    def clock(self) -> Optional[Callable[[], datetime]]:
        """Optional deterministic evaluation clock injected for freshness checks."""
        return self._clock

    @property
    def state_dir(self) -> Path:
        """The state directory, if disk-backed."""
        return self._state_dir

    @property
    def startup_recovery_results(self) -> List[StartupRecoveryRecord]:
        """Structured diagnostic records from the latest reconciliation pass."""
        return list(self._startup_recovery_results)

    def _invoke_trigger_adapter(
        self,
        run: LogicalRun,
        *,
        trigger_key: Optional[str] = None,
    ) -> str:
        """Invoke the downstream pipeline trigger adapter without holding DB locks."""
        if self._pipeline_trigger is not None:
            if hasattr(self._pipeline_trigger, "trigger") and callable(
                self._pipeline_trigger.trigger
            ):
                return self._pipeline_trigger.trigger(
                    self._config.pipeline_name,
                    run.run_id,
                    run.trigger_versions,
                    partition_key=run.partition_key,
                    trigger_key=trigger_key,
                )
            return self._pipeline_trigger(
                self._config.pipeline_name,
                run.run_id,
                run.trigger_versions,
                partition_key=run.partition_key,
                trigger_key=trigger_key,
            )
        if run.partition_key is None:
            return trigger_pipeline(
                self._config.pipeline_name,
                run.run_id,
                run.trigger_versions,
            )
        return trigger_pipeline(
            self._config.pipeline_name,
            run.run_id,
            run.trigger_versions,
            partition_key=run.partition_key,
        )

    def _dispatch_and_mark_triggered(
        self,
        run: LogicalRun,
        *,
        trigger_key: Optional[str] = None,
    ) -> tuple[LogicalRun, str]:
        """Dispatch an existing PENDING logical run and mark it TRIGGERED on success."""
        resolved_key = (
            trigger_key
            if trigger_key is not None
            else self._run_registry.get_trigger_key_for_run(run.run_id)
        )
        trigger_result = self._invoke_trigger_adapter(run, trigger_key=resolved_key)
        updated = self._run_registry.update_run_status(
            run.run_id, RUN_STATUS_TRIGGERED
        )
        return (updated or run), trigger_result

    @staticmethod
    def _ensure_supported_orchestration_config(config: PipelineConfig) -> None:
        """Reject unsupported rules cleanly before state mutation or dispatch."""
        if config.condition_rule is not None or config.trigger_condition == "RULE":
            if config.parsed_rule is None:
                raise UnsupportedConditionError(
                    "condition_rule configuration has no parsed AST for orchestration."
                )
            from src.engine.grammar.evaluator import validate_all_equivalent_runtime_rule

            validate_all_equivalent_runtime_rule(
                config.parsed_rule, config.required_datasets
            )
            return
        if config.trigger_condition != "ALL":
            raise UnsupportedConditionError(
                f"Orchestrator execution currently supports only trigger_condition='ALL' "
                f"or ALL-equivalent condition_rule expressions (received "
                f"trigger_condition={config.trigger_condition!r})."
            )

    def reconcile_pending_runs(self, raise_on_error: bool = False) -> List[LogicalRun]:
        """Reconcile existing PENDING runs and missing runs for satisfied persisted state.

        1. Dispatches any existing PENDING runs using their stable run_id and
           transitions them to TRIGGERED on success.
        2. Evaluates persisted state against the supported ALL-only condition;
           if satisfied and no run exists for the derived trigger key, creates
           the run as PENDING, dispatches it, and transitions it to TRIGGERED.

        Failures are logged via standard logging and recorded in
        ``startup_recovery_results`` rather than silently suppressed.
        """
        reconciled: List[LogicalRun] = []
        results: List[StartupRecoveryRecord] = []

        self._ensure_supported_orchestration_config(self._config)

        if self._storage.supports_transactions:
            return self._reconcile_pending_runs_transactional(raise_on_error=raise_on_error)

        # Step 1 — Reconcile existing PENDING runs first to preserve run IDs.
        for run in self._run_registry.all_runs:
            if run.status != RUN_STATUS_PENDING:
                continue
            trigger_key = self._run_registry.get_trigger_key_for_run(run.run_id) or ""
            try:
                final_run, trigger_result = self._dispatch_and_mark_triggered(run)
                reconciled.append(final_run)
                results.append(
                    StartupRecoveryRecord(
                        status=RECOVERY_STATUS_RECOVERED,
                        recovery_kind=RECOVERY_KIND_PENDING_RUN,
                        trigger_key=trigger_key,
                        run_id=final_run.run_id,
                        trigger_result=trigger_result,
                    )
                )
                logger.info(
                    "Startup recovery reconciled pending run_id=%s for pipeline=%s",
                    final_run.run_id,
                    self._config.pipeline_name,
                )
            except Exception as exc:
                results.append(
                    StartupRecoveryRecord(
                        status=RECOVERY_STATUS_FAILED,
                        recovery_kind=RECOVERY_KIND_PENDING_RUN,
                        trigger_key=trigger_key,
                        run_id=run.run_id,
                        error=f"{type(exc).__name__}: {exc}",
                    )
                )
                logger.error(
                    "Startup recovery failed for pending run_id=%s pipeline=%s: %s",
                    run.run_id,
                    self._config.pipeline_name,
                    exc,
                )
                if raise_on_error:
                    self._startup_recovery_results = results
                    raise

        # Step 2 — Detect and recover missing run for satisfied ALL-equivalent persisted state.
        if self._config.trigger_condition == "ALL" or self._config.has_condition_rule:
            eval_time = (
                resolve_evaluation_time(self._clock)
                if self._config.has_freshness_windows
                else None
            )
            partition_scopes: List[Optional[str]] = (
                sorted(
                    {
                        pk
                        for (_, pk) in self._partition_states.keys()
                        if pk is not None
                    }
                )
                if self._config.is_partitioned
                else [None]
            )
            for pk in partition_scopes:
                scope_states = self._scope_states_for(pk)
                decision = evaluate_condition(
                    self._config,
                    scope_states,
                    evaluation_time=eval_time,
                    partition_key=pk,
                )
                if not decision.is_triggered():
                    continue
                trigger_key = build_trigger_key(
                    self._config, scope_states, partition_key=pk
                )
                if self._run_registry.find_run(trigger_key) is not None:
                    continue
                created_run: Optional[LogicalRun] = None
                try:
                    created_run = self._run_registry.create_run(
                        trigger_key,
                        self._config,
                        scope_states,
                        status=RUN_STATUS_PENDING,
                        partition_key=pk,
                    )
                    if created_run.status != RUN_STATUS_TRIGGERED:
                        final_run, trigger_result = self._dispatch_and_mark_triggered(
                            created_run, trigger_key=trigger_key
                        )
                        reconciled.append(final_run)
                        results.append(
                            StartupRecoveryRecord(
                                status=RECOVERY_STATUS_RECOVERED,
                                recovery_kind=RECOVERY_KIND_MISSING_RUN,
                                trigger_key=trigger_key,
                                run_id=final_run.run_id,
                                trigger_result=trigger_result,
                            )
                        )
                        logger.info(
                            "Startup recovery created and triggered missing run_id=%s for pipeline=%s partition=%s",
                            final_run.run_id,
                            self._config.pipeline_name,
                            pk,
                        )
                except Exception as exc:
                    failed_run_id = (
                        created_run.run_id if created_run is not None else None
                    )
                    results.append(
                        StartupRecoveryRecord(
                            status=RECOVERY_STATUS_FAILED,
                            recovery_kind=RECOVERY_KIND_MISSING_RUN,
                            trigger_key=trigger_key,
                            run_id=failed_run_id,
                            error=f"{type(exc).__name__}: {exc}",
                        )
                    )
                    logger.error(
                        "Startup recovery failed for missing run (pipeline=%s, partition=%s, run_id=%s): %s",
                        self._config.pipeline_name,
                        pk,
                        failed_run_id,
                        exc,
                    )
                    if raise_on_error:
                        self._startup_recovery_results = results
                        raise

        self._startup_recovery_results = results
        return reconciled

    def _reconcile_pending_runs_transactional(
        self, raise_on_error: bool = False
    ) -> List[LogicalRun]:
        """Crash-safe startup reconciliation backed by transactional DB storage."""
        reconciled: List[LogicalRun] = []
        results: List[StartupRecoveryRecord] = []
        pipeline = self._config.pipeline_name

        # Step 1 — Load PENDING runs inside a short transaction, exit lock before dispatch.
        with self._storage.transaction(pipeline) as tx:
            pending_runs = tx.find_pending_runs(pipeline)

        self._run_registry.reload()
        for run in pending_runs:
            trigger_key = self._run_registry.get_trigger_key_for_run(run.run_id) or ""
            try:
                trigger_result = self._invoke_trigger_adapter(run, trigger_key=trigger_key)
                with self._storage.transaction(pipeline) as tx:
                    updated = tx.update_run_status(pipeline, run.run_id, RUN_STATUS_TRIGGERED)
                final_run = updated or run
                reconciled.append(final_run)
                results.append(
                    StartupRecoveryRecord(
                        status=RECOVERY_STATUS_RECOVERED,
                        recovery_kind=RECOVERY_KIND_PENDING_RUN,
                        trigger_key=trigger_key,
                        run_id=final_run.run_id,
                        trigger_result=trigger_result,
                    )
                )
            except Exception as exc:
                results.append(
                    StartupRecoveryRecord(
                        status=RECOVERY_STATUS_FAILED,
                        recovery_kind=RECOVERY_KIND_PENDING_RUN,
                        trigger_key=trigger_key,
                        run_id=run.run_id,
                        error=f"{type(exc).__name__}: {exc}",
                    )
                )
                logger.error(
                    "Startup recovery failed for pending run_id=%s pipeline=%s: %s",
                    run.run_id,
                    pipeline,
                    exc,
                )
                if raise_on_error:
                    self._startup_recovery_results = results
                    self._run_registry.reload()
                    raise

        # Step 2 — Commit PENDING intents for satisfied persisted states lacking a run,
        # then invoke external adapter outside the DB lock.
        if self._config.trigger_condition == "ALL" or self._config.has_condition_rule:
            eval_time = (
                resolve_evaluation_time(self._clock)
                if self._config.has_freshness_windows
                else None
            )
            newly_pending: List[Tuple[LogicalRun, str]] = []
            with self._storage.transaction(pipeline) as tx:
                db_states = tx.load_partitioned_state(
                    pipeline,
                    None if self._config.is_partitioned else self._config.required_datasets,
                )
                partition_scopes: List[Optional[str]] = (
                    sorted(
                        {
                            pk
                            for (_, pk) in db_states.keys()
                            if pk is not None
                        }
                    )
                    if self._config.is_partitioned
                    else [None]
                )
                for pk in partition_scopes:
                    scope_states = self._build_scoped_states(db_states, pk)
                    decision = evaluate_condition(
                        self._config,
                        scope_states,
                        evaluation_time=eval_time,
                        partition_key=pk,
                    )
                    if not decision.is_triggered():
                        continue
                    trigger_key = build_trigger_key(
                        self._config, scope_states, partition_key=pk
                    )
                    if tx.find_run_by_trigger_key(pipeline, trigger_key) is not None:
                        continue
                    pending_run = self._construct_pending_run(
                        scope_states, partition_key=pk
                    )
                    inserted = tx.insert_logical_run(pipeline, trigger_key, pending_run)
                    newly_pending.append((inserted, trigger_key))

            for created_run, t_key in newly_pending:
                try:
                    trigger_result = self._invoke_trigger_adapter(
                        created_run, trigger_key=t_key
                    )
                    with self._storage.transaction(pipeline) as tx:
                        updated = tx.update_run_status(
                            pipeline, created_run.run_id, RUN_STATUS_TRIGGERED
                        )
                    final_run = updated or created_run
                    reconciled.append(final_run)
                    results.append(
                        StartupRecoveryRecord(
                            status=RECOVERY_STATUS_RECOVERED,
                            recovery_kind=RECOVERY_KIND_MISSING_RUN,
                            trigger_key=t_key,
                            run_id=final_run.run_id,
                            trigger_result=trigger_result,
                        )
                    )
                except Exception as exc:
                    results.append(
                        StartupRecoveryRecord(
                            status=RECOVERY_STATUS_FAILED,
                            recovery_kind=RECOVERY_KIND_MISSING_RUN,
                            trigger_key=t_key,
                            run_id=created_run.run_id,
                            error=f"{type(exc).__name__}: {exc}",
                        )
                    )
                    logger.error(
                        "Startup recovery failed for missing run (pipeline=%s, run_id=%s): %s",
                        pipeline,
                        created_run.run_id,
                        exc,
                    )
                    if raise_on_error:
                        self._startup_recovery_results = results
                        self._run_registry.reload()
                        self._sync_partition_states_from_storage()
                        raise

        self._sync_partition_states_from_storage()
        self._run_registry.reload()
        self._startup_recovery_results = results
        return reconciled

    def _construct_pending_run(
        self,
        scope_states: Dict[str, DatasetState],
        *,
        partition_key: Optional[str] = None,
    ) -> LogicalRun:
        trigger_versions = {
            name: (scope_states[name].version or "MISSING")
            for name in sorted(self._config.required_datasets)
            if name in scope_states
        }
        return LogicalRun(
            run_id=uuid.uuid4().hex[:12],
            pipeline_name=self._config.pipeline_name,
            triggered_at=datetime.now(tz=timezone.utc).isoformat(),
            trigger_versions=trigger_versions,
            status=RUN_STATUS_PENDING,
            partition_key=partition_key,
        )

    def process(self, event: DatasetEvent) -> ProcessResult:
        """Process one dataset event and return a ``ProcessResult``.

        Args:
            event: An immutable ``DatasetEvent`` produced by the event simulator
                   (or, in a future objective, a Kafka consumer adapter).

        Returns:
            A ``ProcessResult`` with outcome DUPLICATE_EVENT, STALE_EVENT,
            BLOCKED, or TRIGGERED.

        Raises:
            UnknownDatasetError: If the event's dataset is not declared in the
                                 pipeline configuration.
            UnsupportedConditionError: If the configuration uses a generalized
                                       condition_rule not yet supported by dispatch.
        """
        self._ensure_supported_orchestration_config(self._config)
        t_start = time.perf_counter()

        # Step 1 — validate dataset identity, partition contract, and freshness timestamp.
        self._validate_dataset(event.dataset_name)
        self._validate_event_partition(event)

        eval_time = (
            resolve_evaluation_time(self._clock)
            if self._config.has_freshness_windows
            else None
        )
        if self._config.get_freshness_window(event.dataset_name) is not None:
            event_dt = parse_utc_timestamp(
                event.timestamp,
                field_name=f"DatasetEvent('{event.dataset_name}').timestamp",
            )
            assert eval_time is not None
            if event_dt > eval_time:
                raise FreshnessTimestampError(
                    f"Future event timestamp rejected for dataset '{event.dataset_name}' "
                    f"(event_time={event_dt.isoformat()} > evaluation_time={eval_time.isoformat()})."
                )

        if self._storage.supports_transactions:
            return self._process_transactional(
                event, t_start=t_start, eval_time=eval_time
            )

        state_key: PartitionStateKey = (event.dataset_name, event.partition_key)
        existing = self._partition_states.get(state_key)

        # Steps 2 & 3 — classify event (staleness and duplicate check against partition state).
        classification = classify_event_against_state(event, existing)
        if classification == OUTCOME_STALE_EVENT:
            latency_ms = (time.perf_counter() - t_start) * 1000.0
            return self._early_exit(OUTCOME_STALE_EVENT, event, latency_ms=latency_ms)

        is_duplicate = classification == OUTCOME_DUPLICATE_EVENT

        if is_duplicate:
            # If the event is a duplicate, state is already persisted.
            # Check if this duplicate event corresponds to an unrecovered run
            # (e.g. crash between save_state and create_run, or pending run).
            scope_states = self._scope_states_for(event.partition_key)
            decision = evaluate_condition(
                self._config,
                scope_states,
                evaluation_time=eval_time,
                partition_key=event.partition_key,
            )
            if decision.is_triggered():
                trigger_key = build_trigger_key(
                    self._config, scope_states, partition_key=event.partition_key
                )
                existing_run = self._run_registry.find_run(trigger_key)

                if existing_run is None:
                    # RECOVERY PATH: Condition is satisfied on disk, but logical run is missing.
                    # Create and trigger the run idempotently using accepted state.
                    return self._create_and_trigger_run(
                        trigger_key,
                        decision,
                        event,
                        scope_states=scope_states,
                        run_was_new=True,
                        t_start=t_start,
                        is_recovery=True,
                    )

                if existing_run.status == RUN_STATUS_PENDING:
                    # RECOVERY PATH: Run was created before crash, but adapter invocation was pending.
                    latency_ms = (time.perf_counter() - t_start) * 1000.0
                    _, trigger_result = self._dispatch_and_mark_triggered(existing_run)
                    updated_run = self._run_registry.find_run(trigger_key)
                    return ProcessResult(
                        outcome=OUTCOME_TRIGGERED,
                        dataset_name=event.dataset_name,
                        version=event.version,
                        decision=decision,
                        logical_run=updated_run or existing_run,
                        run_was_new=False,
                        pipeline_trigger_result=trigger_result,
                        processing_latency_ms=latency_ms,
                        is_recovery=True,
                    )

            # Normal duplicate: run already exists and completed, or condition is blocked.
            latency_ms = (time.perf_counter() - t_start) * 1000.0
            return self._early_exit(OUTCOME_DUPLICATE_EVENT, event, latency_ms=latency_ms)

        # Step 4 — Not a duplicate: genuine state advancement for (dataset, partition).
        candidate_partition_states = dict(self._partition_states)
        candidate_partition_states[state_key] = DatasetState(
            dataset_name=event.dataset_name,
            status=STATUS_READY,
            version=event.version,
            last_updated=event.timestamp,
            accepted_sequence=event.sequence,
            last_event_id=event.event_id if event.event_id else None,
            partition_key=event.partition_key,
        )
        # Persist through the injected StorageBackend before updating internal state.
        if self._config.is_partitioned:
            self._storage.save_partitioned_state(
                self._config.pipeline_name, candidate_partition_states
            )
        else:
            legacy_candidate = {
                ds_name: st for (ds_name, _), st in candidate_partition_states.items()
            }
            self._storage.save_state(self._config.pipeline_name, legacy_candidate)
        self._partition_states[state_key] = candidate_partition_states[state_key]

        # Step 5 — evaluate condition over the event's partition scope.
        scope_states = self._scope_states_for(event.partition_key)
        decision = evaluate_condition(
            self._config,
            scope_states,
            evaluation_time=eval_time,
            partition_key=event.partition_key,
        )

        if decision.is_blocked():
            latency_ms = (time.perf_counter() - t_start) * 1000.0
            return ProcessResult(
                outcome=OUTCOME_BLOCKED,
                dataset_name=event.dataset_name,
                version=event.version,
                decision=decision,
                logical_run=None,
                run_was_new=False,
                processing_latency_ms=latency_ms,
                is_recovery=False,
            )

        # Step 6 — condition is TRIGGERED; derive trigger key.
        trigger_key = build_trigger_key(
            self._config, scope_states, partition_key=event.partition_key
        )

        # Step 7 — idempotency check.
        existing_run = self._run_registry.find_run(trigger_key)
        if existing_run is not None:
            if existing_run.status == RUN_STATUS_PENDING:
                latency_ms = (time.perf_counter() - t_start) * 1000.0
                _, trigger_result = self._dispatch_and_mark_triggered(existing_run)
                updated_run = self._run_registry.find_run(trigger_key)
                return ProcessResult(
                    outcome=OUTCOME_TRIGGERED,
                    dataset_name=event.dataset_name,
                    version=event.version,
                    decision=decision,
                    logical_run=updated_run or existing_run,
                    run_was_new=False,
                    pipeline_trigger_result=trigger_result,
                    processing_latency_ms=latency_ms,
                    is_recovery=True,
                )

            latency_ms = (time.perf_counter() - t_start) * 1000.0
            return ProcessResult(
                outcome=OUTCOME_TRIGGERED,
                dataset_name=event.dataset_name,
                version=event.version,
                decision=decision,
                logical_run=existing_run,
                run_was_new=False,
                processing_latency_ms=latency_ms,
                is_recovery=False,
            )

        # Step 8 — New trigger key: create PENDING run, call adapter, mark TRIGGERED.
        return self._create_and_trigger_run(
            trigger_key,
            decision,
            event,
            scope_states=scope_states,
            run_was_new=True,
            t_start=t_start,
            is_recovery=False,
        )

    def _create_and_trigger_run(
        self,
        trigger_key: str,
        decision: PipelineDecision,
        event: DatasetEvent,
        *,
        scope_states: Dict[str, DatasetState],
        run_was_new: bool,
        t_start: Optional[float] = None,
        is_recovery: bool = False,
    ) -> ProcessResult:
        """Create a logical run in PENDING status, invoke the trigger adapter, and transition to TRIGGERED."""
        new_run = self._run_registry.create_run(
            trigger_key,
            self._config,
            scope_states,
            status=RUN_STATUS_PENDING,
            partition_key=event.partition_key,
        )
        # End measurement boundary immediately before first invocation of trigger adapter
        latency_ms = (
            (time.perf_counter() - t_start) * 1000.0
            if t_start is not None
            else None
        )
        trigger_result = self._invoke_trigger_adapter(new_run, trigger_key=trigger_key)
        updated_run = self._run_registry.update_run_status(
            new_run.run_id, RUN_STATUS_TRIGGERED
        )
        return ProcessResult(
            outcome=OUTCOME_TRIGGERED,
            dataset_name=event.dataset_name,
            version=event.version,
            decision=decision,
            logical_run=updated_run or new_run,
            run_was_new=run_was_new,
            pipeline_trigger_result=trigger_result,
            processing_latency_ms=latency_ms,
            is_recovery=is_recovery,
        )

    def _process_transactional(
        self,
        event: DatasetEvent,
        *,
        t_start: float,
        eval_time: Optional[datetime],
    ) -> ProcessResult:
        """Execute classification, atomic state + PENDING run commit, then external trigger."""
        pipeline = self._config.pipeline_name
        state_key: PartitionStateKey = (event.dataset_name, event.partition_key)

        action_kind: str = ""
        run_obj: Optional[LogicalRun] = None
        decision: Optional[PipelineDecision] = None
        resolved_trigger_key: Optional[str] = None
        run_was_new = False
        is_recovery = False

        with self._storage.transaction(pipeline) as tx:
            db_states = tx.load_partitioned_state(
                pipeline,
                None if self._config.is_partitioned else self._config.required_datasets,
            )
            existing = db_states.get(state_key)
            classification = classify_event_against_state(event, existing)

            if classification == OUTCOME_STALE_EVENT:
                action_kind = OUTCOME_STALE_EVENT
            elif classification == OUTCOME_DUPLICATE_EVENT:
                scope_states = self._build_scoped_states(db_states, event.partition_key)
                decision = evaluate_condition(
                    self._config,
                    scope_states,
                    evaluation_time=eval_time,
                    partition_key=event.partition_key,
                )
                if decision.is_triggered():
                    trigger_key = build_trigger_key(
                        self._config, scope_states, partition_key=event.partition_key
                    )
                    resolved_trigger_key = trigger_key
                    existing_run = tx.find_run_by_trigger_key(pipeline, trigger_key)
                    if existing_run is None:
                        pending = self._construct_pending_run(
                            scope_states, partition_key=event.partition_key
                        )
                        run_obj = tx.insert_logical_run(pipeline, trigger_key, pending)
                        action_kind = "DISPATCH"
                        run_was_new = True
                        is_recovery = True
                    elif existing_run.status == RUN_STATUS_PENDING:
                        run_obj = existing_run
                        action_kind = "DISPATCH"
                        run_was_new = False
                        is_recovery = True
                    else:
                        action_kind = OUTCOME_DUPLICATE_EVENT
                else:
                    action_kind = OUTCOME_DUPLICATE_EVENT
            else:
                new_state = DatasetState(
                    dataset_name=event.dataset_name,
                    status=STATUS_READY,
                    version=event.version,
                    last_updated=event.timestamp,
                    accepted_sequence=event.sequence,
                    last_event_id=event.event_id if event.event_id else None,
                    partition_key=event.partition_key,
                )
                tx.upsert_dataset_state(pipeline, new_state)
                db_states[state_key] = new_state

                scope_states = self._build_scoped_states(db_states, event.partition_key)
                decision = evaluate_condition(
                    self._config,
                    scope_states,
                    evaluation_time=eval_time,
                    partition_key=event.partition_key,
                )
                if decision.is_blocked():
                    action_kind = OUTCOME_BLOCKED
                else:
                    trigger_key = build_trigger_key(
                        self._config, scope_states, partition_key=event.partition_key
                    )
                    resolved_trigger_key = trigger_key
                    existing_run = tx.find_run_by_trigger_key(pipeline, trigger_key)
                    if existing_run is None:
                        pending = self._construct_pending_run(
                            scope_states, partition_key=event.partition_key
                        )
                        run_obj = tx.insert_logical_run(pipeline, trigger_key, pending)
                        action_kind = "DISPATCH"
                        run_was_new = True
                        is_recovery = False
                    elif existing_run.status == RUN_STATUS_PENDING:
                        run_obj = existing_run
                        action_kind = "DISPATCH"
                        run_was_new = False
                        is_recovery = True
                    else:
                        run_obj = existing_run
                        action_kind = "ALREADY_TRIGGERED"

        # DB transaction has committed (or performed zero writes) and lock is released.
        self._sync_partition_states_from_storage()
        self._run_registry.reload()

        if action_kind in (OUTCOME_STALE_EVENT, OUTCOME_DUPLICATE_EVENT):
            latency_ms = (time.perf_counter() - t_start) * 1000.0
            return self._early_exit(action_kind, event, latency_ms=latency_ms)

        if action_kind == OUTCOME_BLOCKED:
            latency_ms = (time.perf_counter() - t_start) * 1000.0
            return ProcessResult(
                outcome=OUTCOME_BLOCKED,
                dataset_name=event.dataset_name,
                version=event.version,
                decision=decision,
                logical_run=None,
                run_was_new=False,
                processing_latency_ms=latency_ms,
                is_recovery=False,
            )

        if action_kind == "ALREADY_TRIGGERED":
            latency_ms = (time.perf_counter() - t_start) * 1000.0
            return ProcessResult(
                outcome=OUTCOME_TRIGGERED,
                dataset_name=event.dataset_name,
                version=event.version,
                decision=decision,
                logical_run=run_obj,
                run_was_new=False,
                processing_latency_ms=latency_ms,
                is_recovery=False,
            )

        assert action_kind == "DISPATCH" and run_obj is not None
        latency_ms = (time.perf_counter() - t_start) * 1000.0
        trigger_result = self._invoke_trigger_adapter(
            run_obj, trigger_key=resolved_trigger_key
        )
        with self._storage.transaction(pipeline) as tx:
            updated_run = tx.update_run_status(
                pipeline, run_obj.run_id, RUN_STATUS_TRIGGERED
            )
        self._run_registry.reload()
        return ProcessResult(
            outcome=OUTCOME_TRIGGERED,
            dataset_name=event.dataset_name,
            version=event.version,
            decision=decision,
            logical_run=updated_run or run_obj,
            run_was_new=run_was_new,
            pipeline_trigger_result=trigger_result,
            processing_latency_ms=latency_ms,
            is_recovery=is_recovery,
        )

    # ------------------------------------------------------------------
    # Private helpers
    # ------------------------------------------------------------------

    def _validate_event_partition(self, event: DatasetEvent) -> None:
        """Reject events whose partition presence contradicts pipeline partition_mode."""
        if self._config.is_partitioned and event.partition_key is None:
            raise PartitionMismatchError(
                f"Partition-aware pipeline '{self._config.pipeline_name}' "
                f"(partition_mode={self._config.partition_mode!r}) requires event "
                f"partition_key for dataset '{event.dataset_name}'."
            )
        if not self._config.is_partitioned and event.partition_key is not None:
            raise PartitionMismatchError(
                f"Unpartitioned pipeline '{self._config.pipeline_name}' cannot "
                f"accept partitioned event (partition_key={event.partition_key!r}) "
                f"for dataset '{event.dataset_name}'."
            )

    def _validate_dataset(self, dataset_name: str) -> None:
        """Raise UnknownDatasetError if dataset_name is not in the config."""
        if dataset_name not in self._config.required_datasets:
            raise UnknownDatasetError(
                f"Dataset '{dataset_name}' is not declared in pipeline "
                f"'{self._config.pipeline_name}'. "
                f"Configured datasets: {sorted(self._config.required_datasets)}."
            )

    @staticmethod
    def _early_exit(
        outcome: str,
        event: DatasetEvent,
        latency_ms: Optional[float] = None,
    ) -> "ProcessResult":
        """Return a minimal ProcessResult for DUPLICATE_EVENT or STALE_EVENT."""
        return ProcessResult(
            outcome=outcome,
            dataset_name=event.dataset_name,
            version=event.version,
            decision=None,
            logical_run=None,
            run_was_new=False,
            processing_latency_ms=latency_ms,
            is_recovery=False,
        )

    def _is_legacy_duplicate(
        self, event: DatasetEvent, existing: Optional[DatasetState]
    ) -> bool:
        """Return True if this event is a duplicate using the legacy version-equality check.

        Used only when the event carries no sequence number (i.e. sequence is None)
        OR when the existing state has no accepted_sequence yet.  This preserves
        the original behaviour for all pre-existing callers and test suites.
        """
        return (
            existing is not None
            and existing.is_ready()
            and existing.version == event.version
        )
