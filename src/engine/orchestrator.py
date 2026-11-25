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
import logging
from pathlib import Path
import time
from typing import Dict, List, Optional

from src.adapters.pipeline_trigger import trigger_pipeline
from src.engine.condition_engine import evaluate_condition
from src.engine.run_registry import RunRegistry, build_trigger_key
from src.engine.storage import StorageBackend, JsonFileStorage
from src.models.dataset_event import DatasetEvent
from src.models.dataset_state import DatasetState, STATUS_READY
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
    ) -> None:
        self._config = config
        if storage is not None:
            self._storage = storage
            raw_dir = getattr(storage, "state_dir", state_dir or Path("state"))
            self._state_dir = Path(raw_dir)
        else:
            self._state_dir = Path(state_dir) if state_dir is not None else Path("state")
            self._storage = JsonFileStorage(self._state_dir)

        # Load (or initialize) dataset states from storage.
        self._states: Dict[str, DatasetState] = self._storage.initialize_state(
            config.pipeline_name, config.required_datasets
        )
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
        """A defensive deep-copied snapshot of the current dataset states."""
        return {
            k: DatasetState.from_dict(v.to_dict())
            for k, v in self._states.items()
        }

    @property
    def run_registry(self) -> RunRegistry:
        """The run registry for this pipeline."""
        return self._run_registry

    @property
    def storage(self) -> StorageBackend:
        """The storage backend used by this orchestrator."""
        return self._storage

    @property
    def state_dir(self) -> Path:
        """The state directory, if disk-backed."""
        return self._state_dir

    @property
    def startup_recovery_results(self) -> List[StartupRecoveryRecord]:
        """Structured diagnostic records from the latest reconciliation pass."""
        return list(self._startup_recovery_results)

    def _dispatch_and_mark_triggered(self, run: LogicalRun) -> tuple[LogicalRun, str]:
        """Dispatch an existing PENDING logical run and mark it TRIGGERED on success."""
        trigger_result = trigger_pipeline(
            self._config.pipeline_name,
            run.run_id,
            run.trigger_versions,
        )
        updated = self._run_registry.update_run_status(
            run.run_id, RUN_STATUS_TRIGGERED
        )
        return (updated or run), trigger_result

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

        # Step 2 — Detect and recover missing run for satisfied ALL-only persisted state.
        if self._config.trigger_condition == "ALL":
            decision = evaluate_condition(self._config, self._states)
            if decision.is_triggered():
                trigger_key = build_trigger_key(self._config, self._states)
                if self._run_registry.find_run(trigger_key) is None:
                    created_run: Optional[LogicalRun] = None
                    try:
                        created_run = self._run_registry.create_run(
                            trigger_key,
                            self._config,
                            self._states,
                            status=RUN_STATUS_PENDING,
                        )
                        if created_run.status != RUN_STATUS_TRIGGERED:
                            final_run, trigger_result = self._dispatch_and_mark_triggered(
                                created_run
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
                                "Startup recovery created and triggered missing run_id=%s for pipeline=%s",
                                final_run.run_id,
                                self._config.pipeline_name,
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
                            "Startup recovery failed for missing run (pipeline=%s, run_id=%s): %s",
                            self._config.pipeline_name,
                            failed_run_id,
                            exc,
                        )
                        if raise_on_error:
                            self._startup_recovery_results = results
                            raise

        self._startup_recovery_results = results
        return reconciled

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
        """
        t_start = time.perf_counter()

        # Step 1 — validate dataset identity.
        self._validate_dataset(event.dataset_name)

        existing = self._states.get(event.dataset_name)

        # Steps 2 & 3 — classify event (staleness and duplicate check against accepted state).
        classification = classify_event_against_state(event, existing)
        if classification == OUTCOME_STALE_EVENT:
            latency_ms = (time.perf_counter() - t_start) * 1000.0
            return self._early_exit(OUTCOME_STALE_EVENT, event, latency_ms=latency_ms)

        is_duplicate = classification == OUTCOME_DUPLICATE_EVENT

        if is_duplicate:
            # If the event is a duplicate, state is already persisted.
            # Check if this duplicate event corresponds to an unrecovered run
            # (e.g. crash between save_state and create_run, or pending run).
            decision = evaluate_condition(self._config, self._states)
            if decision.is_triggered():
                trigger_key = build_trigger_key(self._config, self._states)
                existing_run = self._run_registry.find_run(trigger_key)

                if existing_run is None:
                    # RECOVERY PATH: Condition is satisfied on disk, but logical run is missing.
                    # Create and trigger the run idempotently using accepted state.
                    return self._create_and_trigger_run(
                        trigger_key, decision, event, run_was_new=True, t_start=t_start, is_recovery=True
                    )

                if existing_run.status == RUN_STATUS_PENDING:
                    # RECOVERY PATH: Run was created before crash, but adapter invocation was pending.
                    latency_ms = (time.perf_counter() - t_start) * 1000.0
                    trigger_result = trigger_pipeline(
                        self._config.pipeline_name,
                        existing_run.run_id,
                        existing_run.trigger_versions,
                    )
                    updated_run = self._run_registry.update_run_status(
                        existing_run.run_id, RUN_STATUS_TRIGGERED
                    )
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

        # Step 4 — Not a duplicate: genuine state advancement.
        candidate_states = dict(self._states)
        candidate_states[event.dataset_name] = DatasetState(
            dataset_name=event.dataset_name,
            status=STATUS_READY,
            version=event.version,
            last_updated=event.timestamp,
            accepted_sequence=event.sequence,
            last_event_id=event.event_id if event.event_id else None,
        )
        # Persist through the injected StorageBackend before updating internal state.
        self._storage.save_state(self._config.pipeline_name, candidate_states)
        self._states[event.dataset_name] = candidate_states[event.dataset_name]

        # Step 5 — evaluate condition.
        decision = evaluate_condition(self._config, self._states)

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
        trigger_key = build_trigger_key(self._config, self._states)

        # Step 7 — idempotency check.
        existing_run = self._run_registry.find_run(trigger_key)
        if existing_run is not None:
            if existing_run.status == RUN_STATUS_PENDING:
                latency_ms = (time.perf_counter() - t_start) * 1000.0
                trigger_result = trigger_pipeline(
                    self._config.pipeline_name,
                    existing_run.run_id,
                    existing_run.trigger_versions,
                )
                updated_run = self._run_registry.update_run_status(
                    existing_run.run_id, RUN_STATUS_TRIGGERED
                )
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
            trigger_key, decision, event, run_was_new=True, t_start=t_start, is_recovery=False
        )

    def _create_and_trigger_run(
        self,
        trigger_key: str,
        decision: PipelineDecision,
        event: DatasetEvent,
        run_was_new: bool,
        t_start: Optional[float] = None,
        is_recovery: bool = False,
    ) -> ProcessResult:
        """Create a logical run in PENDING status, invoke the trigger adapter, and transition to TRIGGERED."""
        new_run = self._run_registry.create_run(
            trigger_key, self._config, self._states, status=RUN_STATUS_PENDING
        )
        # End measurement boundary immediately before first invocation of trigger_pipeline()
        latency_ms = (
            (time.perf_counter() - t_start) * 1000.0
            if t_start is not None
            else None
        )
        trigger_result = trigger_pipeline(
            self._config.pipeline_name,
            new_run.run_id,
            new_run.trigger_versions,
        )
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

    # ------------------------------------------------------------------
    # Private helpers
    # ------------------------------------------------------------------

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
