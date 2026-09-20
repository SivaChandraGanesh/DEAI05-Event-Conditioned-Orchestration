"""
Pipeline orchestrator.

Single public class: ``Orchestrator``

Complete flow (this step)
-------------------------
DatasetEvent
  1. Validate dataset identity          (UnknownDatasetError if not in config)
  2. Duplicate-event check              (same dataset + same version already applied?)
       → YES: return ProcessResult(DUPLICATE_EVENT)   [no further action]
       → NO:  continue
  3. Mark dataset state READY           (in memory + persist to JSON)
  4. Evaluate ALL condition             (via condition_engine.evaluate_condition)
       → BLOCKED: return ProcessResult(BLOCKED, decision)
       → TRIGGERED: continue
  5. Build deterministic trigger key    (pipeline + dataset versions)
  6. Idempotency check in run registry  (trigger key already exists?)
       → YES: return ProcessResult(TRIGGERED, run_was_new=False, existing run)
       → NO:  create new LogicalRun, persist, return ProcessResult(TRIGGERED, run_was_new=True)

Duplicate detection scope
-------------------------
Duplicate = same (dataset_name, version) pair already successfully applied.
This is EVENT-level deduplication based on metadata.
The orchestrator never inspects CSV file contents, never hashes files.

Idempotency scope
-----------------
Idempotency = same pipeline + same set of dataset versions → same trigger key.
The run registry maps trigger key → LogicalRun, preventing double run creation.
A new version on any dataset produces a new trigger key → new run is eligible.

What is NOT done here
---------------------
- Simulated Airflow trigger  (next step)
- ANY / quorum / nested conditions  (future)
- Kafka, PostgreSQL, React  (future)
"""

from pathlib import Path
from typing import Dict, Optional

from src.adapters.pipeline_trigger import trigger_pipeline
from src.engine.condition_engine import evaluate_condition
from src.engine.run_registry import RunRegistry, build_trigger_key
from src.engine.state_store import initialize_state, save_state
from src.models.dataset_event import DatasetEvent
from src.models.dataset_state import DatasetState, STATUS_READY
from src.models.pipeline_config import PipelineConfig
from src.models.pipeline_decision import PipelineDecision
from src.models.process_result import (
    ProcessResult,
    OUTCOME_DUPLICATE_EVENT,
    OUTCOME_BLOCKED,
    OUTCOME_TRIGGERED,
)


class UnknownDatasetError(ValueError):
    """Raised when an event arrives for a dataset not declared in the pipeline
    configuration.  This prevents the state store from accumulating noise from
    events that belong to a different pipeline or are simply misconfigured."""


class Orchestrator:
    """Connects dataset events to state management and condition evaluation.

    Incorporates duplicate-event detection and idempotent run creation.

    Args:
        config:    Validated, immutable pipeline configuration.
        state_dir: Directory where JSON state files are stored.
                   All state and run-registry files live here.

    Example::

        from pathlib import Path
        from src.engine.config_loader import load_pipeline_config
        from src.engine.orchestrator import Orchestrator
        from src.adapters.event_simulator import make_event

        config = load_pipeline_config("config/movie_analytics.json")
        orch   = Orchestrator(config, Path("state"))

        result = orch.process(make_event("users", "v1"))
        print(result.outcome)   # "BLOCKED"

        result = orch.process(make_event("users", "v1"))
        print(result.outcome)   # "DUPLICATE_EVENT"
    """

    def __init__(self, config: PipelineConfig, state_dir: Path) -> None:
        self._config = config
        self._state_dir = state_dir
        # Load (or initialize) dataset states from disk.
        self._states: Dict[str, DatasetState] = initialize_state(config, state_dir)
        # Load (or initialize) the run registry from disk.
        self._run_registry = RunRegistry(config.pipeline_name, state_dir)

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    @property
    def config(self) -> PipelineConfig:
        """The pipeline configuration this orchestrator is serving."""
        return self._config

    @property
    def states(self) -> Dict[str, DatasetState]:
        """A live view of the current dataset states (not a copy)."""
        return self._states

    @property
    def run_registry(self) -> RunRegistry:
        """The run registry for this pipeline."""
        return self._run_registry

    def process(self, event: DatasetEvent) -> ProcessResult:
        """Process one dataset event and return a ``ProcessResult``.

        Args:
            event: An immutable ``DatasetEvent`` produced by the event simulator
                   (or, in a future objective, a Kafka consumer adapter).

        Returns:
            A ``ProcessResult`` with outcome DUPLICATE_EVENT, BLOCKED, or
            TRIGGERED.

        Raises:
            UnknownDatasetError: If the event's dataset is not declared in the
                                 pipeline configuration.
        """
        # Step 1 — validate dataset identity.
        self._validate_dataset(event.dataset_name)

        # Step 2 — duplicate-event check.
        if self._is_duplicate_event(event):
            return ProcessResult(
                outcome=OUTCOME_DUPLICATE_EVENT,
                dataset_name=event.dataset_name,
                version=event.version,
                decision=None,
                logical_run=None,
                run_was_new=False,
            )

        # Step 3 — update state to READY and persist.
        self._mark_ready(event)
        save_state(self._config.pipeline_name, self._states, self._state_dir)

        # Step 4 — evaluate condition.
        decision: PipelineDecision = evaluate_condition(self._config, self._states)

        if decision.is_blocked():
            return ProcessResult(
                outcome=OUTCOME_BLOCKED,
                dataset_name=event.dataset_name,
                version=event.version,
                decision=decision,
                logical_run=None,
                run_was_new=False,
            )

        # Step 5 — condition is TRIGGERED; derive trigger key.
        trigger_key = build_trigger_key(self._config, self._states)

        # Step 6 — idempotency check.
        existing_run = self._run_registry.find_run(trigger_key)
        if existing_run is not None:
            return ProcessResult(
                outcome=OUTCOME_TRIGGERED,
                dataset_name=event.dataset_name,
                version=event.version,
                decision=decision,
                logical_run=existing_run,
                run_was_new=False,
            )

        # New trigger key — create and persist the logical run.
        new_run = self._run_registry.create_run(trigger_key, self._config, self._states)
        
        # Simulate pipeline trigger since this is a new run
        trigger_result = trigger_pipeline(
            self._config.pipeline_name, 
            new_run.run_id, 
            new_run.trigger_versions
        )

        return ProcessResult(
            outcome=OUTCOME_TRIGGERED,
            dataset_name=event.dataset_name,
            version=event.version,
            decision=decision,
            logical_run=new_run,
            run_was_new=True,
            pipeline_trigger_result=trigger_result,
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

    def _is_duplicate_event(self, event: DatasetEvent) -> bool:
        """Return True if the exact (dataset_name, version) was already applied.

        Checks the in-memory state.  Because state is loaded from disk at
        construction time, this detection survives program restarts.
        """
        existing = self._states.get(event.dataset_name)
        return (
            existing is not None
            and existing.is_ready()
            and existing.version == event.version
        )

    def _mark_ready(self, event: DatasetEvent) -> None:
        """Update the in-memory state for the event's dataset to READY."""
        self._states[event.dataset_name] = DatasetState(
            dataset_name=event.dataset_name,
            status=STATUS_READY,
            version=event.version,
            last_updated=event.timestamp,
        )
