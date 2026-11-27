"""
Polling Reference Baseline and Comparative Simulation Harness.

Purpose
-------
Implements the polling reference approach (O2 requirement) as an independent
orchestration baseline.  Contrasts traditional periodic state-checking against
the event-conditioned trigger engine under identical, deterministic event workloads.

Architecture
------------
- Polling is implemented as an independent baseline module (NOT as an entry in
  the condition evaluator registry ``_EVALUATORS``).
- Periodic state checks are modeled using an explicit, configurable polling
  interval and deterministic simulated time (zero real sleeps, zero wall-clock
  dependencies).
- Records:
    1. When each dependency becomes READY (arrival time in workload).
    2. When each approach detects dependency satisfaction (detection time).
    3. Detection latency: ``detection_time - final_dependency_ready_time``.
    4. Trigger correctness, duplicate triggers, and missed triggers.
- Provides ``compare_baselines()`` to evaluate event-driven and polling
  approaches against identical workload fixtures.
"""

from dataclasses import dataclass, field
from datetime import datetime, timezone, timedelta
from pathlib import Path
import tempfile
import time
from typing import Callable, Dict, List, Optional, Set, Tuple
import uuid

from src.adapters.event_simulator import make_event
from src.engine.condition_engine import UnsupportedConditionError
from src.engine.orchestrator import Orchestrator, classify_event_against_state
from src.engine.run_registry import build_trigger_key
from src.engine.storage import StorageBackend, JsonFileStorage, InMemoryStorage
from src.models.dataset_event import DatasetEvent
from src.models.dataset_state import DatasetState, STATUS_READY, STATUS_MISSING
from src.models.logical_run import LogicalRun, RUN_STATUS_TRIGGERED
from src.models.pipeline_config import PipelineConfig
from src.models.pipeline_decision import VERDICT_TRIGGERED, VERDICT_BLOCKED
from src.models.process_result import OUTCOME_TRIGGERED, OUTCOME_BLOCKED, OUTCOME_DUPLICATE_EVENT


# ---------------------------------------------------------------------------
# Data Models for Timed Workloads and Benchmarks
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class TimedEvent:
    """An event positioned at a specific deterministic simulated time.

    Attributes:
        time:  Simulated time in seconds from reference start (t=0.0).
        event: The underlying immutable ``DatasetEvent``.
    """

    time: float
    event: DatasetEvent

    @property
    def dataset_name(self) -> str:
        return self.event.dataset_name

    @property
    def version(self) -> str:
        return self.event.version


def make_timed_event(
    time: float,
    dataset_name: str,
    version: str,
    base_iso: str = "2025-01-01T00:00:00+00:00",
    sequence: Optional[int] = None,
) -> TimedEvent:
    """Convenience helper to create a ``TimedEvent`` with a deterministic timestamp.

    Args:
        time:         Simulated seconds offset from simulation start.
        dataset_name: Dataset identifier.
        version:      Version string.
        base_iso:     Base ISO-8601 timestamp string representing t=0.0.
        sequence:     Optional integer sequence number (passed to make_event).

    Returns:
        A ``TimedEvent`` with a deterministic ISO-8601 timestamp string
        corresponding to ``base_iso + time`` seconds.
    """
    base_dt = datetime.fromisoformat(base_iso)
    event_dt = base_dt + timedelta(seconds=float(time))
    iso_str = event_dt.isoformat()
    ev = make_event(dataset_name, version, clock=lambda: iso_str, sequence=sequence)
    return TimedEvent(time=float(time), event=ev)


@dataclass(frozen=True)
class TriggerRecord:
    """Record of a pipeline trigger invocation.

    Attributes:
        timestamp:             Simulated time when the trigger was fired.
        pipeline_name:         Pipeline identifier.
        trigger_versions:      Mapping of required dataset name -> version that triggered.
        trigger_key:           Deterministic trigger key for idempotency tracking.
        processing_latency_ms: Measured elapsed wall-clock processing duration in milliseconds.
    """

    timestamp: float
    pipeline_name: str
    trigger_versions: Dict[str, str]
    trigger_key: str
    processing_latency_ms: Optional[float] = None


@dataclass
class ApproachResult:
    """Execution metrics and audit trail for a single orchestration approach.

    Attributes:
        approach_name:           "event_driven" or "polling".
        verdict:                 "TRIGGERED" or "BLOCKED".
        is_triggered:            True if the approach triggered at least once.
        detection_time:          Simulated timestamp when ALL dependencies were detected
                                 ready and the pipeline fired (None if BLOCKED).
        detection_latency:       Difference between detection_time and the arrival time
                                 of the final required dependency (None if BLOCKED).
        triggers:                List of all ``TriggerRecord``s emitted.
        trigger_count:           Total number of triggers fired.
        missed_trigger:          True if all dependencies became ready but approach failed
                                 to trigger.
        duplicate_trigger:       True if triggered more than once for identical versions.
        poll_count:              Total periodic poll checks performed (0 for event-driven).
        eval_count:              Total condition evaluation checks performed.
        missing_datasets:        Tuple of datasets still missing at conclusion.
        final_states:            Snapshot of dataset states at conclusion.
        processing_latencies_ms: Measured event-to-trigger or observation-to-decision
                                 processing duration (ms) for all triggers.
    """

    approach_name: str
    verdict: str
    is_triggered: bool
    detection_time: Optional[float]
    detection_latency: Optional[float]
    triggers: List[TriggerRecord] = field(default_factory=list)
    trigger_count: int = 0
    missed_trigger: bool = False
    duplicate_trigger: bool = False
    poll_count: int = 0
    eval_count: int = 0
    missing_datasets: Tuple[str, ...] = ()
    final_states: Dict[str, DatasetState] = field(default_factory=dict)
    processing_latencies_ms: List[float] = field(default_factory=list)


@dataclass
class BaselineComparison:
    """Comparative evaluation result contrasting event-driven vs polling.

    Attributes:
        pipeline_name:               Name of the pipeline under test.
        polling_interval:            Configured polling interval in seconds.
        dependency_ready_times:      Mapping of dataset_name -> simulated time
                                     when it first became READY.
        final_dependency_ready_time: Simulated time when the last required
                                     dependency became READY (None if blocked).
        event_driven:                ``ApproachResult`` for event-driven baseline.
        polling:                     ``ApproachResult`` for polling baseline.
        semantics_equivalent:        True if both approaches arrived at the identical
                                     correctness outcome (same verdict, same trigger
                                     versions, zero missed, zero duplicates).
    """

    pipeline_name: str
    polling_interval: float
    dependency_ready_times: Dict[str, float]
    final_dependency_ready_time: Optional[float]
    event_driven: ApproachResult
    polling: ApproachResult
    semantics_equivalent: bool


# ---------------------------------------------------------------------------
# Polling Reference Baseline Implementation
# ---------------------------------------------------------------------------

class PollingBaseline:
    """Models a periodic polling orchestration baseline.

    In a polling architecture (analogous to cron-based Airflow sensors or
    database pollers), the orchestrator wakes up at fixed intervals
    ``t_poll = start_time + k * polling_interval`` and queries the readiness
    of required dependencies.  No action is taken between poll intervals.

    Args:
        config:           Pipeline configuration.
        polling_interval: Polling frequency in seconds (must be > 0).
        start_time:       Simulated time for the initial poll (default: 0.0).
        clock:            Optional callable returning the current simulated time.
    """

    def __init__(
        self,
        config: PipelineConfig,
        polling_interval: float,
        start_time: float = 0.0,
        clock: Optional[Callable[[], float]] = None,
        storage: Optional[StorageBackend] = None,
    ) -> None:
        if polling_interval <= 0:
            raise ValueError(f"polling_interval must be positive, got {polling_interval}")
        if (
            config.has_freshness_windows
            or config.has_condition_rule
            or config.is_partitioned
            or config.trigger_condition != "ALL"
        ):
            raise UnsupportedConditionError(
                "PollingBaseline currently supports UNPARTITIONED ALL-only configurations "
                "without freshness windows or generalized condition_rule expressions."
            )

        self._config = config
        self._polling_interval = float(polling_interval)
        self._current_time = float(start_time)
        self._clock = clock
        self._storage = storage

        # State tracking: initialize from storage if provided, otherwise in-memory dict
        if self._storage is not None:
            self._states: Dict[str, DatasetState] = self._storage.initialize_state(
                config.pipeline_name, config.required_datasets
            )
            loaded_runs, loaded_idx = self._storage.load_runs(config.pipeline_name)
            self._triggered_keys: Set[str] = set(loaded_idx.keys())
            self._triggers: List[TriggerRecord] = [
                TriggerRecord(
                    timestamp=0.0,
                    pipeline_name=r.pipeline_name,
                    trigger_versions=r.trigger_versions,
                    trigger_key=k,
                )
                for r in loaded_runs
                for k, v in loaded_idx.items()
                if v == r.run_id
            ]
        else:
            self._states = {
                ds: DatasetState(dataset_name=ds, status=STATUS_MISSING)
                for ds in sorted(config.required_datasets)
            }
            self._triggered_keys = set()
            self._triggers = []

        self._consumed_occurrences: Dict[Tuple[float, str, str, str, Optional[int]], int] = {}
        self._poll_count: int = 0
        self._eval_count: int = 0

    @property
    def config(self) -> PipelineConfig:
        return self._config

    @property
    def polling_interval(self) -> float:
        return self._polling_interval

    @property
    def states(self) -> Dict[str, DatasetState]:
        """A defensive deep-copied snapshot of current dataset states."""
        return {
            k: DatasetState.from_dict(v.to_dict())
            for k, v in self._states.items()
        }

    @property
    def storage(self) -> Optional[StorageBackend]:
        """The storage backend used by this poller, or None if in-memory default."""
        return self._storage

    @property
    def triggers(self) -> List[TriggerRecord]:
        """List of trigger records recorded so far."""
        return list(self._triggers)

    @property
    def trigger_count(self) -> int:
        """Count of trigger records recorded so far."""
        return len(self._triggers)

    def get_time(self) -> float:
        """Return the current simulated time."""
        if self._clock is not None:
            return float(self._clock())
        return self._current_time

    def set_time(self, new_time: float) -> None:
        """Advance simulated time (internal use)."""
        self._current_time = float(new_time)

    def poll(
        self,
        current_time: float,
        available_events: List[TimedEvent],
    ) -> Optional[TriggerRecord]:
        """Perform one periodic check at ``current_time``.

        Steps:
            1. Ingest any newly arrived events from ``available_events`` whose
               ``time <= current_time`` that have not yet been applied.
            2. Deduplicate: if ``(dataset_name, version)`` was already applied, ignore.
            3. Evaluate ALL-condition readiness across ``required_datasets``.
            4. If all required datasets are READY:
               Derive the trigger key. If not previously triggered, record a trigger.

        Args:
            current_time:     The current simulated clock time of this poll tick.
            available_events: All events in the workload.

        Returns:
            A ``TriggerRecord`` if a new trigger occurred on this poll, else None.
        """
        t_poll_start = time.perf_counter()
        self.set_time(current_time)
        self._poll_count += 1

        # 1. Ingest all newly arrived events (at or before current_time) in chronological order
        state_changed = False
        arrived = sorted(
            (te for te in available_events if te.time <= current_time),
            key=lambda te: te.time,
        )
        seen_in_tick: Dict[Tuple[float, str, str, str, Optional[int]], int] = {}
        for te in arrived:
            sig = (
                te.time,
                te.dataset_name,
                te.version,
                te.event.event_id,
                te.event.sequence,
            )
            occ = seen_in_tick.get(sig, 0)
            seen_in_tick[sig] = occ + 1
            if occ < self._consumed_occurrences.get(sig, 0):
                continue
            self._consumed_occurrences[sig] = occ + 1

            if te.dataset_name in self._config.required_datasets:
                current = self._states.get(te.dataset_name)
                if classify_event_against_state(te.event, current) == "ACCEPT":
                    self._states[te.dataset_name] = DatasetState(
                        dataset_name=te.dataset_name,
                        status=STATUS_READY,
                        version=te.version,
                        last_updated=te.event.timestamp,
                        accepted_sequence=te.event.sequence,
                        last_event_id=te.event.event_id if te.event.event_id else None,
                    )
                    state_changed = True

        # Persist updated state if storage is provided and state actually changed
        if state_changed and self._storage is not None:
            self._storage.save_state(self._config.pipeline_name, self._states)

        # 2. Evaluate condition
        self._eval_count += 1
        missing: List[str] = []
        for name in sorted(self._config.required_datasets):
            ds = self._states.get(name)
            if ds is None or not ds.is_ready():
                missing.append(name)

        if missing:
            return None

        # 3. All ready: derive trigger key for idempotency
        trigger_key = build_trigger_key(self._config, self._states)
        if trigger_key in self._triggered_keys:
            # Already triggered for this version combination
            return None

        self._triggered_keys.add(trigger_key)
        versions = {
            name: self._states[name].version or ""
            for name in self._config.required_datasets
        }

        # Persist logical run BEFORE stopping the latency timer so disk run-write I/O
        # is fairly included identically to Orchestrator._create_and_trigger_run().
        if self._storage is not None:
            run = LogicalRun(
                run_id=uuid.uuid4().hex[:12],
                pipeline_name=self._config.pipeline_name,
                triggered_at=datetime.now(tz=timezone.utc).isoformat(),
                trigger_versions=versions,
                status=RUN_STATUS_TRIGGERED,
            )
            existing_runs, existing_idx = self._storage.load_runs(self._config.pipeline_name)
            existing_runs.append(run)
            existing_idx[trigger_key] = run.run_id
            self._storage.save_runs(self._config.pipeline_name, existing_runs, existing_idx)

        poll_latency_ms = (time.perf_counter() - t_poll_start) * 1000.0
        record = TriggerRecord(
            timestamp=current_time,
            pipeline_name=self._config.pipeline_name,
            trigger_versions=versions,
            trigger_key=trigger_key,
            processing_latency_ms=poll_latency_ms,
        )
        self._triggers.append(record)

        return record

    def run_workload(
        self,
        workload: List[TimedEvent],
        end_time: Optional[float] = None,
        final_dependency_ready_time: Optional[float] = None,
    ) -> ApproachResult:
        """Run a full polling schedule across the given workload.

        Generates poll ticks at:
        ``start_time, start_time + interval, start_time + 2*interval, ...``
        up to ``end_time``. If ``end_time`` is not specified, it polls until
        all events have arrived plus one full polling interval.

        Args:
            workload:                    Chronological list of ``TimedEvent``s.
            end_time:                    Optional cutoff time for polling.
            final_dependency_ready_time: Timestamp when all dependencies became
                                         ready (used for latency calculation).

        Returns:
            An ``ApproachResult`` capturing triggers, detection time, and latency.
        """
        # Determine simulation window
        max_event_time = max((te.time for te in workload), default=0.0)
        cutoff = end_time if end_time is not None else (max_event_time + self._polling_interval)

        t = self._current_time
        # Use a small epsilon to avoid float rounding skipping the exact cutoff tick
        while t <= cutoff + 1e-9:
            self.poll(t, workload)
            t += self._polling_interval

        # Collect final missing datasets
        missing: List[str] = []
        for name in sorted(self._config.required_datasets):
            ds = self._states.get(name)
            if ds is None or not ds.is_ready():
                missing.append(name)

        is_triggered = len(self._triggers) > 0
        detection_time = self._triggers[0].timestamp if is_triggered else None
        latency = (
            (detection_time - final_dependency_ready_time)
            if (is_triggered and final_dependency_ready_time is not None)
            else None
        )

        # Detect duplicates or missed triggers
        missed = (final_dependency_ready_time is not None) and not is_triggered
        # Check if multiple triggers occurred with identical trigger keys
        keys_seen: Set[str] = set()
        duplicate = False
        for tr in self._triggers:
            if tr.trigger_key in keys_seen:
                duplicate = True
                break
            keys_seen.add(tr.trigger_key)

        latencies = [
            tr.processing_latency_ms
            for tr in self._triggers
            if tr.processing_latency_ms is not None
        ]

        return ApproachResult(
            approach_name="polling",
            verdict=VERDICT_TRIGGERED if is_triggered else VERDICT_BLOCKED,
            is_triggered=is_triggered,
            detection_time=detection_time,
            detection_latency=latency,
            triggers=list(self._triggers),
            trigger_count=len(self._triggers),
            missed_trigger=missed,
            duplicate_trigger=duplicate,
            poll_count=self._poll_count,
            eval_count=self._eval_count,
            missing_datasets=tuple(missing),
            final_states=dict(self._states),
            processing_latencies_ms=latencies,
        )


# ---------------------------------------------------------------------------
# Event-Driven Reference Baseline Implementation
# ---------------------------------------------------------------------------

class EventDrivenBaseline:
    """Executes a workload against the production event-driven Orchestrator.

    Processes events immediately upon arrival at simulated time ``te.time``.

    Args:
        config:    Pipeline configuration.
        state_dir: Directory where JSON state files are stored (used when storage is None).
        storage:   Optional StorageBackend instance. If omitted, uses JsonFileStorage(state_dir).
    """

    def __init__(
        self,
        config: PipelineConfig,
        state_dir: Optional[Path] = None,
        storage: Optional[StorageBackend] = None,
    ) -> None:
        if (
            config.has_freshness_windows
            or config.has_condition_rule
            or config.is_partitioned
            or config.trigger_condition != "ALL"
        ):
            raise UnsupportedConditionError(
                "EventDrivenBaseline benchmark runner currently supports UNPARTITIONED ALL-only "
                "configurations without freshness windows or generalized condition_rule expressions."
            )
        self._config = config
        self._orchestrator = Orchestrator(config, state_dir=state_dir, storage=storage)
        self._triggers: List[TriggerRecord] = []
        self._eval_count: int = 0

    @property
    def storage(self) -> StorageBackend:
        """The storage backend used by the underlying orchestrator."""
        return self._orchestrator.storage

    def run_workload(
        self,
        workload: List[TimedEvent],
        final_dependency_ready_time: Optional[float] = None,
    ) -> ApproachResult:
        """Process each timed event through the production orchestrator.

        Args:
            workload:                    Chronological list of ``TimedEvent``s.
            final_dependency_ready_time: Timestamp when all dependencies became
                                         ready (used for latency calculation).

        Returns:
            An ``ApproachResult`` capturing triggers, detection time, and latency.
        """
        # Sort workload by time to ensure chronological event delivery
        sorted_workload = sorted(workload, key=lambda te: te.time)
        latencies: List[float] = []

        for te in sorted_workload:
            # Orchestrator processes event
            self._eval_count += 1
            result = self._orchestrator.process(te.event)

            if result.outcome == OUTCOME_TRIGGERED and result.run_was_new and not getattr(result, "is_recovery", False):
                versions = {
                    name: self._orchestrator.states[name].version or ""
                    for name in self._config.required_datasets
                }
                key = build_trigger_key(self._config, self._orchestrator.states)
                tr = TriggerRecord(
                    timestamp=te.time,
                    pipeline_name=self._config.pipeline_name,
                    trigger_versions=versions,
                    trigger_key=key,
                    processing_latency_ms=result.processing_latency_ms,
                )
                self._triggers.append(tr)
                if result.processing_latency_ms is not None:
                    latencies.append(result.processing_latency_ms)

        # Check final readiness
        missing: List[str] = []
        for name in sorted(self._config.required_datasets):
            ds = self._orchestrator.states.get(name)
            if ds is None or not ds.is_ready():
                missing.append(name)

        is_triggered = len(self._triggers) > 0
        detection_time = self._triggers[0].timestamp if is_triggered else None
        latency = (
            (detection_time - final_dependency_ready_time)
            if (is_triggered and final_dependency_ready_time is not None)
            else None
        )

        missed = (final_dependency_ready_time is not None) and not is_triggered
        keys_seen: Set[str] = set()
        duplicate = False
        for tr in self._triggers:
            if tr.trigger_key in keys_seen:
                duplicate = True
                break
            keys_seen.add(tr.trigger_key)

        return ApproachResult(
            approach_name="event_driven",
            verdict=VERDICT_TRIGGERED if is_triggered else VERDICT_BLOCKED,
            is_triggered=is_triggered,
            detection_time=detection_time,
            detection_latency=latency,
            triggers=list(self._triggers),
            trigger_count=len(self._triggers),
            missed_trigger=missed,
            duplicate_trigger=duplicate,
            poll_count=0,
            eval_count=self._eval_count,
            missing_datasets=tuple(missing),
            final_states=self._orchestrator.states,
            processing_latencies_ms=latencies,
        )


# ---------------------------------------------------------------------------
# Comparative Evaluation Harness
# ---------------------------------------------------------------------------

def compare_baselines(
    config: PipelineConfig,
    workload: List[TimedEvent],
    polling_interval: float,
    start_time: float = 0.0,
    end_time: Optional[float] = None,
    storage_mode: str = "disk",
) -> BaselineComparison:
    """Run event-driven and polling baselines against an identical workload.

    Computes:
      - Independent arrival time of each required dependency.
      - Exact time the final required dependency became READY.
      - Detection time and detection latency for both approaches.
      - Semantic equivalence verification.

    Args:
        config:           Pipeline configuration under evaluation.
        workload:         List of ``TimedEvent``s representing the input trace.
        polling_interval: Polling frequency in seconds.
        start_time:       Simulation start time for the poller.
        end_time:         Optional cutoff time for the poller.
        storage_mode:     Storage backend mode ('disk' or 'memory'). Defaults to 'disk'.

    Returns:
        A ``BaselineComparison`` object containing full execution metrics for
        both approaches.
    """
    if (
        config.has_freshness_windows
        or config.has_condition_rule
        or config.is_partitioned
        or config.trigger_condition != "ALL"
    ):
        raise UnsupportedConditionError(
            "compare_baselines() currently supports UNPARTITIONED ALL-only configurations "
            "without freshness windows or generalized condition_rule expressions."
        )
    # 1. Determine when each required dataset first becomes READY in the workload
    sorted_workload = sorted(workload, key=lambda te: te.time)
    ready_times: Dict[str, float] = {}
    seen_events: Set[Tuple[str, str]] = set()

    for te in sorted_workload:
        if te.dataset_name in config.required_datasets:
            pair = (te.dataset_name, te.version)
            if pair not in seen_events:
                seen_events.add(pair)
                # If first time seeing this dataset, record ready timestamp
                if te.dataset_name not in ready_times:
                    ready_times[te.dataset_name] = te.time

    # Did all required datasets arrive?
    all_ready = all(name in ready_times for name in config.required_datasets)
    final_ready_time = max(ready_times.values()) if all_ready else None

    # 2. Run both baselines with equivalent, isolated storage
    if storage_mode == "memory":
        ed_storage = InMemoryStorage()
        pb_storage = InMemoryStorage()
        ed_baseline = EventDrivenBaseline(config, storage=ed_storage)
        pb = PollingBaseline(config, polling_interval=polling_interval, start_time=start_time, storage=pb_storage)
        ed_result = ed_baseline.run_workload(sorted_workload, final_dependency_ready_time=final_ready_time)
        poll_result = pb.run_workload(
            sorted_workload,
            end_time=end_time,
            final_dependency_ready_time=final_ready_time,
        )
    else:
        with tempfile.TemporaryDirectory() as ed_tmp, tempfile.TemporaryDirectory() as pb_tmp:
            ed_storage = JsonFileStorage(Path(ed_tmp))
            pb_storage = JsonFileStorage(Path(pb_tmp))
            ed_baseline = EventDrivenBaseline(config, storage=ed_storage)
            pb = PollingBaseline(config, polling_interval=polling_interval, start_time=start_time, storage=pb_storage)
            ed_result = ed_baseline.run_workload(sorted_workload, final_dependency_ready_time=final_ready_time)
            poll_result = pb.run_workload(
                sorted_workload,
                end_time=end_time,
                final_dependency_ready_time=final_ready_time,
            )

    # 4. Verify semantic equivalence
    # Both must reach the same verdict and missing datasets
    same_verdict = ed_result.verdict == poll_result.verdict
    same_missing = set(ed_result.missing_datasets) == set(poll_result.missing_datasets)
    neither_missed = (not ed_result.missed_trigger) and (not poll_result.missed_trigger)
    neither_duplicated = (not ed_result.duplicate_trigger) and (not poll_result.duplicate_trigger)
    same_trigger_count = ed_result.trigger_count == poll_result.trigger_count

    # If triggered, both must have triggered on the same version combination
    versions_match = True
    if ed_result.is_triggered and poll_result.is_triggered:
        versions_match = (
            ed_result.triggers[0].trigger_versions == poll_result.triggers[0].trigger_versions
        )

    semantics_equiv = (
        same_verdict
        and same_missing
        and neither_missed
        and neither_duplicated
        and same_trigger_count
        and versions_match
    )

    return BaselineComparison(
        pipeline_name=config.pipeline_name,
        polling_interval=polling_interval,
        dependency_ready_times=ready_times,
        final_dependency_ready_time=final_ready_time,
        event_driven=ed_result,
        polling=poll_result,
        semantics_equivalent=semantics_equiv,
    )
