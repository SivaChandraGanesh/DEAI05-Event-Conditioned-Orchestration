"""
Independent Correctness Oracle for ALL-Condition Semantics.

Purpose
-------
Provides an independently implemented reference evaluation for ALL-condition
dependency satisfaction.  It serves as the ground-truth oracle to verify
the correctness of both:
  1. The production condition engine (src/engine/condition_engine.py).
  2. The polling reference baseline (src/baselines/polling_baseline.py).

Critical constraint
-------------------
This module MUST NOT import or call the production condition evaluator
(``src.engine.condition_engine.evaluate_condition`` or anything in
``src.engine.condition_engine``).  Its implementation is mathematically
independent to serve as an authentic test oracle.

Semantics of ALL condition
--------------------------
For a set of required datasets R and a collection of observed states S:
- A dataset d in R is considered READY iff S contains an entry for d
  whose status equals "READY" (case-insensitive string or object status).
- Any dataset d in R that is:
    * completely absent from S,
    * mapped to None,
    * in status "MISSING",
    * in any non-"READY" status (e.g. "PENDING", "FAILED"),
  is classified as MISSING.
- The pipeline is TRIGGERED iff every required dataset in R is READY
  (i.e. missing datasets = empty set).
- The pipeline is BLOCKED if at least one required dataset in R is MISSING.
- Extra datasets in S that are not in R are ignored and do not influence
  the outcome or appear in missing_datasets.
"""

from dataclasses import dataclass
import hashlib
import re
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple, Union

# Sentinel constants for oracle verdicts
ORACLE_TRIGGERED: str = "TRIGGERED"
ORACLE_BLOCKED: str = "BLOCKED"


@dataclass(frozen=True)
class OracleDecision:
    """Immutable decision derived independently by the reference oracle.

    Attributes:
        verdict:          "TRIGGERED" or "BLOCKED".
        missing_datasets: Deterministically sorted tuple of required dataset names
                          that are not in the READY state. Empty tuple when
                          verdict is TRIGGERED.
        pipeline_name:    Echoed pipeline identifier for traceability.
    """

    verdict: str
    missing_datasets: Tuple[str, ...]
    pipeline_name: str

    def is_triggered(self) -> bool:
        """Return True iff the decision verdict is TRIGGERED."""
        return self.verdict == ORACLE_TRIGGERED

    def is_blocked(self) -> bool:
        """Return True iff the decision verdict is BLOCKED."""
        return self.verdict == ORACLE_BLOCKED


def is_dataset_ready(state_repr: Any) -> bool:
    """Determine whether a single dataset state representation is READY.

    Supports:
    - ``DatasetState`` objects with an ``is_ready()`` method or ``status`` attribute.
    - Dictionaries containing a ``"status"`` key.
    - String statuses (e.g. ``"READY"``, ``"ready"``).
    - Custom objects with a ``status`` attribute or ``is_ready()`` callable.

    Non-READY conditions:
    - ``None`` (dataset absent from states dict or explicitly set to None).
    - String status not equal to ``"READY"`` (e.g. ``"MISSING"``, ``"FAILED"``).
    - Dict with status != ``"READY"``.
    - Object with ``is_ready()`` returning False or ``status`` != ``"READY"``.

    Args:
        state_repr: Arbitrary representation of a dataset's current state.

    Returns:
        True iff the state unambiguously represents a READY dataset.
    """
    if state_repr is None:
        return False

    # Check for callable is_ready() method (e.g. DatasetState)
    if hasattr(state_repr, "is_ready") and callable(state_repr.is_ready):
        try:
            return bool(state_repr.is_ready())
        except Exception:
            return False

    # Check for status attribute (e.g. dataclasses or custom models)
    if hasattr(state_repr, "status"):
        val = getattr(state_repr, "status")
        return isinstance(val, str) and val.strip().upper() == "READY"

    # Check for dictionary representation
    if isinstance(state_repr, dict):
        status_val = state_repr.get("status")
        return isinstance(status_val, str) and status_val.strip().upper() == "READY"

    # Check for raw string status
    if isinstance(state_repr, str):
        return state_repr.strip().upper() == "READY"

    return False


def oracle_evaluate_all(
    config_or_required: Union[Any, Iterable[str]],
    states: Dict[str, Any],
    pipeline_name: Optional[str] = None,
) -> OracleDecision:
    """Derive expected trigger/block decisions from required datasets and states.

    This function implements ALL-condition semantics completely independently
    from the production condition engine.

    Args:
        config_or_required: A configuration object having a ``required_datasets``
                            attribute (such as ``PipelineConfig``), or any iterable
                            of required dataset name strings.
        states: Mapping of dataset_name -> state representation. May contain
                keys not in required_datasets (which are ignored).
        pipeline_name: Optional pipeline name. Defaults to config's
                       ``pipeline_name`` if present, else ``"unnamed_pipeline"``.

    Returns:
        An ``OracleDecision`` containing verdict, sorted missing_datasets tuple,
        and pipeline_name.
    """
    # 1. Resolve required datasets and pipeline name
    if (
        getattr(config_or_required, "freshness_windows_seconds", None)
        or getattr(config_or_required, "condition_rule", None)
        or getattr(config_or_required, "partition_mode", "UNPARTITIONED") != "UNPARTITIONED"
    ):
        raise ValueError(
            "Independent oracle currently supports UNPARTITIONED ALL-only semantics "
            "without freshness windows, partitions, or generalized condition_rule expressions."
        )
    if hasattr(config_or_required, "required_datasets"):
        required: Set[str] = set(config_or_required.required_datasets)
        derived_name = getattr(config_or_required, "pipeline_name", "unnamed_pipeline")
    else:
        required = set(config_or_required)
        derived_name = "unnamed_pipeline"

    p_name = pipeline_name if pipeline_name is not None else derived_name

    # 2. Check readiness of each required dataset in deterministic alphabetical order
    missing: List[str] = []
    for name in sorted(required):
        state_val = states.get(name) if states else None
        if not is_dataset_ready(state_val):
            missing.append(name)

    # 3. Derive verdict
    if missing:
        return OracleDecision(
            verdict=ORACLE_BLOCKED,
            missing_datasets=tuple(missing),
            pipeline_name=p_name,
        )

    return OracleDecision(
        verdict=ORACLE_TRIGGERED,
        missing_datasets=(),
        pipeline_name=p_name,
    )


# ---------------------------------------------------------------------------
# Independent Workload-Level Oracle & Trigger-Key Derivation
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class OracleExpectedRun:
    """An expected logical run computed independently by the reference oracle.

    Attributes:
        trigger_key:      Deterministic SHA-256 key computed independently from
                          pipeline_name and sorted dataset versions.
        trigger_versions: Mapping of dataset_name -> version that triggered this run.
        pipeline_name:    Pipeline identifier.
        trigger_index:    0-based ordinal index of this run in the workload execution.
    """

    trigger_key: str
    trigger_versions: Dict[str, str]
    pipeline_name: str
    trigger_index: int = 0


@dataclass(frozen=True)
class OracleTraceResult:
    """The ground-truth oracle result for an entire workload event trace.

    Attributes:
        expected_runs:           Chronological list of OracleExpectedRun instances.
        final_verdict:           "TRIGGERED" if at least one run was expected, else "BLOCKED".
        final_missing_datasets:  Tuple of required datasets not yet ready at end of trace.
        final_accepted_versions: Mapping of required dataset name -> highest accepted version.
        total_runs_expected:     Total count of expected unique runs (len of expected_runs).
    """

    expected_runs: List[OracleExpectedRun]
    final_verdict: str
    final_missing_datasets: Tuple[str, ...]
    final_accepted_versions: Dict[str, str]
    total_runs_expected: int


def oracle_compute_trigger_key(
    pipeline_name: str,
    required_datasets: Iterable[str],
    dataset_versions: Dict[str, str],
) -> str:
    """Compute deterministic trigger key independently without importing src.engine.

    Uses SHA-256 over:
      pipeline_name | dataset1=version1 | dataset2=version2 | ...
    with dataset names sorted alphabetically.

    Args:
        pipeline_name:     Name of the pipeline.
        required_datasets: Iterable of required dataset names.
        dataset_versions:  Mapping of dataset_name -> accepted version string.

    Returns:
        64-character SHA-256 hex digest string.
    """
    parts = [pipeline_name]
    for name in sorted(required_datasets):
        version = dataset_versions.get(name, "MISSING")
        parts.append(f"{name}={version}")
    raw = "|".join(parts)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _oracle_parse_sequence(version: str) -> Optional[int]:
    """Parse numeric suffix from a version string (independent helper)."""
    m = re.fullmatch(r"[a-zA-Z]*(\d+)", version.strip())
    if m:
        return int(m.group(1))
    return None


def oracle_evaluate_workload(
    config_or_required: Union[Any, Iterable[str]],
    workload: Iterable[Any],
    pipeline_name: Optional[str] = None,
) -> OracleTraceResult:
    """Evaluate an entire workload event trace independently from src.engine.

    Contract:
    1. Tracks highest accepted sequence per dataset.
    2. Rejects stale events (incoming sequence < accepted_sequence, or equal
       sequence with conflicting version).
    3. Rejects duplicate event replays (same event_id, or equal sequence and version).
    4. Evaluates ALL condition whenever an accepted event arrives.
    5. Calculates expected logical trigger keys independently.
    6. Emits a new expected run whenever a new unique trigger key is formed.

    Args:
        config_or_required: A configuration object having a ``required_datasets``
                            attribute, or any iterable of required dataset names.
        workload:           Chronological iterable of TimedEvents or DatasetEvents.
        pipeline_name:      Optional pipeline name override.

    Returns:
        An ``OracleTraceResult`` containing the expected runs and final state.
    """
    if (
        getattr(config_or_required, "freshness_windows_seconds", None)
        or getattr(config_or_required, "condition_rule", None)
        or getattr(config_or_required, "partition_mode", "UNPARTITIONED") != "UNPARTITIONED"
    ):
        raise ValueError(
            "Independent oracle currently supports UNPARTITIONED ALL-only workloads "
            "without freshness windows, partitions, or generalized condition_rule expressions."
        )
    if hasattr(config_or_required, "required_datasets"):
        required = set(config_or_required.required_datasets)
        derived_name = getattr(config_or_required, "pipeline_name", "unnamed_pipeline")
    else:
        required = set(config_or_required)
        derived_name = "unnamed_pipeline"

    p_name = pipeline_name if pipeline_name is not None else derived_name

    # State tracking
    accepted_states: Dict[str, Dict[str, Any]] = {}
    seen_event_ids: Set[str] = set()
    expected_runs: List[OracleExpectedRun] = []
    triggered_keys: Set[str] = set()

    for item in workload:
        # Extract underlying event
        ev = item.event if hasattr(item, "event") else item
        ds_name = getattr(ev, "dataset_name", None)
        if not ds_name or ds_name not in required:
            # Unconfigured or unknown dataset: ignored by oracle
            continue

        version = getattr(ev, "version", "")
        if hasattr(ev, "sequence"):
            seq = getattr(ev, "sequence")
        else:
            seq = _oracle_parse_sequence(version) if version else None

        ev_id = getattr(ev, "event_id", "")
        if not ev_id:
            ts = getattr(ev, "timestamp", "")
            ev_id = hashlib.sha256(f"{ds_name}:{version}:{ts}".encode("utf-8")).hexdigest()[:16]

        # 1. Event-ID Deduplication
        if ev_id and ev_id in seen_event_ids:
            continue

        # 2. Sequence Monotonicity, Mixed-Sequence Guard & Staleness
        curr = accepted_states.get(ds_name)
        if curr is not None:
            curr_seq = curr.get("sequence")
            curr_ver = curr.get("version")

            if curr_seq is not None:
                if seq is None:
                    # Rule A: unsequenced event cannot overwrite sequence-ordered state
                    continue
                if seq < curr_seq:
                    # Rule B: older sequence number
                    continue
                if seq == curr_seq:
                    # Rule C/D: equal sequence (replay or conflict)
                    continue
            elif seq is None and curr_ver == version:
                # Rule F: Legacy unsequenced duplicate check
                continue
            # Otherwise: Rule E (seq > curr_seq) or Rule G (unsequenced -> sequenced transition)

        # 3. Accept Event
        seen_event_ids.add(ev_id)
        accepted_states[ds_name] = {
            "version": version,
            "sequence": seq,
            "event_id": ev_id,
        }

        # 4. Check ALL-condition satisfaction
        all_ready = all(name in accepted_states for name in required)
        if all_ready:
            current_versions = {
                name: accepted_states[name]["version"]
                for name in sorted(required)
            }
            trigger_key = oracle_compute_trigger_key(p_name, required, current_versions)
            if trigger_key not in triggered_keys:
                triggered_keys.add(trigger_key)
                expected_runs.append(
                    OracleExpectedRun(
                        trigger_key=trigger_key,
                        trigger_versions=current_versions,
                        pipeline_name=p_name,
                        trigger_index=len(expected_runs),
                    )
                )

    missing = tuple(sorted(name for name in required if name not in accepted_states))
    final_verdict = ORACLE_TRIGGERED if not missing else ORACLE_BLOCKED
    final_versions = {
        name: accepted_states[name]["version"]
        for name in sorted(required)
        if name in accepted_states
    }

    return OracleTraceResult(
        expected_runs=expected_runs,
        final_verdict=final_verdict,
        final_missing_datasets=missing,
        final_accepted_versions=final_versions,
        total_runs_expected=len(expected_runs),
    )
