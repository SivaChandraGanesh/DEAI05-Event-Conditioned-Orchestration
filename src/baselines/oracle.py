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
