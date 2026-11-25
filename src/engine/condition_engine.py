"""
Condition evaluation engine.

Single public entry point::

    decision = evaluate_condition(config, states)

The function reads the trigger condition from ``PipelineConfig``, delegates
to the matching evaluator, and returns a ``PipelineDecision``.

Currently supported conditions
--------------------------------
- ``ALL``  – every required dataset must be READY.

Architecture notes
------------------
- This module is a *pure* evaluation layer.  It reads state; it never writes
  state, creates runs, or calls any pipeline trigger.
- Dataset names come from ``PipelineConfig``; they are never hard-coded here.
- Adding a new condition (ANY, QUORUM, …) means adding one private ``_eval_*``
  function and one entry in ``_EVALUATORS``.  No other file needs to change.
"""

from typing import Dict

from src.models.dataset_state import DatasetState, STATUS_READY
from src.models.pipeline_config import PipelineConfig
from src.models.pipeline_decision import (
    PipelineDecision,
    VERDICT_TRIGGERED,
    VERDICT_BLOCKED,
)


# ---------------------------------------------------------------------------
# Public exception
# ---------------------------------------------------------------------------

class UnsupportedConditionError(ValueError):
    """Raised when the config specifies a condition type that is not yet
    implemented by this engine."""


# ---------------------------------------------------------------------------
# Public entry point
# ---------------------------------------------------------------------------

def evaluate_condition(
    config: PipelineConfig,
    states: Dict[str, DatasetState],
) -> PipelineDecision:
    """Evaluate the pipeline's trigger condition against the current dataset states.

    Args:
        config: Validated pipeline configuration declaring required datasets
                and the condition type (e.g. ``"ALL"``).
        states: Mapping of dataset_name → DatasetState for the datasets
                currently known to the state store.  May contain datasets
                not listed in ``config.required_datasets``; those are ignored.

    Returns:
        A ``PipelineDecision`` with:
        - ``verdict``           – ``VERDICT_TRIGGERED`` or ``VERDICT_BLOCKED``
        - ``missing_datasets``  – tuple of dataset names not yet READY
                                  (empty when TRIGGERED)
        - ``dataset_snapshot``  – copy of states for required datasets only
        - ``pipeline_name``     – echoed from config for traceability

    Raises:
        UnsupportedConditionError: If ``config.trigger_condition`` names a
                                   condition that has not been implemented yet.
    """
    condition = config.trigger_condition  # already upper-cased by config_loader

    evaluator = _EVALUATORS.get(condition)
    if evaluator is None:
        raise UnsupportedConditionError(
            f"Condition type '{condition}' is not supported. "
            f"Supported conditions: {sorted(_EVALUATORS.keys())}."
        )

    return evaluator(config, states)


# ---------------------------------------------------------------------------
# ALL evaluator
# ---------------------------------------------------------------------------

def _eval_all(
    config: PipelineConfig,
    states: Dict[str, DatasetState],
) -> PipelineDecision:
    """Evaluate the ALL condition.

    Returns TRIGGERED only when every dataset in ``config.required_datasets``
    has status READY.  Any dataset absent from ``states`` is treated as MISSING.

    Only the datasets declared in ``config.required_datasets`` are examined;
    any extra keys in ``states`` are silently ignored.
    """
    missing: list[str] = []

    for name in sorted(config.required_datasets):  # sorted for deterministic order
        ds = states.get(name)
        if ds is None or not ds.is_ready():
            missing.append(name)

    # Build a defensive snapshot of the required datasets only (extras excluded).
    snapshot: Dict[str, DatasetState] = {
        name: DatasetState.from_dict(states[name].to_dict())
        for name in config.required_datasets
        if name in states
    }

    if missing:
        return PipelineDecision(
            verdict=VERDICT_BLOCKED,
            missing_datasets=tuple(missing),
            dataset_snapshot=snapshot,
            pipeline_name=config.pipeline_name,
        )

    return PipelineDecision(
        verdict=VERDICT_TRIGGERED,
        missing_datasets=(),
        dataset_snapshot=snapshot,
        pipeline_name=config.pipeline_name,
    )


# ---------------------------------------------------------------------------
# Evaluator registry
# Extend this dict to add new condition types (ANY, QUORUM, …).
# The key must be the upper-cased condition string stored in PipelineConfig.
# ---------------------------------------------------------------------------

_EVALUATORS = {
    "ALL": _eval_all,
}
