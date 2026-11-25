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

from datetime import datetime
from typing import Callable, Dict, List, Optional, Union

from src.engine.freshness import (
    FreshnessStatus,
    evaluate_dataset_freshness,
    resolve_evaluation_time,
)
from src.models.dataset_state import DatasetState, STATUS_READY, validate_partition_key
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


class PartitionMismatchError(ValueError):
    """Raised when an event or state snapshot violates the pipeline partition contract."""


# ---------------------------------------------------------------------------
# Public entry point
# ---------------------------------------------------------------------------

def evaluate_condition(
    config: PipelineConfig,
    states: Dict[str, DatasetState],
    *,
    evaluation_time: Optional[Union[datetime, Callable[[], datetime]]] = None,
    partition_key: Optional[str] = None,
) -> PipelineDecision:
    """Evaluate the pipeline's trigger condition against the current dataset states."""
    condition = config.trigger_condition  # already upper-cased by config_loader

    validated_pk = validate_partition_key(partition_key)
    if config.is_partitioned:
        if validated_pk is None:
            raise PartitionMismatchError(
                f"partition_key is required when evaluating partition-aware pipeline "
                f"'{config.pipeline_name}'."
            )
    elif validated_pk is not None:
        raise PartitionMismatchError(
            f"partition_key={validated_pk!r} cannot be evaluated against unpartitioned "
            f"pipeline '{config.pipeline_name}'."
        )

    for ds_name in config.required_datasets:
        ds = states.get(ds_name)
        if ds is not None and ds.partition_key is not None and ds.partition_key != validated_pk:
            raise PartitionMismatchError(
                f"Cross-partition state mismatch for dataset '{ds_name}': "
                f"expected partition {validated_pk!r}, got {ds.partition_key!r}."
            )
        if ds is not None and not config.is_partitioned and ds.partition_key is not None:
            raise PartitionMismatchError(
                f"Partitioned state ({ds.partition_key!r}) supplied to unpartitioned "
                f"pipeline '{config.pipeline_name}'."
            )

    if config.condition_rule is not None or condition == "RULE":
        if config.parsed_rule is None:
            raise UnsupportedConditionError(
                "condition_rule configuration has no parsed AST for runtime evaluation."
            )
        from src.engine.grammar.evaluator import (
            TruthValue,
            evaluate_config_rule,
            validate_all_equivalent_runtime_rule,
        )

        validate_all_equivalent_runtime_rule(
            config.parsed_rule, config.required_datasets
        )
        return _eval_validated_rule(
            config,
            states,
            evaluation_time=evaluation_time,
            partition_key=validated_pk,
            evaluate_config_rule_fn=evaluate_config_rule,
            truth_true=TruthValue.TRUE,
        )

    evaluator = _EVALUATORS.get(condition)
    if evaluator is None:
        raise UnsupportedConditionError(
            f"Condition type '{condition}' is not supported. "
            f"Supported conditions: {sorted(_EVALUATORS.keys())}."
        )

    return evaluator(
        config,
        states,
        evaluation_time=evaluation_time,
        partition_key=validated_pk,
    )


# ---------------------------------------------------------------------------
# ALL evaluator
# ---------------------------------------------------------------------------

def _eval_all(
    config: PipelineConfig,
    states: Dict[str, DatasetState],
    *,
    evaluation_time: Optional[Union[datetime, Callable[[], datetime]]] = None,
    partition_key: Optional[str] = None,
) -> PipelineDecision:
    """Evaluate the ALL condition, honoring configured freshness windows and partition scope."""
    missing: List[str] = []
    expired: List[str] = []
    future: List[str] = []
    eval_iso: Optional[str] = None

    if config.has_freshness_windows:
        eval_dt = resolve_evaluation_time(evaluation_time)
        eval_iso = eval_dt.isoformat()
        for name in sorted(config.required_datasets):
            window = config.get_freshness_window(name)
            ds = states.get(name)
            check = evaluate_dataset_freshness(name, ds, window, eval_dt)
            if check.status in (FreshnessStatus.MISSING, FreshnessStatus.FAILED):
                missing.append(name)
            elif check.status == FreshnessStatus.EXPIRED:
                expired.append(name)
            elif check.status == FreshnessStatus.FUTURE:
                future.append(name)
    else:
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

    if missing or expired or future:
        return PipelineDecision(
            verdict=VERDICT_BLOCKED,
            missing_datasets=tuple(missing),
            dataset_snapshot=snapshot,
            pipeline_name=config.pipeline_name,
            expired_datasets=tuple(expired),
            future_datasets=tuple(future),
            evaluation_time=eval_iso,
            partition_key=partition_key,
        )

    return PipelineDecision(
        verdict=VERDICT_TRIGGERED,
        missing_datasets=(),
        dataset_snapshot=snapshot,
        pipeline_name=config.pipeline_name,
        expired_datasets=(),
        future_datasets=(),
        evaluation_time=eval_iso,
        partition_key=partition_key,
    )


def _eval_validated_rule(
    config: PipelineConfig,
    states: Dict[str, DatasetState],
    *,
    evaluation_time: Optional[Union[datetime, Callable[[], datetime]]],
    partition_key: Optional[str],
    evaluate_config_rule_fn: object,
    truth_true: object,
) -> PipelineDecision:
    """Execute a runtime-validated ALL-equivalent rule through the K3 AST evaluator."""
    rule_result = evaluate_config_rule_fn(  # type: ignore[operator]
        config,
        states,
        evaluation_time=evaluation_time,
        partition_key=partition_key,
    )
    snapshot: Dict[str, DatasetState] = {
        name: DatasetState.from_dict(states[name].to_dict())
        for name in config.required_datasets
        if name in states
    }
    missing = tuple(
        sorted(set(rule_result.missing_datasets) | set(rule_result.false_datasets))
    )
    verdict = (
        VERDICT_TRIGGERED
        if rule_result.truth_value == truth_true
        else VERDICT_BLOCKED
    )
    return PipelineDecision(
        verdict=verdict,
        missing_datasets=() if verdict == VERDICT_TRIGGERED else missing,
        dataset_snapshot=snapshot,
        pipeline_name=config.pipeline_name,
        expired_datasets=rule_result.expired_datasets,
        future_datasets=rule_result.future_datasets,
        evaluation_time=rule_result.evaluation_time,
        partition_key=rule_result.partition_key,
    )


# ---------------------------------------------------------------------------
# Evaluator registry
# Extend this dict to add new condition types (ANY, QUORUM, …).
# The key must be the upper-cased condition string stored in PipelineConfig.
# ---------------------------------------------------------------------------

_EVALUATORS = {
    "ALL": _eval_all,
}
