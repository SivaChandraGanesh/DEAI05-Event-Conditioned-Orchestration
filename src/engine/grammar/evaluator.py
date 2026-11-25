"""Pure Kleene strong three-valued evaluator for DEAI-05 condition ASTs.

This module evaluates parsed condition ASTs against explicitly supplied
three-valued dataset states (``TruthValue.TRUE``, ``TruthValue.FALSE``,
``TruthValue.UNKNOWN``).  It performs zero storage I/O, never dispatches
pipelines, never creates logical runs, and uses iterative stack-based
traversal so long Boolean chains cannot hit Python recursion limits.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Callable, Dict, FrozenSet, Iterable, List, Mapping, Optional, Sequence, Set, Tuple, Union

from src.engine.freshness import (
    FAILURE_DATASET_STATUSES,
    FreshnessStatus,
    evaluate_dataset_freshness,
    resolve_evaluation_time,
)
from src.engine.grammar.ast import (
    AllNode,
    AndNode,
    AnyNode,
    AtLeastNode,
    DatasetNode,
    NotNode,
    OrNode,
    RuleNode,
)
from src.engine.grammar.errors import (
    ERR_GRAM_002,
    ERR_GRAM_003,
    ERR_GRAM_004,
    ERR_GRAM_006,
    ERR_GRAM_007,
    RuleValidationError,
)
from src.engine.grammar.parser import validate_rule_datasets
from src.models.dataset_state import (
    DatasetState,
    STATUS_MISSING,
    STATUS_READY,
    validate_partition_key,
)


class RuleEvaluationError(ValueError):
    """Raised when rule evaluation receives invalid AST nodes or inputs."""


class TruthValue(str, Enum):
    """Kleene strong three-valued truth constants."""

    TRUE = "TRUE"
    FALSE = "FALSE"
    UNKNOWN = "UNKNOWN"

    def __bool__(self) -> bool:
        raise TypeError(
            "TruthValue cannot be converted to Python bool; compare explicitly "
            "with TruthValue.TRUE, TruthValue.FALSE, or TruthValue.UNKNOWN."
        )


@dataclass(frozen=True)
class RuleEvaluationResult:
    """Immutable three-valued evaluation output with factual dependency diagnostics."""

    truth_value: TruthValue
    referenced_datasets: Tuple[str, ...]
    true_datasets: Tuple[str, ...]
    false_datasets: Tuple[str, ...]
    unknown_datasets: Tuple[str, ...]
    diagnostic_summary: str
    missing_datasets: Tuple[str, ...] = ()
    expired_datasets: Tuple[str, ...] = ()
    future_datasets: Tuple[str, ...] = ()
    evaluation_time: Optional[str] = None
    partition_key: Optional[str] = None

    def is_satisfied(self) -> bool:
        """Return True iff the evaluated three-valued result is TruthValue.TRUE."""
        return self.truth_value == TruthValue.TRUE


def _require_truth_value(value: object, *, label: str = "operand") -> TruthValue:
    if not isinstance(value, TruthValue):
        raise RuleEvaluationError(
            f"Expected TruthValue for {label}, got {type(value).__name__} ({value!r})."
        )
    return value


def kleene_and(left: TruthValue, right: TruthValue) -> TruthValue:
    """Strong Kleene conjunction (K3 AND)."""
    l_val = _require_truth_value(left, label="left AND operand")
    r_val = _require_truth_value(right, label="right AND operand")
    if l_val == TruthValue.FALSE or r_val == TruthValue.FALSE:
        return TruthValue.FALSE
    if l_val == TruthValue.TRUE and r_val == TruthValue.TRUE:
        return TruthValue.TRUE
    return TruthValue.UNKNOWN


def kleene_or(left: TruthValue, right: TruthValue) -> TruthValue:
    """Strong Kleene disjunction (K3 OR)."""
    l_val = _require_truth_value(left, label="left OR operand")
    r_val = _require_truth_value(right, label="right OR operand")
    if l_val == TruthValue.TRUE or r_val == TruthValue.TRUE:
        return TruthValue.TRUE
    if l_val == TruthValue.FALSE and r_val == TruthValue.FALSE:
        return TruthValue.FALSE
    return TruthValue.UNKNOWN


def kleene_not(operand: TruthValue) -> TruthValue:
    """Strong Kleene negation (K3 NOT)."""
    val = _require_truth_value(operand, label="NOT operand")
    if val == TruthValue.TRUE:
        return TruthValue.FALSE
    if val == TruthValue.FALSE:
        return TruthValue.TRUE
    return TruthValue.UNKNOWN


def _validate_combinator_datasets(
    datasets: object,
    combinator_name: str,
) -> Tuple[str, ...]:
    if not isinstance(datasets, (tuple, list)):
        raise RuleEvaluationError(
            f"{combinator_name} datasets must be a tuple or list, got {type(datasets).__name__}."
        )
    if len(datasets) == 0:
        raise RuleValidationError(
            ERR_GRAM_002,
            f"{combinator_name}() requires at least one dataset reference.",
        )
    seen: Set[str] = set()
    validated: List[str] = []
    for item in datasets:
        if not isinstance(item, str) or not item.strip():
            raise RuleValidationError(
                ERR_GRAM_007,
                f"Invalid dataset reference {item!r} inside {combinator_name}().",
            )
        if item in seen:
            raise RuleValidationError(
                ERR_GRAM_006,
                f"Duplicate dataset '{item}' in {combinator_name}().",
            )
        seen.add(item)
        validated.append(item)
    return tuple(validated)


def eval_all(values: Sequence[TruthValue]) -> TruthValue:
    """Evaluate ALL combinator over explicit TruthValue operands."""
    if not values:
        raise RuleValidationError(ERR_GRAM_002, "ALL() requires at least one operand.")
    has_unknown = False
    for val in values:
        tv = _require_truth_value(val, label="ALL operand")
        if tv == TruthValue.FALSE:
            return TruthValue.FALSE
        if tv == TruthValue.UNKNOWN:
            has_unknown = True
    return TruthValue.UNKNOWN if has_unknown else TruthValue.TRUE


def eval_any(values: Sequence[TruthValue]) -> TruthValue:
    """Evaluate ANY combinator over explicit TruthValue operands."""
    if not values:
        raise RuleValidationError(ERR_GRAM_002, "ANY() requires at least one operand.")
    has_unknown = False
    for val in values:
        tv = _require_truth_value(val, label="ANY operand")
        if tv == TruthValue.TRUE:
            return TruthValue.TRUE
        if tv == TruthValue.UNKNOWN:
            has_unknown = True
    return TruthValue.UNKNOWN if has_unknown else TruthValue.FALSE


def eval_at_least(threshold: int, values: Sequence[TruthValue]) -> TruthValue:
    """Evaluate AT_LEAST(k, ...) quorum combinator over explicit TruthValue operands."""
    if isinstance(threshold, bool) or not isinstance(threshold, int) or threshold <= 0:
        raise RuleValidationError(
            ERR_GRAM_003,
            f"AT_LEAST() quorum threshold must be a positive integer >= 1, got {threshold!r}.",
        )
    if not values:
        raise RuleValidationError(ERR_GRAM_002, "AT_LEAST() requires at least one operand.")
    if threshold > len(values):
        raise RuleValidationError(
            ERR_GRAM_004,
            f"AT_LEAST() threshold {threshold} exceeds operand count {len(values)}.",
        )

    true_count = 0
    unknown_count = 0
    for val in values:
        tv = _require_truth_value(val, label="AT_LEAST operand")
        if tv == TruthValue.TRUE:
            true_count += 1
        elif tv == TruthValue.UNKNOWN:
            unknown_count += 1

    if true_count >= threshold:
        return TruthValue.TRUE
    if true_count + unknown_count < threshold:
        return TruthValue.FALSE
    return TruthValue.UNKNOWN


def _validate_truth_mapping(
    dataset_truth_values: Mapping[str, TruthValue],
) -> Dict[str, TruthValue]:
    if not isinstance(dataset_truth_values, Mapping):
        raise RuleEvaluationError(
            f"dataset_truth_values must be a mapping, got {type(dataset_truth_values).__name__}."
        )
    validated: Dict[str, TruthValue] = {}
    for key, val in dataset_truth_values.items():
        if not isinstance(key, str) or not key.strip():
            raise RuleEvaluationError(
                f"Dataset name key must be a non-empty string, got {key!r}."
            )
        validated[key] = _require_truth_value(val, label=f"dataset '{key}'")
    return validated


def _lookup_dataset_truth(
    dataset_name: str,
    truth_map: Mapping[str, TruthValue],
) -> TruthValue:
    """Absent dataset references default to UNKNOWN (never FALSE)."""
    return truth_map.get(dataset_name, TruthValue.UNKNOWN)


def _evaluate_ast_iterative(
    root: RuleNode,
    truth_map: Mapping[str, TruthValue],
) -> Tuple[TruthValue, Set[str]]:
    """Iteratively validate and evaluate ``root`` without Python call-stack recursion."""
    work_stack: List[Tuple[RuleNode, bool]] = [(root, False)]
    value_stack: List[TruthValue] = []
    referenced: Set[str] = set()

    while work_stack:
        node, visited = work_stack.pop()

        if isinstance(node, DatasetNode):
            if not isinstance(node.name, str) or not node.name.strip():
                raise RuleValidationError(
                    ERR_GRAM_007,
                    f"Invalid dataset identifier {node.name!r} in DatasetNode.",
                )
            referenced.add(node.name)
            value_stack.append(_lookup_dataset_truth(node.name, truth_map))
            continue

        if isinstance(node, AllNode):
            datasets = _validate_combinator_datasets(node.datasets, "ALL")
            referenced.update(datasets)
            operands = [_lookup_dataset_truth(ds, truth_map) for ds in datasets]
            value_stack.append(eval_all(operands))
            continue

        if isinstance(node, AnyNode):
            datasets = _validate_combinator_datasets(node.datasets, "ANY")
            referenced.update(datasets)
            operands = [_lookup_dataset_truth(ds, truth_map) for ds in datasets]
            value_stack.append(eval_any(operands))
            continue

        if isinstance(node, AtLeastNode):
            datasets = _validate_combinator_datasets(node.datasets, "AT_LEAST")
            referenced.update(datasets)
            operands = [_lookup_dataset_truth(ds, truth_map) for ds in datasets]
            value_stack.append(eval_at_least(node.threshold, operands))
            continue

        if isinstance(node, NotNode):
            if not visited:
                work_stack.append((node, True))
                work_stack.append((node.operand, False))
            else:
                operand_val = value_stack.pop()
                value_stack.append(kleene_not(operand_val))
            continue

        if isinstance(node, (AndNode, OrNode)):
            if not visited:
                work_stack.append((node, True))
                work_stack.append((node.right, False))
                work_stack.append((node.left, False))
            else:
                right_val = value_stack.pop()
                left_val = value_stack.pop()
                if isinstance(node, AndNode):
                    value_stack.append(kleene_and(left_val, right_val))
                else:
                    value_stack.append(kleene_or(left_val, right_val))
            continue

        raise RuleEvaluationError(
            f"Unsupported AST node type: {type(node).__name__}."
        )

    if len(value_stack) != 1:
        raise RuleEvaluationError("Internal evaluation stack error: malformed AST.")

    return value_stack[0], referenced


def _build_diagnostic_summary(
    truth_value: TruthValue,
    true_datasets: Tuple[str, ...],
    false_datasets: Tuple[str, ...],
    unknown_datasets: Tuple[str, ...],
) -> str:
    return (
        f"Evaluated to {truth_value.value}: "
        f"TRUE={list(true_datasets)}, "
        f"FALSE={list(false_datasets)}, "
        f"UNKNOWN={list(unknown_datasets)}."
    )


def evaluate_rule(
    node: RuleNode,
    dataset_truth_values: Mapping[str, TruthValue],
    *,
    allowed_datasets: Optional[Iterable[str]] = None,
) -> RuleEvaluationResult:
    """Evaluate a parsed condition AST against explicit dataset truth values.

    Datasets referenced in ``node`` that are absent from ``dataset_truth_values``
    resolve to ``TruthValue.UNKNOWN`` (unless rejected by ``allowed_datasets``).
    Extra entries in ``dataset_truth_values`` unreferenced by ``node`` are ignored.
    """
    truth_map = _validate_truth_mapping(dataset_truth_values)

    if allowed_datasets is not None:
        # Validate AST structure first (if possible) or dataset references directly.
        try:
            validate_rule_datasets(node, allowed_datasets)
        except TypeError as exc:
            raise RuleEvaluationError(str(exc)) from exc

    truth_value, referenced_set = _evaluate_ast_iterative(node, truth_map)

    referenced = tuple(sorted(referenced_set))
    true_list: List[str] = []
    false_list: List[str] = []
    unknown_list: List[str] = []

    for name in referenced:
        tv = _lookup_dataset_truth(name, truth_map)
        if tv == TruthValue.TRUE:
            true_list.append(name)
        elif tv == TruthValue.FALSE:
            false_list.append(name)
        else:
            unknown_list.append(name)

    true_tuple = tuple(true_list)
    false_tuple = tuple(false_list)
    unknown_tuple = tuple(unknown_list)

    return RuleEvaluationResult(
        truth_value=truth_value,
        referenced_datasets=referenced,
        true_datasets=true_tuple,
        false_datasets=false_tuple,
        unknown_datasets=unknown_tuple,
        diagnostic_summary=_build_diagnostic_summary(
            truth_value, true_tuple, false_tuple, unknown_tuple
        ),
    )


def dataset_state_to_truth_value(
    state: Optional[DatasetState],
    *,
    window_seconds: Optional[float] = None,
    evaluation_time_utc: Optional[datetime] = None,
) -> TruthValue:
    """Map an optional ``DatasetState`` to its strong Kleene ``TruthValue``.

    Mapping contract (matches specification Section 4.2 & freshness contract):
    - ``None`` or ``STATUS_MISSING`` -> ``TruthValue.UNKNOWN``
    - ``STATUS_READY`` (no freshness window, or ``FRESH``) -> ``TruthValue.TRUE``
    - ``STATUS_READY`` with ``EXPIRED`` or ``FUTURE`` timestamp -> ``TruthValue.UNKNOWN``
      (stale/insufficient current fresh evidence; never triggers ``NOT`` negatively)
    - ``CORRUPTED`` / ``FAILED`` -> ``TruthValue.FALSE``
    """
    if state is None:
        return TruthValue.UNKNOWN
    if not isinstance(state, DatasetState):
        raise RuleEvaluationError(
            f"Expected DatasetState or None, got {type(state).__name__}."
        )
    if state.status == STATUS_READY:
        if window_seconds is None:
            return TruthValue.TRUE
        freshness = evaluate_dataset_freshness(
            state.dataset_name, state, window_seconds, evaluation_time_utc
        )
        return TruthValue.TRUE if freshness.is_fresh else TruthValue.UNKNOWN
    if state.status == STATUS_MISSING:
        return TruthValue.UNKNOWN
    if state.status in FAILURE_DATASET_STATUSES:
        return TruthValue.FALSE
    raise RuleEvaluationError(
        f"Unsupported DatasetState status '{state.status}' for dataset '{state.dataset_name}'."
    )


def dataset_states_to_truth_values(
    states: Mapping[str, DatasetState],
    *,
    dataset_names: Optional[Iterable[str]] = None,
    freshness_windows_seconds: Optional[Mapping[str, float]] = None,
    evaluation_time: Optional[Union[datetime, Callable[[], datetime]]] = None,
) -> Dict[str, TruthValue]:
    """Convert a mapping of ``DatasetState`` objects to ``TruthValue`` entries.

    When ``dataset_names`` is provided, only those datasets are projected into
    the returned mapping, defaulting any missing entry to ``TruthValue.UNKNOWN``.
    When ``freshness_windows_seconds`` is provided, READY datasets exceeding
    their window or having future timestamps map to ``TruthValue.UNKNOWN``.
    """
    if not isinstance(states, Mapping):
        raise RuleEvaluationError(
            f"states must be a mapping, got {type(states).__name__}."
        )
    keys = (
        sorted(set(dataset_names))
        if dataset_names is not None
        else sorted(states.keys())
    )
    windows = freshness_windows_seconds or {}
    eval_dt = (
        resolve_evaluation_time(evaluation_time)
        if any(windows.get(name) is not None for name in keys)
        else None
    )
    return {
        name: dataset_state_to_truth_value(
            states.get(name),
            window_seconds=windows.get(name),
            evaluation_time_utc=eval_dt,
        )
        for name in keys
    }


def _extract_scoped_states(
    config: "PipelineConfig",
    states: Mapping[object, DatasetState],
    partition_key: Optional[str],
) -> Tuple[Dict[str, DatasetState], Optional[str]]:
    """Resolve a single-partition DatasetState mapping from flat or tuple-keyed states."""
    from src.engine.condition_engine import PartitionMismatchError

    validated_pk = validate_partition_key(partition_key)
    if config.is_partitioned:
        if validated_pk is None:
            raise PartitionMismatchError(
                f"partition_key is required to evaluate partition-aware rule config "
                f"'{config.pipeline_name}'."
            )
    elif validated_pk is not None:
        raise PartitionMismatchError(
            f"partition_key={validated_pk!r} cannot be passed for unpartitioned "
            f"config '{config.pipeline_name}'."
        )

    if not isinstance(states, Mapping):
        raise RuleEvaluationError(
            f"states must be a mapping, got {type(states).__name__}."
        )

    scoped: Dict[str, DatasetState] = {}
    for raw_key, st in states.items():
        if not isinstance(st, DatasetState):
            raise RuleEvaluationError(
                f"Expected DatasetState values in states mapping, got {type(st).__name__}."
            )
        if isinstance(raw_key, tuple):
            if len(raw_key) != 2:
                raise RuleEvaluationError(
                    f"Tuple key in partitioned states must have length 2, got {raw_key!r}."
                )
            ds_name, pk = raw_key
            if pk == validated_pk:
                if st.partition_key is not None and st.partition_key != validated_pk:
                    raise PartitionMismatchError(
                        f"Mismatched partition_key on state '{ds_name}': {st.partition_key!r}."
                    )
                scoped[ds_name] = st
        elif isinstance(raw_key, str):
            if st.partition_key is not None and st.partition_key != validated_pk:
                raise PartitionMismatchError(
                    f"Cross-partition state contamination for dataset '{raw_key}': "
                    f"expected {validated_pk!r}, got {st.partition_key!r}."
                )
            if not config.is_partitioned and st.partition_key is not None:
                raise PartitionMismatchError(
                    f"Partitioned state ({st.partition_key!r}) supplied to unpartitioned "
                    f"pipeline '{config.pipeline_name}'."
                )
            scoped[raw_key] = st
        else:
            raise RuleEvaluationError(
                f"Unsupported state mapping key type {type(raw_key).__name__}."
            )
    return scoped, validated_pk


def validate_all_equivalent_runtime_rule(
    node: RuleNode,
    required_datasets: Iterable[str],
) -> Tuple[str, ...]:
    """Verify that ``node`` belongs to the Semester VII ALL-equivalent runtime subset.

    Supported AST forms:
    - Single ``DatasetNode`` when ``required_datasets`` contains only that dataset.
    - Explicit ``AllNode`` referencing the exact ``required_datasets`` set.
    - ``AndNode`` conjunctions whose leaves are strictly ``DatasetNode`` without
      duplicate dataset references and matching ``required_datasets`` exactly.

    Expressions using ``ANY``, ``AT_LEAST``, ``OR``, ``NOT``, nested ``ALL``
    sub-nodes, duplicate conjunction leaves, unknown references, or omitted
    required datasets are rejected with ``UnsupportedConditionError`` so they
    cannot silently run through ALL-only orchestration.
    """
    from src.engine.condition_engine import UnsupportedConditionError

    req_set = frozenset(required_datasets)
    if not req_set:
        raise UnsupportedConditionError(
            "Runtime rule execution requires non-empty required_datasets."
        )

    if isinstance(node, AllNode):
        leaf_list = list(node.datasets)
        if len(leaf_list) != len(set(leaf_list)):
            raise UnsupportedConditionError(
                "Duplicate dataset references are not permitted in runtime ALL() rules."
            )
    elif isinstance(node, DatasetNode):
        leaf_list = [node.name]
    elif isinstance(node, AndNode):
        leaf_list = []
        seen_and: Set[str] = set()
        stack: List[RuleNode] = [node]
        while stack:
            current = stack.pop()
            if isinstance(current, AndNode):
                stack.append(current.right)
                stack.append(current.left)
            elif isinstance(current, DatasetNode):
                if current.name in seen_and:
                    raise UnsupportedConditionError(
                        f"Duplicate dataset reference '{current.name}' in AND rule is "
                        f"not permitted for ALL-equivalent runtime execution."
                    )
                seen_and.add(current.name)
                leaf_list.append(current.name)
            else:
                raise UnsupportedConditionError(
                    f"Construct '{type(current).__name__}' is not supported for "
                    f"ALL-equivalent runtime execution (use evaluate_config_rule() "
                    f"for standalone evaluation); generalized orchestration dispatch "
                    f"is not yet implemented."
                )
    else:
        raise UnsupportedConditionError(
            f"Construct '{type(node).__name__}' is not supported for "
            f"ALL-equivalent runtime execution (use evaluate_config_rule() "
            f"for standalone evaluation); generalized orchestration dispatch "
            f"is not yet implemented."
        )

    leaf_set = frozenset(leaf_list)
    if leaf_set != req_set:
        missing = sorted(req_set - leaf_set)
        extra = sorted(leaf_set - req_set)
        raise UnsupportedConditionError(
            f"Runtime condition_rule must reference the exact required_datasets "
            f"{sorted(req_set)} (missing={missing}, unknown={extra})."
        )

    return tuple(sorted(leaf_set))


def evaluate_config_rule(
    config: "PipelineConfig",
    states: Mapping[object, DatasetState],
    *,
    evaluation_time: Optional[Union[datetime, Callable[[], datetime]]] = None,
    partition_key: Optional[str] = None,
) -> RuleEvaluationResult:
    """Evaluate a validated ``PipelineConfig`` rule against dataset states.

    Supports both flat per-dataset dicts and tuple-keyed multi-partition state
    mappings (projecting strictly to ``partition_key`` for partition-aware
    pipelines so other partitions never leak into evaluation).
    """
    from src.engine.condition_engine import UnsupportedConditionError

    if config.parsed_rule is not None:
        node: RuleNode = config.parsed_rule
    elif config.trigger_condition == "ALL":
        node = AllNode(tuple(sorted(config.required_datasets)))
    else:
        raise UnsupportedConditionError(
            f"Condition type '{config.trigger_condition}' is not supported for "
            f"three-valued rule evaluation without an explicit 'condition_rule'."
        )

    scoped_states, validated_pk = _extract_scoped_states(
        config, states, partition_key
    )

    eval_dt = (
        resolve_evaluation_time(evaluation_time)
        if config.has_freshness_windows
        else None
    )
    truth_values = dataset_states_to_truth_values(
        scoped_states,
        dataset_names=config.required_datasets,
        freshness_windows_seconds=config.freshness_windows_seconds,
        evaluation_time=eval_dt,
    )
    base_result = evaluate_rule(
        node,
        truth_values,
        allowed_datasets=config.required_datasets,
    )

    missing_list: List[str] = []
    expired_list: List[str] = []
    future_list: List[str] = []
    for name in base_result.referenced_datasets:
        ds = scoped_states.get(name)
        window = config.get_freshness_window(name)
        if ds is None or ds.status == STATUS_MISSING:
            missing_list.append(name)
        elif window is not None and ds.is_ready():
            check = evaluate_dataset_freshness(name, ds, window, eval_dt)
            if check.status == FreshnessStatus.EXPIRED:
                expired_list.append(name)
            elif check.status == FreshnessStatus.FUTURE:
                future_list.append(name)

    eval_iso = eval_dt.isoformat() if eval_dt is not None else None
    summary = base_result.diagnostic_summary
    if config.has_freshness_windows and (expired_list or future_list):
        summary = (
            f"Evaluated to {base_result.truth_value.value}: "
            f"TRUE={list(base_result.true_datasets)}, "
            f"FALSE={list(base_result.false_datasets)}, "
            f"UNKNOWN={list(base_result.unknown_datasets)} "
            f"(expired={expired_list}, future={future_list})."
        )

    return RuleEvaluationResult(
        truth_value=base_result.truth_value,
        referenced_datasets=base_result.referenced_datasets,
        true_datasets=base_result.true_datasets,
        false_datasets=base_result.false_datasets,
        unknown_datasets=base_result.unknown_datasets,
        diagnostic_summary=summary,
        missing_datasets=tuple(missing_list),
        expired_datasets=tuple(expired_list),
        future_datasets=tuple(future_list),
        evaluation_time=eval_iso,
        partition_key=validated_pk,
    )


__all__ = [
    "FAILURE_DATASET_STATUSES",
    "RuleEvaluationError",
    "RuleEvaluationResult",
    "TruthValue",
    "dataset_state_to_truth_value",
    "dataset_states_to_truth_values",
    "eval_all",
    "eval_any",
    "eval_at_least",
    "evaluate_config_rule",
    "evaluate_rule",
    "kleene_and",
    "kleene_not",
    "kleene_or",
]

