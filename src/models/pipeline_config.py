"""
Data model for a pipeline configuration.

A PipelineConfig is constructed by the config loader and is read-only after
creation.  The condition engine and state manager work only with this object —
they never reference dataset names or conditions directly.
"""

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, FrozenSet, Mapping, Optional

if TYPE_CHECKING:
    from src.engine.grammar.ast import RuleNode

PARTITION_MODE_UNPARTITIONED: str = "UNPARTITIONED"
PARTITION_MODE_SAME_PARTITION: str = "SAME_PARTITION"
VALID_PARTITION_MODES: FrozenSet[str] = frozenset(
    {PARTITION_MODE_UNPARTITIONED, PARTITION_MODE_SAME_PARTITION}
)


@dataclass(frozen=True)
class PipelineConfig:
    """Immutable representation of a loaded pipeline configuration.

    Configuration policy:
        - Legacy mode (``condition_rule is None``): ``trigger_condition`` defaults
          to ``"ALL"`` and preserves existing ``ALL``-only evaluation and dispatch.
        - Rule expression mode (``condition_rule`` provided): ``condition_rule``
          is parsed and statically validated against ``required_datasets`` upon
          construction, storing the immutable AST in ``parsed_rule``.
        - Freshness mode (``freshness_windows_seconds`` provided): maps
          configured dataset names to positive finite window durations (seconds),
          frozen in an immutable mapping proxy.
        - Conflict policy: specifying both a legacy condition other than
          ``"RULE"`` (such as ``trigger_condition="ALL"`` or ``"ANY"``) and
          ``condition_rule`` is rejected with ``ValueError`` rather than
          silently executing legacy ``ALL`` semantics.
    """

    pipeline_name: str
    required_datasets: FrozenSet[str]
    trigger_condition: Optional[str] = None
    condition_rule: Optional[str] = None
    freshness_windows_seconds: Optional[Mapping[str, float]] = None
    partition_mode: str = PARTITION_MODE_UNPARTITIONED
    parsed_rule: Optional["RuleNode"] = field(
        default=None, init=False, repr=False, compare=False
    )

    def __post_init__(self) -> None:
        if not self.pipeline_name or not self.pipeline_name.strip():
            raise ValueError("pipeline_name must be a non-empty string.")
        if not self.required_datasets:
            raise ValueError("required_datasets must contain at least one dataset.")

        if not isinstance(self.partition_mode, str) or not self.partition_mode.strip():
            raise ValueError("partition_mode must be a non-empty string.")
        normalized_pm = self.partition_mode.strip().upper()
        if normalized_pm not in VALID_PARTITION_MODES:
            raise ValueError(
                f"Unsupported partition_mode {self.partition_mode!r}. "
                f"Expected one of {sorted(VALID_PARTITION_MODES)}."
            )
        object.__setattr__(self, "partition_mode", normalized_pm)

        if self.freshness_windows_seconds is not None:
            from src.engine.freshness import validate_freshness_windows

            frozen_windows = validate_freshness_windows(
                self.freshness_windows_seconds, self.required_datasets
            )
            object.__setattr__(self, "freshness_windows_seconds", frozen_windows)

        if self.condition_rule is not None:
            if not isinstance(self.condition_rule, str) or not self.condition_rule.strip():
                raise ValueError("condition_rule must be a non-empty string when provided.")

            if self.trigger_condition is None:
                object.__setattr__(self, "trigger_condition", "RULE")
            else:
                if (
                    not isinstance(self.trigger_condition, str)
                    or not self.trigger_condition.strip()
                ):
                    raise ValueError("trigger_condition must be a non-empty string.")
                normalized_tc = self.trigger_condition.strip().upper()
                if normalized_tc != "RULE":
                    raise ValueError(
                        f"Conflicting configuration: 'condition_rule' cannot be combined "
                        f"with legacy trigger_condition={self.trigger_condition!r}. "
                        f"Omit 'trigger_condition' or set it to 'RULE'."
                    )
                object.__setattr__(self, "trigger_condition", "RULE")

            from src.engine.grammar.parser import parse_rule

            normalized_rule = self.condition_rule.strip()
            ast = parse_rule(normalized_rule, allowed_datasets=self.required_datasets)
            object.__setattr__(self, "condition_rule", normalized_rule)
            object.__setattr__(self, "parsed_rule", ast)
        else:
            if self.trigger_condition is None:
                object.__setattr__(self, "trigger_condition", "ALL")
            else:
                if (
                    not isinstance(self.trigger_condition, str)
                    or not self.trigger_condition.strip()
                ):
                    raise ValueError("trigger_condition must be a non-empty string.")
                if self.trigger_condition.strip().upper() == "RULE":
                    raise ValueError(
                        "trigger_condition='RULE' requires a non-empty 'condition_rule' expression."
                    )

    @property
    def has_condition_rule(self) -> bool:
        """Return True when configured with a parsed generalized condition_rule."""
        return self.parsed_rule is not None

    @property
    def has_freshness_windows(self) -> bool:
        """Return True when at least one dataset has a configured freshness window."""
        return bool(self.freshness_windows_seconds)

    @property
    def is_partitioned(self) -> bool:
        """Return True when the pipeline uses SAME_PARTITION dependency semantics."""
        return self.partition_mode == PARTITION_MODE_SAME_PARTITION

    def get_freshness_window(self, dataset_name: str) -> Optional[float]:
        """Return the configured freshness window in seconds, or None if unset."""
        if not self.freshness_windows_seconds:
            return None
        return self.freshness_windows_seconds.get(dataset_name)

    def __hash__(self) -> int:
        fresh_items = (
            tuple(sorted(self.freshness_windows_seconds.items()))
            if self.freshness_windows_seconds is not None
            else None
        )
        return hash(
            (
                self.pipeline_name,
                self.required_datasets,
                self.trigger_condition,
                self.condition_rule,
                fresh_items,
                self.partition_mode,
            )
        )
