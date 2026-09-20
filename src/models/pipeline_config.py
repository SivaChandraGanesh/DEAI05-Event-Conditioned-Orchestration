"""
Data model for a pipeline configuration.

A PipelineConfig is constructed by the config loader and is read-only after
creation.  The condition engine and state manager work only with this object —
they never reference dataset names or conditions directly.
"""

from dataclasses import dataclass, field
from typing import FrozenSet


@dataclass(frozen=True)
class PipelineConfig:
    """Immutable representation of a loaded pipeline configuration.

    Attributes:
        pipeline_name:      Unique identifier for this pipeline.
        required_datasets:  Frozenset of dataset identity strings that must
                            be READY before the pipeline can be triggered.
        trigger_condition:  Name of the condition evaluator to apply, e.g.
                            "ALL".  Future values: "ANY", "QUORUM", etc.
    """

    pipeline_name: str
    required_datasets: FrozenSet[str]
    trigger_condition: str

    def __post_init__(self) -> None:
        if not self.pipeline_name or not self.pipeline_name.strip():
            raise ValueError("pipeline_name must be a non-empty string.")
        if not self.required_datasets:
            raise ValueError("required_datasets must contain at least one dataset.")
        if not self.trigger_condition or not self.trigger_condition.strip():
            raise ValueError("trigger_condition must be a non-empty string.")
