"""
Data model for the engine's trigger decision.

PipelineDecision is the output of the condition evaluator.  It carries the
verdict (TRIGGERED / BLOCKED), the current snapshot of all dataset states,
and — when blocked — a list of which datasets are still missing.
"""

from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

from src.models.dataset_state import DatasetState

# Verdict sentinel values.
VERDICT_TRIGGERED: str = "TRIGGERED"
VERDICT_BLOCKED: str = "BLOCKED"


@dataclass(frozen=True)
class PipelineDecision:
    """Immutable output of one condition-evaluation pass.

    Attributes:
        verdict:          VERDICT_TRIGGERED or VERDICT_BLOCKED.
        missing_datasets: Dataset names that are still MISSING (or failed).
                          Empty tuple when verdict is TRIGGERED.
        dataset_snapshot: Read-only copy of all dataset states at
                          the moment of evaluation.
        pipeline_name:    Name of the pipeline this decision belongs to.
        expired_datasets: Dataset names that are READY on disk but expired
                          relative to their configured freshness window.
        future_datasets:  Dataset names whose event timestamp is in the future
                          relative to evaluation_time.
        evaluation_time:  UTC ISO-8601 reference timestamp used when freshness
                          was evaluated, else None.
    """

    verdict: str
    missing_datasets: tuple  # tuple for hashability; convert from list on create
    dataset_snapshot: Dict[str, DatasetState]
    pipeline_name: str
    expired_datasets: Tuple[str, ...] = ()
    future_datasets: Tuple[str, ...] = ()
    evaluation_time: Optional[str] = None
    partition_key: Optional[str] = None

    def is_triggered(self) -> bool:
        """Return True iff the pipeline should fire."""
        return self.verdict == VERDICT_TRIGGERED

    def is_blocked(self) -> bool:
        """Return True iff the pipeline is still waiting."""
        return self.verdict == VERDICT_BLOCKED
