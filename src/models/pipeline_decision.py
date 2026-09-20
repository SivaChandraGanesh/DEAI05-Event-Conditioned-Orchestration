"""
Data model for the engine's trigger decision.

PipelineDecision is the output of the condition evaluator.  It carries the
verdict (TRIGGERED / BLOCKED), the current snapshot of all dataset states,
and — when blocked — a list of which datasets are still missing.
"""

from dataclasses import dataclass, field
from typing import Dict, List

from src.models.dataset_state import DatasetState

# Verdict sentinel values.
VERDICT_TRIGGERED: str = "TRIGGERED"
VERDICT_BLOCKED: str = "BLOCKED"


@dataclass(frozen=True)
class PipelineDecision:
    """Immutable output of one condition-evaluation pass.

    Attributes:
        verdict:          VERDICT_TRIGGERED or VERDICT_BLOCKED.
        missing_datasets: Dataset names that are still MISSING.
                          Empty list when verdict is TRIGGERED.
        dataset_snapshot: Read-only copy of all dataset states at
                          the moment of evaluation.
        pipeline_name:    Name of the pipeline this decision belongs to.
    """

    verdict: str
    missing_datasets: tuple  # tuple for hashability; convert from list on create
    dataset_snapshot: Dict[str, DatasetState]
    pipeline_name: str

    def is_triggered(self) -> bool:
        """Return True iff the pipeline should fire."""
        return self.verdict == VERDICT_TRIGGERED

    def is_blocked(self) -> bool:
        """Return True iff the pipeline is still waiting."""
        return self.verdict == VERDICT_BLOCKED
