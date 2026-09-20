"""
Result envelope returned by Orchestrator.process().

``ProcessResult`` wraps the three possible outcomes of processing one event:

1. DUPLICATE_EVENT  — the (dataset, version) pair was already applied;
                      no state change, no condition evaluation, no run creation.
2. BLOCKED          — the event was applied but the condition is not yet satisfied.
3. TRIGGERED        — the condition is satisfied and a logical run was located
                      or created.

All three carry enough information for the caller to log or display a useful
message without knowing the internals of the orchestrator.
"""

from dataclasses import dataclass
from typing import Optional

from src.models.pipeline_decision import PipelineDecision
from src.models.logical_run import LogicalRun

# Outcome sentinel values (upper-cased strings for JSON compatibility).
OUTCOME_DUPLICATE_EVENT: str = "DUPLICATE_EVENT"
OUTCOME_BLOCKED: str = "BLOCKED"
OUTCOME_TRIGGERED: str = "TRIGGERED"


@dataclass(frozen=True)
class ProcessResult:
    """Immutable result of one ``Orchestrator.process()`` call.

    Attributes:
        outcome:         One of OUTCOME_DUPLICATE_EVENT, OUTCOME_BLOCKED,
                         OUTCOME_TRIGGERED.
        dataset_name:    The dataset from the processed event.
        version:         The version from the processed event.
        decision:        The ``PipelineDecision`` from the condition evaluator.
                         ``None`` when outcome is DUPLICATE_EVENT.
        logical_run:     The ``LogicalRun`` that was found or created.
                         ``None`` when outcome is BLOCKED or DUPLICATE_EVENT.
        run_was_new:     True if a new run was just created; False if an
                         existing run was found (idempotent repeat).
                         Meaningful only when outcome is TRIGGERED.
        pipeline_trigger_result: A string identifying the trigger result if a new
                         logical run was created. ``None`` otherwise.
    """

    outcome: str
    dataset_name: str
    version: str
    decision: Optional[PipelineDecision]
    logical_run: Optional[LogicalRun]
    run_was_new: bool
    pipeline_trigger_result: Optional[str] = None

    # ------------------------------------------------------------------
    # Convenience predicates
    # ------------------------------------------------------------------

    def is_duplicate(self) -> bool:
        return self.outcome == OUTCOME_DUPLICATE_EVENT

    def is_blocked(self) -> bool:
        return self.outcome == OUTCOME_BLOCKED

    def is_triggered(self) -> bool:
        return self.outcome == OUTCOME_TRIGGERED
