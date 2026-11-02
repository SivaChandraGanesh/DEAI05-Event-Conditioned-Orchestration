"""
Baseline implementations and reference oracles for DEAI-05.

Exports:
    - oracle: Independent correctness oracle for ALL-condition semantics.
    - polling_baseline: Polling reference approach and comparative simulation harness.
"""

from src.baselines.oracle import (
    OracleDecision,
    oracle_evaluate_all,
    is_dataset_ready,
    ORACLE_TRIGGERED,
    ORACLE_BLOCKED,
)
from src.baselines.polling_baseline import (
    TimedEvent,
    TriggerRecord,
    ApproachResult,
    BaselineComparison,
    PollingBaseline,
    EventDrivenBaseline,
    compare_baselines,
    make_timed_event,
)

__all__ = [
    "OracleDecision",
    "oracle_evaluate_all",
    "is_dataset_ready",
    "ORACLE_TRIGGERED",
    "ORACLE_BLOCKED",
    "TimedEvent",
    "TriggerRecord",
    "ApproachResult",
    "BaselineComparison",
    "PollingBaseline",
    "EventDrivenBaseline",
    "compare_baselines",
    "make_timed_event",
]
