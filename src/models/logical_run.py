"""
Data model for a logical pipeline run.

A LogicalRun is created exactly once per unique trigger event and acts as
the idempotency record.  Only the fields needed for the initial prototype
are included.
"""

from dataclasses import dataclass
from typing import Dict


@dataclass(frozen=True)
class LogicalRun:
    """Immutable record of a single triggered pipeline execution.

    Attributes:
        run_id:           A unique identifier for this run (e.g. a UUID4 hex).
        pipeline_name:    The pipeline that was triggered.
        triggered_at:     ISO-8601 timestamp when the run was created.
        trigger_versions: Mapping of dataset_name → version that caused
                          this trigger.  Used for idempotency checks.
    """

    run_id: str
    pipeline_name: str
    triggered_at: str
    trigger_versions: Dict[str, str]

    def to_dict(self) -> dict:
        """Serialize to a plain dict suitable for JSON encoding."""
        return {
            "run_id": self.run_id,
            "pipeline_name": self.pipeline_name,
            "triggered_at": self.triggered_at,
            "trigger_versions": dict(self.trigger_versions),
        }

    @classmethod
    def from_dict(cls, data: dict) -> "LogicalRun":
        """Deserialize from a plain dict produced by to_dict()."""
        return cls(
            run_id=data["run_id"],
            pipeline_name=data["pipeline_name"],
            triggered_at=data["triggered_at"],
            trigger_versions=data["trigger_versions"],
        )
