"""
Data model for a logical pipeline run.

A LogicalRun is created exactly once per unique trigger event and acts as
the idempotency record.  Only the fields needed for the prototype
are included.
"""

from dataclasses import dataclass
from typing import Dict, Optional

from src.models.dataset_state import validate_partition_key

# Run status constants.
RUN_STATUS_PENDING: str = "PENDING"
RUN_STATUS_TRIGGERED: str = "TRIGGERED"


@dataclass(frozen=True)
class LogicalRun:
    """Immutable record of a single triggered pipeline execution.

    Attributes:
        run_id:           A unique identifier for this run (e.g. a UUID4 hex).
        pipeline_name:    The pipeline that was triggered.
        triggered_at:     ISO-8601 timestamp when the run was created.
        trigger_versions: Mapping of dataset_name → version that caused
                          this trigger.  Used for idempotency checks.
        status:           Execution status of the logical run. Defaults to
                          RUN_STATUS_TRIGGERED. A run created before external
                          trigger invocation is marked RUN_STATUS_PENDING and
                          transitions to RUN_STATUS_TRIGGERED once confirmed.
    """

    run_id: str
    pipeline_name: str
    triggered_at: str
    trigger_versions: Dict[str, str]
    status: str = RUN_STATUS_TRIGGERED
    partition_key: Optional[str] = None

    def __post_init__(self) -> None:
        validate_partition_key(self.partition_key)

    def to_dict(self) -> dict:
        """Serialize to a plain dict suitable for JSON encoding."""
        payload = {
            "run_id": self.run_id,
            "pipeline_name": self.pipeline_name,
            "triggered_at": self.triggered_at,
            "trigger_versions": dict(self.trigger_versions),
            "status": self.status,
        }
        if self.partition_key is not None:
            payload["partition_key"] = self.partition_key
        return payload

    @classmethod
    def from_dict(cls, data: dict) -> "LogicalRun":
        """Deserialize from a plain dict produced by to_dict().

        Backward-compatible: defaults status to RUN_STATUS_TRIGGERED and
        partition_key to None when absent in legacy JSON run files.
        """
        return cls(
            run_id=data["run_id"],
            pipeline_name=data["pipeline_name"],
            triggered_at=data["triggered_at"],
            trigger_versions=data["trigger_versions"],
            status=data.get("status", RUN_STATUS_TRIGGERED),
            partition_key=data.get("partition_key"),
        )
