"""
Data model for the persisted state of a single dataset.

DatasetState is what gets serialized into/out of the JSON state store.
The status field uses the two sentinel values defined as module-level
constants so the rest of the codebase never compares against raw strings.
"""

from dataclasses import dataclass
from typing import Optional

# Status sentinel values.  Kept as plain strings for JSON round-trip clarity.
STATUS_MISSING: str = "MISSING"
STATUS_READY: str = "READY"


@dataclass
class DatasetState:
    """Mutable record of a dataset's current readiness within a pipeline.

    Attributes:
        dataset_name:     Logical identity of the dataset.
        status:           Either STATUS_MISSING or STATUS_READY.
        version:          Version string from the most-recent accepted event.
                          None when the dataset has never been seen.
        last_updated:     ISO-8601 timestamp of the last state change.
                          None when the dataset has never been seen.
    """

    dataset_name: str
    status: str = STATUS_MISSING
    version: Optional[str] = None
    last_updated: Optional[str] = None

    def is_ready(self) -> bool:
        """Return True iff this dataset has status READY."""
        return self.status == STATUS_READY

    def to_dict(self) -> dict:
        """Serialize to a plain dict suitable for JSON encoding."""
        return {
            "dataset_name": self.dataset_name,
            "status": self.status,
            "version": self.version,
            "last_updated": self.last_updated,
        }

    @classmethod
    def from_dict(cls, data: dict) -> "DatasetState":
        """Deserialize from a plain dict produced by to_dict()."""
        return cls(
            dataset_name=data["dataset_name"],
            status=data["status"],
            version=data.get("version"),
            last_updated=data.get("last_updated"),
        )
