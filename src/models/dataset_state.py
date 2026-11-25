"""
Data model for the persisted state of a single dataset.

DatasetState is what gets serialized into/out of the JSON state store.
The status field uses the two sentinel values defined as module-level
constants so the rest of the codebase never compares against raw strings.

Event ordering fields
---------------------
``accepted_sequence``
    The sequence number of the last event that was accepted for this dataset.
    ``None`` for datasets that have never been updated, or when the event
    stream predates sequence-number support.

``last_event_id``
    The ``event_id`` hex digest of the last accepted event.  Used for fast
    replay detection: an event whose ``event_id`` matches ``last_event_id``
    is returned immediately as DUPLICATE_EVENT without rechecking sequence.
    ``None`` when no event has been accepted yet or when the event was
    created before event_id support was added.

Both fields are stored in the JSON state file so that ordering protection
survives an orchestrator restart.  Legacy JSON files that pre-date these
fields load safely via ``.get("field", None)`` defaults.
"""

from dataclasses import dataclass
from typing import Optional

# Status sentinel values.  Kept as plain strings for JSON round-trip clarity.
STATUS_MISSING: str = "MISSING"
STATUS_READY: str = "READY"


def validate_partition_key(partition_key: Optional[str]) -> Optional[str]:
    """Validate an opaque partition identifier.

    ``None`` represents an unpartitioned scope. Non-None values must be non-empty
    strings without leading/trailing whitespace, internal whitespace, or control chars.
    """
    if partition_key is None:
        return None
    if not isinstance(partition_key, str):
        raise ValueError(
            f"partition_key must be a string or None, got {type(partition_key).__name__}."
        )
    if (
        partition_key == ""
        or partition_key != partition_key.strip()
        or any(ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in partition_key)
    ):
        raise ValueError(
            f"Invalid partition_key {partition_key!r}: must be non-empty with no "
            f"whitespace or control characters."
        )
    return partition_key


@dataclass
class DatasetState:
    """Mutable record of a dataset's current readiness within a pipeline.

    Attributes:
        dataset_name:      Logical identity of the dataset.
        status:            Either STATUS_MISSING or STATUS_READY.
        version:           Version string from the most-recent accepted event.
                           None when the dataset has never been seen.
        last_updated:      ISO-8601 timestamp of the last state change.
                           None when the dataset has never been seen.
        accepted_sequence: Sequence number of the last accepted event.
                           None for legacy events or first-time datasets.
        last_event_id:     event_id hex digest of the last accepted event.
                           None for legacy events or first-time datasets.
    """

    dataset_name: str
    status: str = STATUS_MISSING
    version: Optional[str] = None
    last_updated: Optional[str] = None
    accepted_sequence: Optional[int] = None
    last_event_id: Optional[str] = None
    partition_key: Optional[str] = None

    def __post_init__(self) -> None:
        validate_partition_key(self.partition_key)

    def is_ready(self) -> bool:
        """Return True iff this dataset has status READY."""
        return self.status == STATUS_READY

    def to_dict(self) -> dict:
        """Serialize to a plain dict suitable for JSON encoding."""
        payload = {
            "dataset_name": self.dataset_name,
            "status": self.status,
            "version": self.version,
            "last_updated": self.last_updated,
            "accepted_sequence": self.accepted_sequence,
            "last_event_id": self.last_event_id,
        }
        if self.partition_key is not None:
            payload["partition_key"] = self.partition_key
        return payload

    @classmethod
    def from_dict(cls, data: dict) -> "DatasetState":
        """Deserialize from a plain dict produced by to_dict().

        Backward-compatible: JSON files that pre-date ``accepted_sequence``,
        ``last_event_id``, and ``partition_key`` load correctly with None defaults.
        """
        return cls(
            dataset_name=data["dataset_name"],
            status=data["status"],
            version=data.get("version"),
            last_updated=data.get("last_updated"),
            accepted_sequence=data.get("accepted_sequence"),
            last_event_id=data.get("last_event_id"),
            partition_key=data.get("partition_key"),
        )
