"""
Data model for a dataset update event.

An event carries only metadata about a dataset arrival.  The engine must
never inspect or hash the file contents referenced by the event to determine
dataset identity or version.

Event ordering and replay protection
-------------------------------------
Each event carries two optional fields that enable robust ordering:

``sequence``
    An integer monotonic counter assigned by the producer (or derived from
    the version string by the simulator).  When present, the orchestrator
    rejects any event whose sequence is lower than the last accepted sequence
    for that dataset — without comparing version strings lexicographically.

``event_id``
    A short, deterministic hex digest computed from
    ``dataset_name + version + timestamp``.  When an event with the same
    ``event_id`` is seen twice the orchestrator returns DUPLICATE_EVENT
    immediately, before any sequence check.

Both fields default to values that preserve the original behaviour for all
existing callers that construct ``DatasetEvent`` positionally:

    DatasetEvent("users", "v1", "2025-01-01T00:00:00+00:00")

works identically to before — ``event_id`` defaults to ``""`` and
``sequence`` defaults to ``None``.
"""

import hashlib
import json
from dataclasses import dataclass, field
from typing import Optional

from src.models.dataset_state import validate_partition_key


@dataclass(frozen=True)
class DatasetEvent:
    """An immutable record of a single dataset arrival/update notification.

    Attributes:
        dataset_name:  The logical identity of the dataset (e.g. "ratings").
                       Must match one of the names declared in PipelineConfig.
        version:       Opaque string chosen by the producer to identify this
                       particular delivery (e.g. "v1", "2025-01-15", a UUID).
                       Used for duplicate detection — no content inspection.
        timestamp:     ISO-8601 string recording when the event was produced.
        event_id:      Deterministic hex digest of (dataset_name, version,
                       timestamp).  Auto-generated in ``__post_init__`` when
                       the caller passes the empty string (the default).
                       Used for fast replay detection before sequence checks.
        sequence:      Optional monotonic integer assigned by the producer.
                       When ``None`` the orchestrator falls back to the
                       legacy version-string equality duplicate check.
    """

    dataset_name: str
    version: str
    timestamp: str
    event_id: str = ""
    sequence: Optional[int] = None
    partition_key: Optional[str] = None

    def __post_init__(self) -> None:
        if not self.dataset_name or not self.dataset_name.strip():
            raise ValueError("dataset_name must be a non-empty string.")
        if not self.version or not self.version.strip():
            raise ValueError("version must be a non-empty string.")
        if not self.timestamp or not self.timestamp.strip():
            raise ValueError("timestamp must be a non-empty string.")
        validate_partition_key(self.partition_key)
        # Auto-generate a deterministic event_id when the caller passes "".
        # Unpartitioned events preserve the exact legacy digest formula; partitioned
        # events encode partition_key unambiguously to prevent collisions.
        if not self.event_id:
            if self.partition_key is None:
                raw_identity = f"{self.dataset_name}:{self.version}:{self.timestamp}"
            else:
                raw_identity = json.dumps(
                    [self.dataset_name, self.partition_key, self.version, self.timestamp],
                    separators=(",", ":"),
                    ensure_ascii=True,
                )
            digest = hashlib.sha256(raw_identity.encode("utf-8")).hexdigest()[:16]
            object.__setattr__(self, "event_id", digest)
