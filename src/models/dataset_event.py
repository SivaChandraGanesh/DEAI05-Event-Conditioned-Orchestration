"""
Data model for a dataset update event.

An event carries only metadata about a dataset arrival.  The engine must
never inspect or hash the file contents referenced by the event to determine
dataset identity or version.
"""

from dataclasses import dataclass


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
    """

    dataset_name: str
    version: str
    timestamp: str

    def __post_init__(self) -> None:
        if not self.dataset_name or not self.dataset_name.strip():
            raise ValueError("dataset_name must be a non-empty string.")
        if not self.version or not self.version.strip():
            raise ValueError("version must be a non-empty string.")
        if not self.timestamp or not self.timestamp.strip():
            raise ValueError("timestamp must be a non-empty string.")
