"""
Deterministic in-process event simulator.

Purpose
-------
Replaces a real Kafka consumer for the initial prototype.  Callers create
``DatasetEvent`` objects by calling ``make_event()``.  There is no randomness,
no network, no file watching, and no timers.

Usage
-----
    from src.adapters.event_simulator import make_event

    event = make_event("users", "v1")
    # → DatasetEvent(dataset_name="users", version="v1", timestamp="…")

    # Deterministic clock for reproducible tests / benchmarks:
    fixed = lambda: "2025-01-15T00:00:00+00:00"
    event = make_event("users", "v1", clock=fixed)

Architecture notes
------------------
- ``make_event`` constructs a ``DatasetEvent`` using the current UTC time as
  the timestamp *by default*.  A ``clock`` callable can be injected to produce
  fully reproducible timestamps for tests and benchmarks.
- The timestamp is informational only; the orchestrator uses it to record
  when a dataset was last updated.
- Dataset identity comes entirely from the ``dataset_name`` argument — the
  simulator never reads, hashes, or inspects any CSV file.
- When Kafka is introduced in a later objective, this module is replaced by
  a real consumer adapter; callers (the orchestrator) do not change.
"""

from datetime import datetime, timezone
from typing import Callable, Optional

from src.models.dataset_event import DatasetEvent


def make_event(
    dataset_name: str,
    version: str,
    *,
    clock: Optional[Callable[[], str]] = None,
) -> DatasetEvent:
    """Create a ``DatasetEvent`` with a controllable timestamp.

    Args:
        dataset_name: Logical identity of the dataset (e.g. ``"ratings"``).
                      Must match a name declared in the pipeline configuration.
        version:      Opaque version string chosen by the caller
                      (e.g. ``"v1"``, ``"2025-01-15"``).
        clock:        Optional zero-argument callable returning an ISO-8601
                      timestamp string.  When *None* (the default) the current
                      UTC wall-clock time is used — preserving existing
                      behaviour for all callers that do not pass this argument.

    Returns:
        An immutable ``DatasetEvent``.

    Raises:
        ValueError: If ``dataset_name`` or ``version`` is empty (enforced by
                    ``DatasetEvent.__post_init__``).
    """
    timestamp = clock() if clock is not None else _utc_now()
    return DatasetEvent(
        dataset_name=dataset_name.strip(),
        version=version.strip(),
        timestamp=timestamp,
    )


def _utc_now() -> str:
    """Return the current UTC time as an ISO-8601 string."""
    return datetime.now(tz=timezone.utc).isoformat()
