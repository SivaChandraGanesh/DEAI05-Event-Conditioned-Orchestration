"""Event-time validation, UTC normalization, and freshness-window evaluation."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
import math
from types import MappingProxyType
from typing import Callable, Iterable, Mapping, Optional, Union

from src.models.dataset_state import DatasetState, STATUS_MISSING, STATUS_READY


FAILURE_DATASET_STATUSES = frozenset({"CORRUPTED", "FAILED"})


class FreshnessTimestampError(ValueError):
    """Raised when an event or evaluation timestamp is missing, malformed, or timezone-naive."""


class FreshnessStatus(str, Enum):
    """Freshness classification derived at evaluation time without mutating storage."""

    NOT_CONFIGURED = "NOT_CONFIGURED"
    MISSING = "MISSING"
    FRESH = "FRESH"
    EXPIRED = "EXPIRED"
    FUTURE = "FUTURE"
    FAILED = "FAILED"


@dataclass(frozen=True)
class DatasetFreshnessResult:
    """Immutable per-dataset freshness evaluation outcome."""

    dataset_name: str
    status: FreshnessStatus
    is_fresh: bool
    window_seconds: Optional[float]
    age_seconds: Optional[float]
    event_time_utc: Optional[datetime]
    evaluation_time_utc: Optional[datetime]


def parse_utc_timestamp(
    raw_timestamp: str,
    *,
    field_name: str = "timestamp",
) -> datetime:
    """Parse a strictly timezone-aware ISO-8601 timestamp and normalize it to UTC.

    Timezone-naive strings (e.g. ``"2025-01-01T00:00:00"`` or ``"2025-01-01"``)
    and malformed strings are rejected explicitly with ``FreshnessTimestampError``;
    naive timestamps are never silently assumed to be UTC.
    """
    if not isinstance(raw_timestamp, str) or not raw_timestamp.strip():
        raise FreshnessTimestampError(
            f"{field_name} must be a non-empty timezone-aware ISO-8601 timestamp string."
        )

    cleaned = raw_timestamp.strip()
    if cleaned.endswith(("Z", "z")):
        cleaned = cleaned[:-1] + "+00:00"

    try:
        parsed = datetime.fromisoformat(cleaned)
    except ValueError as exc:
        raise FreshnessTimestampError(
            f"Malformed ISO-8601 {field_name}: {raw_timestamp!r}."
        ) from exc

    # Reject date-only values (not full datetime) and any timezone-naive datetime.
    if not isinstance(parsed, datetime):
        raise FreshnessTimestampError(
            f"{field_name} must include date, time, and timezone offset: {raw_timestamp!r}."
        )
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise FreshnessTimestampError(
            f"Timezone-naive {field_name} {raw_timestamp!r} is not allowed; "
            f"explicit UTC offset or 'Z' is required."
        )

    return parsed.astimezone(timezone.utc)


def resolve_evaluation_time(
    evaluation_time: Optional[Union[datetime, Callable[[], datetime]]] = None,
) -> datetime:
    """Resolve a deterministic timezone-aware UTC evaluation timestamp.

    Accepts ``None`` (current UTC time), a ``datetime`` instance, or a
    zero-argument clock callable returning a timezone-aware ``datetime``.
    """
    raw = evaluation_time() if callable(evaluation_time) else evaluation_time
    if raw is None:
        return datetime.now(timezone.utc)
    if not isinstance(raw, datetime):
        raise FreshnessTimestampError(
            f"evaluation_time must resolve to a datetime object, got {type(raw).__name__}."
        )
    if raw.tzinfo is None or raw.utcoffset() is None:
        raise FreshnessTimestampError(
            f"Timezone-naive evaluation_time {raw.isoformat()!r} is not allowed; "
            f"tzinfo is required."
        )
    return raw.astimezone(timezone.utc)


def validate_freshness_windows(
    freshness_windows_seconds: Optional[Mapping[str, Union[int, float]]],
    required_datasets: Iterable[str],
) -> Optional[MappingProxyType]:
    """Validate and freeze per-dataset freshness window durations in seconds."""
    if freshness_windows_seconds is None:
        return None
    if not isinstance(freshness_windows_seconds, Mapping):
        raise ValueError(
            "'freshness_windows_seconds' must be a mapping of dataset_name -> positive seconds."
        )
    if len(freshness_windows_seconds) == 0:
        return None

    allowed = frozenset(required_datasets)
    cleaned: dict[str, float] = {}
    for raw_name, raw_duration in freshness_windows_seconds.items():
        if not isinstance(raw_name, str) or not raw_name.strip():
            raise ValueError(
                f"Freshness window dataset key must be a non-empty string, got {raw_name!r}."
            )
        ds_name = raw_name.strip()
        if ds_name not in allowed:
            raise ValueError(
                f"Freshness window declared for unknown dataset '{ds_name}'. "
                f"Configured required_datasets: {sorted(allowed)}."
            )
        if isinstance(raw_duration, bool) or not isinstance(raw_duration, (int, float)):
            raise ValueError(
                f"Freshness window for '{ds_name}' must be a finite positive number, "
                f"got {raw_duration!r}."
            )
        duration = float(raw_duration)
        if not math.isfinite(duration) or duration <= 0.0:
            raise ValueError(
                f"Freshness window for '{ds_name}' must be finite and > 0 seconds, "
                f"got {raw_duration!r}."
            )
        if ds_name in cleaned:
            raise ValueError(f"Duplicate freshness window key for dataset '{ds_name}'.")
        cleaned[ds_name] = duration

    return MappingProxyType(cleaned)


def evaluate_dataset_freshness(
    dataset_name: str,
    state: Optional[DatasetState],
    window_seconds: Optional[float],
    evaluation_time_utc: Optional[datetime],
) -> DatasetFreshnessResult:
    """Evaluate effective dataset readiness against its configured freshness window.

    Boundary contract:
    - Inclusive freshness window: ``0.0 <= age_seconds <= window_seconds``.
    - ``age_seconds < 0.0`` produces ``FreshnessStatus.FUTURE`` (``is_fresh=False``).
    - ``age_seconds > window_seconds`` produces ``FreshnessStatus.EXPIRED`` (``is_fresh=False``).
    - Missing or absent datasets return ``FreshnessStatus.MISSING`` (distinct from EXPIRED).
    """
    if window_seconds is not None:
        if (
            isinstance(window_seconds, bool)
            or not isinstance(window_seconds, (int, float))
            or not math.isfinite(window_seconds)
            or window_seconds <= 0.0
        ):
            raise ValueError(
                f"window_seconds must be a finite positive number, got {window_seconds!r}."
            )

    if state is None or state.status == STATUS_MISSING:
        return DatasetFreshnessResult(
            dataset_name=dataset_name,
            status=FreshnessStatus.MISSING,
            is_fresh=False,
            window_seconds=float(window_seconds) if window_seconds is not None else None,
            age_seconds=None,
            event_time_utc=None,
            evaluation_time_utc=evaluation_time_utc,
        )

    if state.status in FAILURE_DATASET_STATUSES:
        return DatasetFreshnessResult(
            dataset_name=dataset_name,
            status=FreshnessStatus.FAILED,
            is_fresh=False,
            window_seconds=float(window_seconds) if window_seconds is not None else None,
            age_seconds=None,
            event_time_utc=None,
            evaluation_time_utc=evaluation_time_utc,
        )

    if not state.is_ready():
        return DatasetFreshnessResult(
            dataset_name=dataset_name,
            status=FreshnessStatus.FAILED,
            is_fresh=False,
            window_seconds=float(window_seconds) if window_seconds is not None else None,
            age_seconds=None,
            event_time_utc=None,
            evaluation_time_utc=evaluation_time_utc,
        )

    if window_seconds is None:
        return DatasetFreshnessResult(
            dataset_name=dataset_name,
            status=FreshnessStatus.NOT_CONFIGURED,
            is_fresh=True,
            window_seconds=None,
            age_seconds=None,
            event_time_utc=None,
            evaluation_time_utc=evaluation_time_utc,
        )

    if evaluation_time_utc is None:
        raise FreshnessTimestampError(
            f"evaluation_time_utc is required to check freshness for '{dataset_name}'."
        )
    resolved_eval = resolve_evaluation_time(evaluation_time_utc)

    if not state.last_updated:
        raise FreshnessTimestampError(
            f"Ready dataset '{dataset_name}' has no event timestamp (last_updated is missing)."
        )
    event_dt = parse_utc_timestamp(
        state.last_updated,
        field_name=f"DatasetState('{dataset_name}').last_updated",
    )

    age_seconds = (resolved_eval - event_dt).total_seconds()
    window = float(window_seconds)

    if age_seconds < 0.0:
        status = FreshnessStatus.FUTURE
        is_fresh = False
    elif age_seconds <= window:
        status = FreshnessStatus.FRESH
        is_fresh = True
    else:
        status = FreshnessStatus.EXPIRED
        is_fresh = False

    return DatasetFreshnessResult(
        dataset_name=dataset_name,
        status=status,
        is_fresh=is_fresh,
        window_seconds=window,
        age_seconds=age_seconds,
        event_time_utc=event_dt,
        evaluation_time_utc=resolved_eval,
    )


__all__ = [
    "DatasetFreshnessResult",
    "FAILURE_DATASET_STATUSES",
    "FreshnessStatus",
    "FreshnessTimestampError",
    "evaluate_dataset_freshness",
    "parse_utc_timestamp",
    "resolve_evaluation_time",
    "validate_freshness_windows",
]

