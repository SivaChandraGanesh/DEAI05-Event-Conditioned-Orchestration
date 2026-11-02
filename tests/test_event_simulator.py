"""
Tests for clock injection in ``src.adapters.event_simulator.make_event``.

Proves:
- A supplied fixed clock produces reproducible, predictable timestamps.
- A stateful clock produces distinct, sequential timestamps.
- Default behaviour (no clock argument) still yields a non-empty UTC string.
- Existing validation (empty name / version) still raises ValueError.

All tests use the Python standard library only (unittest).
"""

import unittest

from src.adapters.event_simulator import make_event


# ---------------------------------------------------------------------------
# Fixed clock for reproducibility
# ---------------------------------------------------------------------------

FIXED_TS = "2025-01-15T00:00:00+00:00"


def _fixed_clock() -> str:
    """Always returns the same ISO-8601 timestamp."""
    return FIXED_TS


class TestMakeEventWithFixedClock(unittest.TestCase):
    """Supplying a fixed clock produces fully reproducible timestamps."""

    def test_timestamp_matches_fixed_clock(self) -> None:
        event = make_event("users", "v1", clock=_fixed_clock)
        self.assertEqual(event.timestamp, FIXED_TS)

    def test_two_events_have_identical_timestamps(self) -> None:
        e1 = make_event("users", "v1", clock=_fixed_clock)
        e2 = make_event("ratings", "v2", clock=_fixed_clock)
        self.assertEqual(e1.timestamp, e2.timestamp)

    def test_dataset_name_is_correct(self) -> None:
        event = make_event("ratings", "v3", clock=_fixed_clock)
        self.assertEqual(event.dataset_name, "ratings")

    def test_version_is_correct(self) -> None:
        event = make_event("ratings", "v3", clock=_fixed_clock)
        self.assertEqual(event.version, "v3")

    def test_whitespace_stripped_with_fixed_clock(self) -> None:
        event = make_event("  users  ", "  v1  ", clock=_fixed_clock)
        self.assertEqual(event.dataset_name, "users")
        self.assertEqual(event.version, "v1")
        self.assertEqual(event.timestamp, FIXED_TS)


# ---------------------------------------------------------------------------
# Stateful clock — distinct sequential timestamps
# ---------------------------------------------------------------------------

class _SequentialClock:
    """Returns a different ISO-8601 string on each call."""

    def __init__(self) -> None:
        self._counter = 0

    def __call__(self) -> str:
        self._counter += 1
        return f"2025-01-15T00:00:{self._counter:02d}+00:00"


class TestMakeEventWithSequentialClock(unittest.TestCase):
    """A stateful clock yields distinct, ordered timestamps."""

    def test_successive_calls_produce_different_timestamps(self) -> None:
        clock = _SequentialClock()
        e1 = make_event("users", "v1", clock=clock)
        e2 = make_event("users", "v2", clock=clock)
        self.assertNotEqual(e1.timestamp, e2.timestamp)

    def test_timestamps_reflect_call_order(self) -> None:
        clock = _SequentialClock()
        e1 = make_event("a", "v1", clock=clock)
        e2 = make_event("b", "v1", clock=clock)
        self.assertEqual(e1.timestamp, "2025-01-15T00:00:01+00:00")
        self.assertEqual(e2.timestamp, "2025-01-15T00:00:02+00:00")


# ---------------------------------------------------------------------------
# Default behaviour (no clock argument)
# ---------------------------------------------------------------------------

class TestMakeEventDefaultClock(unittest.TestCase):
    """Without a clock argument, existing wall-clock behaviour is preserved."""

    def test_default_timestamp_is_non_empty(self) -> None:
        event = make_event("users", "v1")
        self.assertIsInstance(event.timestamp, str)
        self.assertTrue(len(event.timestamp) > 0)

    def test_default_timestamp_contains_utc_marker(self) -> None:
        event = make_event("users", "v1")
        # datetime.now(tz=timezone.utc).isoformat() ends with "+00:00"
        self.assertTrue(event.timestamp.endswith("+00:00"))


# ---------------------------------------------------------------------------
# Validation still works when clock is supplied
# ---------------------------------------------------------------------------

class TestMakeEventValidationWithClock(unittest.TestCase):
    """Empty name/version still raises ValueError even when clock is given."""

    def test_empty_name_raises_with_clock(self) -> None:
        with self.assertRaises(ValueError):
            make_event("", "v1", clock=_fixed_clock)

    def test_blank_name_raises_with_clock(self) -> None:
        with self.assertRaises(ValueError):
            make_event("   ", "v1", clock=_fixed_clock)

    def test_empty_version_raises_with_clock(self) -> None:
        with self.assertRaises(ValueError):
            make_event("users", "", clock=_fixed_clock)

    def test_blank_version_raises_with_clock(self) -> None:
        with self.assertRaises(ValueError):
            make_event("users", "   ", clock=_fixed_clock)
