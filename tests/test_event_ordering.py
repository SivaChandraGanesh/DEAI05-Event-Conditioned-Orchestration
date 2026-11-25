"""
Focused unit tests for event ordering, replay protection, and stale-event rejection.

These tests verify the sequence-aware ordering logic added in Task 2:
  - Newer sequence numbers are accepted.
  - Older sequence numbers are rejected as STALE_EVENT.
  - Equal-sequence same-version replays are DUPLICATE_EVENT.
  - Equal-sequence conflicting versions are STALE_EVENT.
  - Duplicate event_id is detected before sequence checks.
  - Legacy events (sequence=None) fall back to version-equality check.
  - New fields persist across orchestrator restarts.
  - Backward compatibility with old JSON state files (no new fields).
  - make_event() auto-derives sequence from version suffix.

All tests use a temporary directory and the banking_fraud config
(datasets: customers, accounts, transactions).
"""

import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from src.adapters.event_simulator import make_event, _parse_sequence
from src.engine.config_loader import load_pipeline_config
from src.engine.orchestrator import Orchestrator
from src.models.dataset_event import DatasetEvent
from src.models.dataset_state import DatasetState, STATUS_READY, STATUS_MISSING
from src.models.process_result import (
    OUTCOME_BLOCKED,
    OUTCOME_DUPLICATE_EVENT,
    OUTCOME_STALE_EVENT,
    OUTCOME_TRIGGERED,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

FIXED_TS = "2025-01-01T00:00:00+00:00"
FIXED_CLOCK = lambda: FIXED_TS  # noqa: E731


def _config():
    return load_pipeline_config(Path("config/banking_fraud.json"))


def _orch(state_dir):
    return Orchestrator(_config(), state_dir)


def _make(dataset, version, sequence=None):
    """Create an event with a fixed clock so event_id is deterministic."""
    return make_event(dataset, version, clock=FIXED_CLOCK, sequence=sequence)


# ---------------------------------------------------------------------------
# Test: sequence derivation in event_simulator
# ---------------------------------------------------------------------------

class TestParseSequence(unittest.TestCase):
    """Unit tests for the _parse_sequence() helper."""

    def test_v_prefix_integer(self):
        self.assertEqual(_parse_sequence("v1"), 1)
        self.assertEqual(_parse_sequence("v25"), 25)
        self.assertEqual(_parse_sequence("V3"), 3)

    def test_bare_integer(self):
        self.assertEqual(_parse_sequence("3"), 3)
        self.assertEqual(_parse_sequence("100"), 100)

    def test_date_string_returns_none(self):
        # Date strings have multiple integer groups — no single suffix
        self.assertIsNone(_parse_sequence("2025-01-15"))
        self.assertIsNone(_parse_sequence("2025-01"))

    def test_alpha_only_returns_none(self):
        self.assertIsNone(_parse_sequence("abc"))
        self.assertIsNone(_parse_sequence(""))

    def test_make_event_derives_sequence(self):
        ev = _make("customers", "v9")
        self.assertEqual(ev.sequence, 9)

    def test_make_event_explicit_sequence_overrides(self):
        ev = make_event("customers", "v9", clock=FIXED_CLOCK, sequence=42)
        self.assertEqual(ev.sequence, 42)

    def test_make_event_date_version_has_no_sequence(self):
        ev = make_event("customers", "2025-01-15", clock=FIXED_CLOCK)
        self.assertIsNone(ev.sequence)


# ---------------------------------------------------------------------------
# Test: DatasetEvent auto-generates deterministic event_id
# ---------------------------------------------------------------------------

class TestEventId(unittest.TestCase):
    """event_id is a deterministic SHA-256 digest slice."""

    def test_event_id_is_generated(self):
        ev = DatasetEvent("customers", "v1", FIXED_TS)
        self.assertTrue(len(ev.event_id) == 16)
        self.assertRegex(ev.event_id, r"^[0-9a-f]{16}$")

    def test_same_inputs_same_id(self):
        ev1 = DatasetEvent("customers", "v1", FIXED_TS)
        ev2 = DatasetEvent("customers", "v1", FIXED_TS)
        self.assertEqual(ev1.event_id, ev2.event_id)

    def test_different_version_different_id(self):
        ev1 = DatasetEvent("customers", "v1", FIXED_TS)
        ev2 = DatasetEvent("customers", "v2", FIXED_TS)
        self.assertNotEqual(ev1.event_id, ev2.event_id)

    def test_explicit_event_id_is_preserved(self):
        ev = DatasetEvent("customers", "v1", FIXED_TS, event_id="myid")
        self.assertEqual(ev.event_id, "myid")

    def test_positional_construction_unchanged(self):
        """Existing positional callers still work."""
        ev = DatasetEvent("customers", "v1", FIXED_TS)
        self.assertEqual(ev.dataset_name, "customers")
        self.assertEqual(ev.version, "v1")
        self.assertEqual(ev.timestamp, FIXED_TS)


# ---------------------------------------------------------------------------
# Test: sequence-aware ordering in the orchestrator
# ---------------------------------------------------------------------------

class TestSequenceOrdering(unittest.TestCase):
    """Core sequence-monotonicity tests."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state_dir = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def test_newer_sequence_accepted(self):
        """Events with increasing sequence numbers are all accepted."""
        orch = _orch(self.state_dir)
        r1 = orch.process(_make("customers", "v1"))   # seq=1
        self.assertEqual(r1.outcome, OUTCOME_BLOCKED)
        self.assertEqual(orch.states["customers"].version, "v1")

        r2 = orch.process(_make("customers", "v2"))   # seq=2
        self.assertEqual(r2.outcome, OUTCOME_BLOCKED)
        self.assertEqual(orch.states["customers"].version, "v2")

        r3 = orch.process(_make("customers", "v25"))  # seq=25
        self.assertEqual(r3.outcome, OUTCOME_BLOCKED)
        self.assertEqual(orch.states["customers"].version, "v25")

    def test_older_sequence_rejected_as_stale(self):
        """An event with lower sequence is STALE_EVENT; state is not changed."""
        orch = _orch(self.state_dir)
        orch.process(_make("customers", "v25"))   # accept seq=25
        self.assertEqual(orch.states["customers"].version, "v25")

        r = orch.process(_make("customers", "v1"))    # seq=1 < 25
        self.assertEqual(r.outcome, OUTCOME_STALE_EVENT)
        self.assertFalse(r.run_was_new)
        # State must remain at v25
        self.assertEqual(orch.states["customers"].version, "v25")

    def test_equal_sequence_same_version_is_replay(self):
        """Exact repeat of (sequence, version) → DUPLICATE_EVENT."""
        orch = _orch(self.state_dir)
        orch.process(_make("customers", "v3"))    # accept seq=3
        r = orch.process(_make("customers", "v3"))    # same seq=3, same version
        self.assertEqual(r.outcome, OUTCOME_DUPLICATE_EVENT)
        self.assertEqual(orch.states["customers"].version, "v3")

    def test_equal_sequence_conflicting_version_is_stale(self):
        """Same sequence, different version = producer conflict → STALE_EVENT."""
        orch = _orch(self.state_dir)
        # Manually craft two events with the same sequence but different versions
        ev_a = DatasetEvent("customers", "v3a", FIXED_TS, sequence=3)
        ev_b = DatasetEvent("customers", "v3b", FIXED_TS, sequence=3)

        orch.process(ev_a)   # accept seq=3, version=v3a
        r = orch.process(ev_b)  # seq=3, version=v3b — conflict
        self.assertEqual(r.outcome, OUTCOME_STALE_EVENT)
        self.assertEqual(orch.states["customers"].version, "v3a")

    def test_v9_after_v25_is_stale(self):
        """Real-world scenario: v9 arrives after v25 (out-of-order delivery)."""
        orch = _orch(self.state_dir)
        orch.process(_make("transactions", "v25"))   # seq=25

        r = orch.process(_make("transactions", "v9"))    # seq=9 < 25
        self.assertEqual(r.outcome, OUTCOME_STALE_EVENT)
        self.assertEqual(orch.states["transactions"].version, "v25")

    def test_stale_event_does_not_trigger_pipeline(self):
        """A stale event must not create a new run even if all others are ready."""
        orch = _orch(self.state_dir)
        orch.process(_make("customers", "v2"))
        orch.process(_make("accounts", "v2"))
        orch.process(_make("transactions", "v2"))   # trigger fires here (all ready)

        # Now send stale transactions v1 — must not retrigger
        r = orch.process(_make("transactions", "v1"))
        self.assertEqual(r.outcome, OUTCOME_STALE_EVENT)
        self.assertFalse(r.run_was_new)
        self.assertEqual(len(orch.run_registry.all_runs), 1)   # still just one run


# ---------------------------------------------------------------------------
# Test: event_id deduplication
# ---------------------------------------------------------------------------

class TestEventIdDeduplication(unittest.TestCase):
    """Duplicate event_id is detected before sequence checks."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state_dir = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def test_repeated_event_id_is_duplicate(self):
        """Same event_id sent twice → DUPLICATE_EVENT on second delivery."""
        orch = _orch(self.state_dir)
        ev = DatasetEvent("customers", "v5", FIXED_TS, sequence=5)
        orch.process(ev)
        # Build an identical event (same event_id, same sequence)
        ev2 = DatasetEvent("customers", "v5", FIXED_TS, sequence=5)
        self.assertEqual(ev.event_id, ev2.event_id)   # sanity check
        r = orch.process(ev2)
        self.assertEqual(r.outcome, OUTCOME_DUPLICATE_EVENT)

    def test_different_event_id_different_version_is_accepted(self):
        """Different (event_id, version) pair is not a duplicate."""
        orch = _orch(self.state_dir)
        ev1 = DatasetEvent("customers", "v5", FIXED_TS)
        ev2 = DatasetEvent("customers", "v6", FIXED_TS)
        orch.process(ev1)
        r = orch.process(ev2)
        self.assertNotEqual(r.outcome, OUTCOME_DUPLICATE_EVENT)
        self.assertEqual(orch.states["customers"].version, "v6")


# ---------------------------------------------------------------------------
# Test: legacy path (sequence=None)
# ---------------------------------------------------------------------------

class TestLegacyFallback(unittest.TestCase):
    """Events with sequence=None use the original version-equality duplicate check."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state_dir = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def _make_legacy(self, dataset, version):
        """Make an event with no sequence (simulates pre-sequence producers)."""
        return DatasetEvent(dataset, version, FIXED_TS, sequence=None)

    def test_legacy_duplicate_same_version(self):
        """Legacy path: same version replayed → DUPLICATE_EVENT."""
        orch = _orch(self.state_dir)
        orch.process(self._make_legacy("customers", "v1"))
        r = orch.process(self._make_legacy("customers", "v1"))
        self.assertEqual(r.outcome, OUTCOME_DUPLICATE_EVENT)

    def test_legacy_new_version_is_accepted(self):
        """Legacy path: new version → accepted (not stale, not duplicate)."""
        orch = _orch(self.state_dir)
        orch.process(self._make_legacy("customers", "v1"))
        r = orch.process(self._make_legacy("customers", "v2"))
        self.assertNotEqual(r.outcome, OUTCOME_DUPLICATE_EVENT)
        self.assertNotEqual(r.outcome, OUTCOME_STALE_EVENT)
        self.assertEqual(orch.states["customers"].version, "v2")

    def test_legacy_older_string_version_overwrites_newer(self):
        """Legacy path (no seq): older string arrives, still accepted (known limitation).

        This is the pre-Task-2 behaviour that is preserved when producers do not
        supply sequence numbers.  The test documents the known limitation explicitly.
        """
        orch = _orch(self.state_dir)
        orch.process(self._make_legacy("customers", "v2"))
        r = orch.process(self._make_legacy("customers", "v1"))
        # Without sequences, the engine cannot detect staleness — v1 is accepted.
        self.assertNotEqual(r.outcome, OUTCOME_STALE_EVENT)


# ---------------------------------------------------------------------------
# Test: backward compatibility with old JSON state files
# ---------------------------------------------------------------------------

class TestBackwardCompatibility(unittest.TestCase):
    """Old JSON files without accepted_sequence / last_event_id load safely."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state_dir = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def test_old_state_json_without_new_fields(self):
        """Pre-Task-2 JSON (no accepted_sequence, no last_event_id) loads without error."""
        config = _config()
        pipeline_name = config.pipeline_name

        # Write a hand-crafted old-format state file (no new fields).
        # Must use the {"pipeline_name": ..., "datasets": [...]} envelope that
        # state_store.load_state() expects.
        old_state = {
            "pipeline_name": pipeline_name,
            "saved_at": FIXED_TS,
            "datasets": [
                {
                    "dataset_name": "customers",
                    "status": "READY",
                    "version": "v1",
                    "last_updated": FIXED_TS,
                    # accepted_sequence and last_event_id intentionally absent
                },
                {
                    "dataset_name": "accounts",
                    "status": "MISSING",
                    "version": None,
                    "last_updated": None,
                },
                {
                    "dataset_name": "transactions",
                    "status": "MISSING",
                    "version": None,
                    "last_updated": None,
                },
            ],
        }
        state_file = self.state_dir / f"{pipeline_name}_state.json"
        state_file.write_text(json.dumps(old_state), encoding="utf-8")

        # Orchestrator must start without raising
        orch = _orch(self.state_dir)
        self.assertEqual(orch.states["customers"].version, "v1")
        self.assertIsNone(orch.states["customers"].accepted_sequence)
        self.assertIsNone(orch.states["customers"].last_event_id)

        # Further processing continues normally
        r = orch.process(_make("accounts", "v1"))
        self.assertEqual(r.outcome, OUTCOME_BLOCKED)


# ---------------------------------------------------------------------------
# Test: state persists across restarts
# ---------------------------------------------------------------------------

class TestRestartPersistence(unittest.TestCase):
    """accepted_sequence and last_event_id survive an orchestrator restart."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state_dir = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def test_restart_preserves_accepted_sequence(self):
        """After restart, accepted_sequence is reloaded; older events are still rejected."""
        config = _config()

        orch1 = Orchestrator(config, self.state_dir)
        orch1.process(_make("customers", "v10"))   # seq=10 accepted and persisted

        # Restart
        orch2 = Orchestrator(config, self.state_dir)
        self.assertEqual(orch2.states["customers"].accepted_sequence, 10)

        # Stale event must still be rejected after restart
        r = orch2.process(_make("customers", "v5"))   # seq=5 < 10
        self.assertEqual(r.outcome, OUTCOME_STALE_EVENT)
        self.assertEqual(orch2.states["customers"].version, "v10")

    def test_restart_preserves_last_event_id(self):
        """After restart, last_event_id is reloaded; duplicate event_id is detected."""
        config = _config()

        ev = DatasetEvent("customers", "v7", FIXED_TS, sequence=7)
        orch1 = Orchestrator(config, self.state_dir)
        orch1.process(ev)

        orch2 = Orchestrator(config, self.state_dir)
        self.assertEqual(orch2.states["customers"].last_event_id, ev.event_id)

        # Same event_id again after restart → still DUPLICATE_EVENT
        ev2 = DatasetEvent("customers", "v7", FIXED_TS, sequence=7)
        self.assertEqual(ev.event_id, ev2.event_id)
        r = orch2.process(ev2)
        self.assertEqual(r.outcome, OUTCOME_DUPLICATE_EVENT)

    def test_deterministic_simulation_fixed_clock(self):
        """Same clock + same inputs always produce the same event_id."""
        ev1 = DatasetEvent("transactions", "v3", FIXED_TS)
        ev2 = DatasetEvent("transactions", "v3", FIXED_TS)
        self.assertEqual(ev1.event_id, ev2.event_id)
        self.assertEqual(ev1.sequence, ev2.sequence)


class TestMixedSequencePolicy(unittest.TestCase):
    """Explicit safety contract for mixed sequenced and unsequenced events."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state_dir = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def test_unsequenced_event_cannot_overwrite_sequenced_state(self):
        """Rule A: Once sequence-ordered, unsequenced update is rejected without regression."""
        orch = _orch(self.state_dir)
        r1 = orch.process(_make("customers", "v5", sequence=5))
        self.assertEqual(r1.outcome, OUTCOME_BLOCKED)

        r_unseq = orch.process(DatasetEvent("customers", "v99", "2025-01-02T00:00:00+00:00", sequence=None))
        self.assertEqual(r_unseq.outcome, OUTCOME_STALE_EVENT)
        self.assertEqual(orch.states["customers"].version, "v5")
        self.assertEqual(orch.states["customers"].accepted_sequence, 5)

        # Persists across restart
        orch2 = _orch(self.state_dir)
        r_unseq2 = orch2.process(DatasetEvent("customers", "2025-01-03", "2025-01-03T00:00:00+00:00", sequence=None))
        self.assertEqual(r_unseq2.outcome, OUTCOME_STALE_EVENT)
        self.assertEqual(orch2.states["customers"].version, "v5")
        self.assertEqual(orch2.states["customers"].accepted_sequence, 5)

    def test_transition_from_unsequenced_to_sequenced_establishes_boundary(self):
        """Rule G + A + E: Legacy unsequenced state transitions cleanly to sequenced tracking."""
        orch = _orch(self.state_dir)
        r_leg = orch.process(DatasetEvent("customers", "2025-01-15", FIXED_TS, sequence=None))
        self.assertEqual(r_leg.outcome, OUTCOME_BLOCKED)
        self.assertIsNone(orch.states["customers"].accepted_sequence)

        # Even if version string matches, sequenced arrival establishes explicit sequence boundary
        r_seq = orch.process(DatasetEvent("customers", "2025-01-15", "2025-01-15T01:00:00+00:00", sequence=1))
        self.assertEqual(r_seq.outcome, OUTCOME_BLOCKED)
        self.assertEqual(orch.states["customers"].accepted_sequence, 1)

        # Subsequent unsequenced event is now rejected (cannot erase boundary)
        r_unseq_after = orch.process(DatasetEvent("customers", "2025-01-16", "2025-01-16T00:00:00+00:00", sequence=None))
        self.assertEqual(r_unseq_after.outcome, OUTCOME_STALE_EVENT)
        self.assertEqual(orch.states["customers"].accepted_sequence, 1)
        self.assertEqual(orch.states["customers"].version, "2025-01-15")

        # Higher sequence is accepted
        r_higher = orch.process(DatasetEvent("customers", "2025-01-17", "2025-01-17T00:00:00+00:00", sequence=2))
        self.assertEqual(r_higher.outcome, OUTCOME_BLOCKED)
        self.assertEqual(orch.states["customers"].accepted_sequence, 2)
        self.assertEqual(orch.states["customers"].version, "2025-01-17")

    def test_repeated_event_id_remains_idempotent_in_mixed_stream(self):
        """Rule D: Repeated event_id on ordered state returns DUPLICATE_EVENT."""
        orch = _orch(self.state_dir)
        ev = DatasetEvent("customers", "v5", FIXED_TS, sequence=5)
        orch.process(ev)
        dup = DatasetEvent("customers", "v5", FIXED_TS, event_id=ev.event_id, sequence=None)
        r = orch.process(dup)
        self.assertEqual(r.outcome, OUTCOME_DUPLICATE_EVENT)
        self.assertEqual(orch.states["customers"].accepted_sequence, 5)


if __name__ == "__main__":
    unittest.main()
