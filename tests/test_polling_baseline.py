"""
Tests for the Polling Reference Baseline and Comparative Simulation Harness.

Verifies:
1. Polling baseline standalone execution (poll ticks, state accumulation, idempotency).
2. Comparative evaluation against the event-driven production orchestrator under
   identical deterministic workloads:
   - Staggered arrivals.
   - Boundary timing around polling intervals (before, on, and after tick).
   - Missing dependencies (BLOCKED parity).
   - Duplicate event handling.
   - New version re-triggering.
   - Simultaneous arrivals.
3. Equivalent ALL-condition semantics between both approaches with measurable,
   deterministic latency differences.
"""

import tempfile
import unittest
from pathlib import Path
from typing import List

from src.baselines.oracle import oracle_evaluate_all
from src.baselines.polling_baseline import (
    BaselineComparison,
    EventDrivenBaseline,
    PollingBaseline,
    TimedEvent,
    compare_baselines,
    make_timed_event,
)
from src.engine.storage import InMemoryStorage, JsonFileStorage
from src.models.dataset_event import DatasetEvent
from src.models.dataset_state import STATUS_MISSING, STATUS_READY
from src.models.pipeline_config import PipelineConfig
from src.models.pipeline_decision import VERDICT_BLOCKED, VERDICT_TRIGGERED


def _movie_config() -> PipelineConfig:
    return PipelineConfig(
        pipeline_name="movie_analytics",
        required_datasets=frozenset(["users", "watch_history", "ratings"]),
        trigger_condition="ALL",
    )


def _simple_config(datasets: tuple = ("ds_a", "ds_b")) -> PipelineConfig:
    return PipelineConfig(
        pipeline_name="simple_pipeline",
        required_datasets=frozenset(datasets),
        trigger_condition="ALL",
    )


# ---------------------------------------------------------------------------
# Polling Baseline Unit Tests
# ---------------------------------------------------------------------------

class TestPollingBaselineUnit(unittest.TestCase):

    def test_invalid_polling_interval_raises_value_error(self) -> None:
        config = _movie_config()
        with self.assertRaises(ValueError):
            PollingBaseline(config, polling_interval=0.0)
        with self.assertRaises(ValueError):
            PollingBaseline(config, polling_interval=-10.0)

    def test_initial_state_all_missing(self) -> None:
        config = _movie_config()
        poller = PollingBaseline(config, polling_interval=10.0)
        for name in config.required_datasets:
            self.assertEqual(poller.states[name].status, STATUS_MISSING)

    def test_poll_before_any_events_returns_none(self) -> None:
        config = _movie_config()
        poller = PollingBaseline(config, polling_interval=10.0)
        record = poller.poll(0.0, available_events=[])
        self.assertIsNone(record)
        self.assertEqual(poller.get_time(), 0.0)

    def test_poll_advances_clock_and_counts(self) -> None:
        config = _movie_config()
        poller = PollingBaseline(config, polling_interval=10.0, start_time=0.0)
        poller.poll(10.0, available_events=[])
        poller.poll(20.0, available_events=[])
        self.assertEqual(poller.get_time(), 20.0)


# ---------------------------------------------------------------------------
# Comparative Tests: Shared Workload Evaluations
# ---------------------------------------------------------------------------

class TestComparativeStaggeredArrivals(unittest.TestCase):
    """
    Scenario:
      Datasets arrive in staggered fashion:
        t = 10.0: users v1
        t = 25.0: watch_history v1
        t = 45.0: ratings v1
      Polling interval: 30.0s (ticks at 0.0, 30.0, 60.0, 90.0)
    """

    def setUp(self) -> None:
        self.config = _movie_config()
        self.workload = [
            make_timed_event(10.0, "users", "v1"),
            make_timed_event(25.0, "watch_history", "v1"),
            make_timed_event(45.0, "ratings", "v1"),
        ]

    def test_both_approaches_trigger_with_equivalent_semantics(self) -> None:
        cmp = compare_baselines(self.config, self.workload, polling_interval=30.0)

        self.assertTrue(cmp.semantics_equivalent)
        self.assertEqual(cmp.event_driven.verdict, VERDICT_TRIGGERED)
        self.assertEqual(cmp.polling.verdict, VERDICT_TRIGGERED)
        self.assertFalse(cmp.event_driven.missed_trigger)
        self.assertFalse(cmp.polling.missed_trigger)
        self.assertFalse(cmp.event_driven.duplicate_trigger)
        self.assertFalse(cmp.polling.duplicate_trigger)

    def test_staggered_detection_times_and_latency(self) -> None:
        cmp = compare_baselines(self.config, self.workload, polling_interval=30.0)

        # All 3 dependencies are ready at t=45.0
        self.assertEqual(cmp.final_dependency_ready_time, 45.0)

        # Event-driven detects immediately on final event arrival
        self.assertEqual(cmp.event_driven.detection_time, 45.0)
        self.assertEqual(cmp.event_driven.detection_latency, 0.0)

        # Polling detects on next tick (t=60.0)
        self.assertEqual(cmp.polling.detection_time, 60.0)
        self.assertEqual(cmp.polling.detection_latency, 15.0)  # 60.0 - 45.0

    def test_oracle_confirms_final_readiness(self) -> None:
        cmp = compare_baselines(self.config, self.workload, polling_interval=30.0)
        oracle_res = oracle_evaluate_all(self.config, cmp.event_driven.final_states)
        self.assertTrue(oracle_res.is_triggered())
        self.assertEqual(oracle_res.missing_datasets, ())


class TestComparativeBoundaryTiming(unittest.TestCase):
    """
    Tests exact boundary timing behavior around the polling interval:
    Polling interval = 60.0s (ticks at 0.0, 60.0, 120.0).
    """

    def setUp(self) -> None:
        self.config = _simple_config(("ds_a", "ds_b"))

    def test_final_event_just_before_poll_tick(self) -> None:
        """Final event at t=59.9s -> detected on t=60.0s tick (latency 0.1s)."""
        workload = [
            make_timed_event(10.0, "ds_a", "v1"),
            make_timed_event(59.9, "ds_b", "v1"),
        ]
        cmp = compare_baselines(self.config, workload, polling_interval=60.0)

        self.assertTrue(cmp.semantics_equivalent)
        self.assertAlmostEqual(cmp.final_dependency_ready_time, 59.9, places=6)

        # Event-driven: 0 latency
        self.assertAlmostEqual(cmp.event_driven.detection_time, 59.9, places=6)
        self.assertAlmostEqual(cmp.event_driven.detection_latency, 0.0, places=6)

        # Polling: triggers at t=60.0s
        self.assertAlmostEqual(cmp.polling.detection_time, 60.0, places=6)
        self.assertAlmostEqual(cmp.polling.detection_latency, 0.1, places=6)

    def test_final_event_just_after_poll_tick(self) -> None:
        """Final event at t=60.1s -> missed by t=60.0s tick; detected on t=120.0s tick (latency 59.9s)."""
        workload = [
            make_timed_event(10.0, "ds_a", "v1"),
            make_timed_event(60.1, "ds_b", "v1"),
        ]
        cmp = compare_baselines(self.config, workload, polling_interval=60.0)

        self.assertTrue(cmp.semantics_equivalent)
        self.assertAlmostEqual(cmp.final_dependency_ready_time, 60.1, places=6)

        # Event-driven: immediate detection
        self.assertAlmostEqual(cmp.event_driven.detection_time, 60.1, places=6)
        self.assertAlmostEqual(cmp.event_driven.detection_latency, 0.0, places=6)

        # Polling: detected at tick 120.0s
        self.assertAlmostEqual(cmp.polling.detection_time, 120.0, places=6)
        self.assertAlmostEqual(cmp.polling.detection_latency, 59.9, places=6)

    def test_final_event_exactly_on_poll_tick(self) -> None:
        """Final event at t=60.0s -> poller at t=60.0s includes it and triggers immediately (latency 0.0s)."""
        workload = [
            make_timed_event(10.0, "ds_a", "v1"),
            make_timed_event(60.0, "ds_b", "v1"),
        ]
        cmp = compare_baselines(self.config, workload, polling_interval=60.0)

        self.assertTrue(cmp.semantics_equivalent)
        self.assertAlmostEqual(cmp.final_dependency_ready_time, 60.0, places=6)

        self.assertAlmostEqual(cmp.event_driven.detection_time, 60.0, places=6)
        self.assertAlmostEqual(cmp.event_driven.detection_latency, 0.0, places=6)

        self.assertAlmostEqual(cmp.polling.detection_time, 60.0, places=6)
        self.assertAlmostEqual(cmp.polling.detection_latency, 0.0, places=6)


class TestComparativeMissingDependencies(unittest.TestCase):
    """
    Scenario:
      Pipeline requires: users, watch_history, ratings.
      Only users and watch_history arrive. ratings never arrives.
    """

    def test_both_remain_blocked_and_report_same_missing(self) -> None:
        config = _movie_config()
        workload = [
            make_timed_event(10.0, "users", "v1"),
            make_timed_event(25.0, "watch_history", "v1"),
        ]
        cmp = compare_baselines(config, workload, polling_interval=30.0, end_time=120.0)

        self.assertTrue(cmp.semantics_equivalent)
        self.assertIsNone(cmp.final_dependency_ready_time)

        # Both blocked
        self.assertEqual(cmp.event_driven.verdict, VERDICT_BLOCKED)
        self.assertEqual(cmp.polling.verdict, VERDICT_BLOCKED)
        self.assertFalse(cmp.event_driven.is_triggered)
        self.assertFalse(cmp.polling.is_triggered)

        # Both report ratings as missing
        self.assertEqual(cmp.event_driven.missing_datasets, ("ratings",))
        self.assertEqual(cmp.polling.missing_datasets, ("ratings",))

        # Neither triggered
        self.assertEqual(cmp.event_driven.trigger_count, 0)
        self.assertEqual(cmp.polling.trigger_count, 0)
        self.assertFalse(cmp.event_driven.missed_trigger)
        self.assertFalse(cmp.polling.missed_trigger)

        # Oracle confirms blocked
        oracle_res = oracle_evaluate_all(config, cmp.polling.final_states)
        self.assertTrue(oracle_res.is_blocked())
        self.assertEqual(oracle_res.missing_datasets, ("ratings",))


class TestComparativeDuplicateEvents(unittest.TestCase):
    """
    Scenario:
      Duplicate events are transmitted:
        t = 5.0:  users v1
        t = 15.0: users v1  (DUPLICATE)
        t = 25.0: watch_history v1
        t = 35.0: ratings v1
    """

    def test_duplicate_event_does_not_cause_extra_trigger(self) -> None:
        config = _movie_config()
        workload = [
            make_timed_event(5.0, "users", "v1"),
            make_timed_event(15.0, "users", "v1"),  # exact duplicate
            make_timed_event(25.0, "watch_history", "v1"),
            make_timed_event(35.0, "ratings", "v1"),
        ]
        cmp = compare_baselines(config, workload, polling_interval=20.0)

        self.assertTrue(cmp.semantics_equivalent)
        # Both trigger exactly once
        self.assertEqual(cmp.event_driven.trigger_count, 1)
        self.assertEqual(cmp.polling.trigger_count, 1)
        self.assertFalse(cmp.event_driven.duplicate_trigger)
        self.assertFalse(cmp.polling.duplicate_trigger)

        # Event-driven triggers at t=35.0
        self.assertEqual(cmp.event_driven.detection_time, 35.0)
        # Polling (ticks at 0, 20, 40) triggers at t=40.0
        self.assertEqual(cmp.polling.detection_time, 40.0)
        self.assertEqual(cmp.polling.detection_latency, 5.0)


class TestComparativeNewVersionTriggersNewRun(unittest.TestCase):
    """
    Scenario:
      Run 1: all 3 datasets arrive at v1.
      Later, ratings arrives at v2 -> should trigger Run 2 for both approaches.
    """

    def test_new_version_triggers_second_run_in_both(self) -> None:
        config = _movie_config()
        workload = [
            make_timed_event(10.0, "users", "v1"),
            make_timed_event(20.0, "watch_history", "v1"),
            make_timed_event(30.0, "ratings", "v1"),  # triggers run 1
            make_timed_event(80.0, "ratings", "v2"),  # new version -> triggers run 2
        ]
        cmp = compare_baselines(config, workload, polling_interval=30.0, end_time=120.0)

        self.assertTrue(cmp.semantics_equivalent)
        self.assertEqual(cmp.event_driven.trigger_count, 2)
        self.assertEqual(cmp.polling.trigger_count, 2)

        # Event-driven triggers at 30.0 and 80.0
        self.assertEqual(cmp.event_driven.triggers[0].timestamp, 30.0)
        self.assertEqual(cmp.event_driven.triggers[1].timestamp, 80.0)

        # Polling (ticks: 0, 30, 60, 90, 120)
        # First trigger at tick 30.0 (ratings v1 was available at 30.0)
        self.assertEqual(cmp.polling.triggers[0].timestamp, 30.0)
        # Second trigger at tick 90.0 (ratings v2 arrived at 80.0)
        self.assertEqual(cmp.polling.triggers[1].timestamp, 90.0)

        # Both runs have identical trigger version mappings
        self.assertEqual(
            cmp.event_driven.triggers[0].trigger_versions,
            cmp.polling.triggers[0].trigger_versions,
        )
        self.assertEqual(
            cmp.event_driven.triggers[1].trigger_versions,
            cmp.polling.triggers[1].trigger_versions,
        )


class TestComparativeSimultaneousArrivals(unittest.TestCase):
    """
    Scenario:
      All dependencies arrive at the exact same simulated timestamp (e.g. t=10.0).
    """

    def test_simultaneous_arrivals(self) -> None:
        config = _movie_config()
        workload = [
            make_timed_event(10.0, "users", "v1"),
            make_timed_event(10.0, "watch_history", "v1"),
            make_timed_event(10.0, "ratings", "v1"),
        ]
        cmp = compare_baselines(config, workload, polling_interval=25.0)

        self.assertTrue(cmp.semantics_equivalent)
        self.assertEqual(cmp.final_dependency_ready_time, 10.0)

        # Event driven: triggers at 10.0 (latency 0.0)
        self.assertEqual(cmp.event_driven.detection_time, 10.0)
        self.assertEqual(cmp.event_driven.detection_latency, 0.0)

        # Polling ticks: 0.0, 25.0 -> triggers at 25.0 (latency 15.0)
        self.assertEqual(cmp.polling.detection_time, 25.0)
        self.assertEqual(cmp.polling.detection_latency, 15.0)


class TestPollingEventOrderingParity(unittest.TestCase):
    """Regression tests ensuring PollingBaseline matches Orchestrator event acceptance semantics."""

    def setUp(self) -> None:
        self.config = _simple_config(("ds_a", "ds_b"))

    def _run_both_modes(self, check_fn) -> None:
        check_fn("memory", InMemoryStorage())
        with tempfile.TemporaryDirectory() as tmp_dir:
            check_fn("disk", JsonFileStorage(Path(tmp_dir)))

    def test_lower_sequence_cannot_overwrite_newer_accepted_state(self) -> None:
        def _check(mode, storage) -> None:
            pb = PollingBaseline(self.config, polling_interval=10.0, storage=storage)
            workload = [
                make_timed_event(1.0, "ds_a", "v5", sequence=5),
                make_timed_event(2.0, "ds_a", "v2", sequence=2),
            ]
            pb.poll(10.0, workload)
            self.assertEqual(pb.states["ds_a"].version, "v5")
            self.assertEqual(pb.states["ds_a"].accepted_sequence, 5)
        self._run_both_modes(_check)

    def test_equal_sequence_conflicting_version_is_rejected(self) -> None:
        def _check(mode, storage) -> None:
            pb = PollingBaseline(self.config, polling_interval=10.0, storage=storage)
            ev1 = DatasetEvent("ds_a", "v3a", "2025-01-01T00:00:01+00:00", sequence=3)
            ev2 = DatasetEvent("ds_a", "v3b", "2025-01-01T00:00:02+00:00", sequence=3)
            workload = [
                TimedEvent(time=1.0, event=ev1),
                TimedEvent(time=2.0, event=ev2),
            ]
            pb.poll(10.0, workload)
            self.assertEqual(pb.states["ds_a"].version, "v3a")
            self.assertEqual(pb.states["ds_a"].accepted_sequence, 3)
        self._run_both_modes(_check)

    def test_equal_sequence_same_version_treated_as_duplicate(self) -> None:
        def _check(mode, storage) -> None:
            pb = PollingBaseline(self.config, polling_interval=10.0, storage=storage)
            workload = [
                make_timed_event(1.0, "ds_a", "v3", sequence=3),
                make_timed_event(2.0, "ds_b", "v1", sequence=1),
                make_timed_event(12.0, "ds_a", "v3", sequence=3),
            ]
            res = pb.run_workload(workload)
            self.assertEqual(res.trigger_count, 1)
            self.assertEqual(res.final_states["ds_a"].version, "v3")
        self._run_both_modes(_check)

    def test_repeated_event_id_does_not_change_state_or_last_updated(self) -> None:
        def _check(mode, storage) -> None:
            pb = PollingBaseline(self.config, polling_interval=10.0, storage=storage)
            ev1 = DatasetEvent("ds_a", "v1", "2025-01-01T00:00:01+00:00", event_id="fixed_id_1", sequence=1)
            # Conflicting payload carrying same event_id arrives on a later tick
            ev2 = DatasetEvent("ds_a", "v1_modified", "2025-01-01T00:00:15+00:00", event_id="fixed_id_1", sequence=2)
            pb.poll(10.0, [TimedEvent(1.0, ev1)])
            pb.poll(20.0, [TimedEvent(1.0, ev1), TimedEvent(15.0, ev2)])
            self.assertEqual(pb.states["ds_a"].version, "v1")
            self.assertEqual(pb.states["ds_a"].accepted_sequence, 1)
            self.assertEqual(pb.states["ds_a"].last_event_id, "fixed_id_1")
        self._run_both_modes(_check)

    def test_replayed_older_event_does_not_regress_accepted_state(self) -> None:
        def _check(mode, storage) -> None:
            pb = PollingBaseline(self.config, polling_interval=10.0, storage=storage)
            workload = [
                make_timed_event(1.0, "ds_a", "v1", sequence=1),
                make_timed_event(5.0, "ds_a", "v2", sequence=2),
                make_timed_event(15.0, "ds_a", "v1", sequence=1),
            ]
            pb.poll(10.0, workload)
            pb.poll(20.0, workload)
            self.assertEqual(pb.states["ds_a"].version, "v2")
            self.assertEqual(pb.states["ds_a"].accepted_sequence, 2)
        self._run_both_modes(_check)

    def test_legitimate_newer_events_are_accepted(self) -> None:
        def _check(mode, storage) -> None:
            pb = PollingBaseline(self.config, polling_interval=10.0, storage=storage)
            workload = [
                make_timed_event(1.0, "ds_a", "v1", sequence=1),
                make_timed_event(2.0, "ds_b", "v1", sequence=1),
                make_timed_event(15.0, "ds_a", "v2", sequence=2),
            ]
            res = pb.run_workload(workload)
            self.assertEqual(res.trigger_count, 2)
            self.assertEqual(res.final_states["ds_a"].version, "v2")
            self.assertEqual(res.final_states["ds_a"].accepted_sequence, 2)
        self._run_both_modes(_check)

    def test_polling_and_event_driven_retain_equivalent_final_state(self) -> None:
        """Both engines converge to identical final DatasetState across complex sequences."""
        ev_conflict_a = DatasetEvent("ds_a", "v2a", "2025-01-01T00:00:05+00:00", sequence=2)
        ev_conflict_b = DatasetEvent("ds_a", "v2b", "2025-01-01T00:00:08+00:00", sequence=2)
        ev_dup_id = DatasetEvent("ds_b", "v1_dup", "2025-01-01T00:00:25+00:00", event_id="b1_id", sequence=2)
        ev_b1 = DatasetEvent("ds_b", "v1", "2025-01-01T00:00:12+00:00", event_id="b1_id", sequence=1)

        workload = [
            TimedEvent(5.0, ev_conflict_a),                                  # seq=2 accepted
            TimedEvent(8.0, ev_conflict_b),                                  # seq=2 conflict -> rejected
            make_timed_event(11.0, "ds_a", "v1", sequence=1),                # stale lower seq -> rejected
            TimedEvent(12.0, ev_b1),                                         # seq=1 accepted -> triggers run 1
            TimedEvent(25.0, ev_dup_id),                                     # same event_id -> duplicate -> ignored
            make_timed_event(35.0, "ds_a", "v3", sequence=3),                # seq=3 accepted -> triggers run 2
        ]

        for mode in ("memory", "disk"):
            with self.subTest(storage_mode=mode):
                cmp = compare_baselines(self.config, workload, polling_interval=10.0, storage_mode=mode)
                self.assertTrue(cmp.semantics_equivalent)
                self.assertEqual(cmp.event_driven.trigger_count, 2)
                self.assertEqual(cmp.polling.trigger_count, 2)
                for ds_name in self.config.required_datasets:
                    ed_st = cmp.event_driven.final_states[ds_name]
                    pb_st = cmp.polling.final_states[ds_name]
                    self.assertEqual(pb_st.status, ed_st.status)
                    self.assertEqual(pb_st.version, ed_st.version)
                    self.assertEqual(pb_st.accepted_sequence, ed_st.accepted_sequence)
                    self.assertEqual(pb_st.last_event_id, ed_st.last_event_id)

    def test_legacy_unsequenced_fallback_behavior_preserved(self) -> None:
        """Date-like versions without sequence numbers preserve legacy fallback parity across engines."""
        workload = [
            make_timed_event(5.0, "ds_a", "2025-01-15"),
            make_timed_event(12.0, "ds_a", "2025-01-15"),  # duplicate legacy version
            make_timed_event(18.0, "ds_b", "2025-01-15"),
        ]
        for mode in ("memory", "disk"):
            with self.subTest(storage_mode=mode):
                cmp = compare_baselines(self.config, workload, polling_interval=10.0, storage_mode=mode)
                self.assertTrue(cmp.semantics_equivalent)
                self.assertEqual(cmp.event_driven.final_states["ds_a"].accepted_sequence, None)
                self.assertEqual(cmp.polling.final_states["ds_a"].accepted_sequence, None)

    def test_polling_states_snapshot_cannot_mutate_internal_state(self) -> None:
        pb = PollingBaseline(self.config, polling_interval=10.0, storage=InMemoryStorage())
        pb.poll(5.0, [make_timed_event(1.0, "ds_a", "v1", sequence=1)])
        leaked = pb.states
        leaked["ds_a"].version = "TAMPERED"
        leaked["ds_a"].accepted_sequence = None
        self.assertEqual(pb.states["ds_a"].version, "v1")
        self.assertEqual(pb.states["ds_a"].accepted_sequence, 1)

    def test_mixed_sequence_parity_between_polling_and_event_driven(self) -> None:
        """Both approaches reject unsequenced updates once sequenced and handle unsequenced->sequenced transition."""
        workload = [
            TimedEvent(1.0, DatasetEvent("ds_a", "2025-01-15", "2025-01-15T00:00:01+00:00", sequence=None)),
            TimedEvent(5.0, DatasetEvent("ds_a", "v1", "2025-01-15T00:00:05+00:00", sequence=1)),
            TimedEvent(12.0, DatasetEvent("ds_a", "v99", "2025-01-15T00:00:12+00:00", sequence=None)),  # rejected!
            TimedEvent(15.0, DatasetEvent("ds_b", "v1", "2025-01-15T00:00:15+00:00", sequence=1)),
            TimedEvent(25.0, DatasetEvent("ds_a", "v2", "2025-01-15T00:00:25+00:00", sequence=2)),
        ]
        for mode in ("memory", "disk"):
            with self.subTest(storage_mode=mode):
                cmp = compare_baselines(self.config, workload, polling_interval=10.0, storage_mode=mode)
                self.assertTrue(cmp.semantics_equivalent)
                self.assertEqual(cmp.event_driven.triggers[0].trigger_versions["ds_a"], "v1")
                self.assertEqual(cmp.polling.triggers[0].trigger_versions["ds_a"], "v1")
                self.assertEqual(cmp.event_driven.final_states["ds_a"].version, "v2")
                self.assertEqual(cmp.polling.final_states["ds_a"].version, "v2")
                self.assertEqual(cmp.event_driven.final_states["ds_a"].accepted_sequence, 2)
                self.assertEqual(cmp.polling.final_states["ds_a"].accepted_sequence, 2)


    def test_polling_processing_latency_includes_run_persistence_write(self) -> None:
        import time

        class SlowRunStorage(InMemoryStorage):
            def save_runs(self, pipeline_name, runs, index) -> None:
                time.sleep(0.01)
                super().save_runs(pipeline_name, runs, index)

        pb = PollingBaseline(self.config, polling_interval=10.0, storage=SlowRunStorage())
        rec = pb.poll(
            10.0,
            [
                make_timed_event(1.0, "ds_a", "v1", sequence=1),
                make_timed_event(2.0, "ds_b", "v1", sequence=1),
            ],
        )
        self.assertIsNotNone(rec)
        self.assertIsNotNone(rec.processing_latency_ms)
        self.assertGreaterEqual(rec.processing_latency_ms, 8.0)


if __name__ == "__main__":
    unittest.main()
