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

import unittest
from typing import List

from src.baselines.oracle import oracle_evaluate_all
from src.baselines.polling_baseline import (
    BaselineComparison,
    PollingBaseline,
    TimedEvent,
    compare_baselines,
    make_timed_event,
)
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


if __name__ == "__main__":
    unittest.main()
