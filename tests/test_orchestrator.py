"""
Tests for the Orchestrator (src/engine/orchestrator.py), the event-simulator
adapter (src/adapters/event_simulator.py), and the run registry
(src/engine/run_registry.py).

All tests use the Python standard library (unittest + tempfile).
No external dependencies.

Test groups
-----------
- TestMakeEvent                    – event simulator unit tests
- TestOrchestratorBlocked          – events that leave the pipeline BLOCKED
- TestOrchestratorTriggered        – events that TRIGGER the pipeline
- TestOrchestratorStatePersistence – state survives across Orchestrator restarts
- TestOrchestratorUnknownDataset   – events for unconfigured datasets are rejected
- TestDuplicateEventHandling       – same (dataset, version) pair is ignored
- TestIdempotentRunCreation        – same trigger key never creates a second run
- TestRunRegistryPersistence       – run registry survives restarts
- TestMovieAnalyticsEndToEnd       – full README four-step demonstration
"""

import tempfile
import unittest
from pathlib import Path

from src.adapters.event_simulator import make_event
from src.engine.condition_engine import UnsupportedConditionError
from src.engine.orchestrator import Orchestrator, UnknownDatasetError
from src.engine.run_registry import RunRegistry, build_trigger_key
from src.engine.storage import InMemoryStorage
from src.models.dataset_state import STATUS_READY, STATUS_MISSING
from src.models.pipeline_config import PipelineConfig
from src.models.pipeline_decision import VERDICT_TRIGGERED, VERDICT_BLOCKED
from src.models.process_result import (
    OUTCOME_DUPLICATE_EVENT,
    OUTCOME_BLOCKED,
    OUTCOME_TRIGGERED,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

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


class _TmpDir:
    """Context manager that creates and cleans up a temp state directory."""

    def __enter__(self) -> Path:
        self._tmp = tempfile.TemporaryDirectory()
        return Path(self._tmp.name)

    def __exit__(self, *_) -> None:
        self._tmp.cleanup()


# ---------------------------------------------------------------------------
# Event simulator unit tests
# ---------------------------------------------------------------------------

class TestMakeEvent(unittest.TestCase):

    def test_returns_dataset_event_with_correct_name(self) -> None:
        event = make_event("users", "v1")
        self.assertEqual(event.dataset_name, "users")

    def test_returns_dataset_event_with_correct_version(self) -> None:
        event = make_event("ratings", "v2")
        self.assertEqual(event.version, "v2")

    def test_timestamp_is_non_empty_string(self) -> None:
        event = make_event("users", "v1")
        self.assertIsInstance(event.timestamp, str)
        self.assertTrue(len(event.timestamp) > 0)

    def test_strips_whitespace_from_name(self) -> None:
        event = make_event("  users  ", "v1")
        self.assertEqual(event.dataset_name, "users")

    def test_strips_whitespace_from_version(self) -> None:
        event = make_event("users", "  v1  ")
        self.assertEqual(event.version, "v1")

    def test_empty_name_raises(self) -> None:
        with self.assertRaises(ValueError):
            make_event("", "v1")

    def test_empty_version_raises(self) -> None:
        with self.assertRaises(ValueError):
            make_event("users", "")


# ---------------------------------------------------------------------------
# Orchestrator — BLOCKED scenarios
# (process() now returns ProcessResult; inspect .decision for verdicts)
# ---------------------------------------------------------------------------

class TestOrchestratorBlocked(unittest.TestCase):

    def test_first_event_users_returns_blocked(self) -> None:
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            result = orch.process(make_event("users", "v1"))
            self.assertEqual(result.outcome, OUTCOME_BLOCKED)
            self.assertEqual(result.decision.verdict, VERDICT_BLOCKED)

    def test_after_users_missing_datasets_are_watch_history_and_ratings(self) -> None:
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            result = orch.process(make_event("users", "v1"))
            self.assertEqual(set(result.decision.missing_datasets), {"watch_history", "ratings"})

    def test_after_users_and_watch_history_only_ratings_missing(self) -> None:
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            orch.process(make_event("users", "v1"))
            result = orch.process(make_event("watch_history", "v1"))
            self.assertEqual(result.outcome, OUTCOME_BLOCKED)
            self.assertEqual(result.decision.missing_datasets, ("ratings",))

    def test_blocked_result_carries_pipeline_name(self) -> None:
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            result = orch.process(make_event("users", "v1"))
            self.assertEqual(result.decision.pipeline_name, "movie_analytics")

    def test_single_missing_dataset_in_two_dataset_pipeline(self) -> None:
        with _TmpDir() as state_dir:
            orch = Orchestrator(_simple_config(("ds_a", "ds_b")), state_dir)
            result = orch.process(make_event("ds_a", "v1"))
            self.assertEqual(result.outcome, OUTCOME_BLOCKED)
            self.assertEqual(result.decision.missing_datasets, ("ds_b",))

    def test_blocked_result_has_no_logical_run(self) -> None:
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            result = orch.process(make_event("users", "v1"))
            self.assertIsNone(result.logical_run)


# ---------------------------------------------------------------------------
# Orchestrator — TRIGGERED scenarios
# ---------------------------------------------------------------------------

class TestOrchestratorTriggered(unittest.TestCase):

    def test_all_datasets_arriving_triggers(self) -> None:
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            orch.process(make_event("users", "v1"))
            orch.process(make_event("watch_history", "v1"))
            result = orch.process(make_event("ratings", "v1"))
            self.assertEqual(result.outcome, OUTCOME_TRIGGERED)
            self.assertEqual(result.decision.verdict, VERDICT_TRIGGERED)

    def test_triggered_result_has_empty_missing_datasets(self) -> None:
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            orch.process(make_event("users", "v1"))
            orch.process(make_event("watch_history", "v1"))
            result = orch.process(make_event("ratings", "v1"))
            self.assertEqual(result.decision.missing_datasets, ())

    def test_triggered_result_carries_pipeline_name(self) -> None:
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            orch.process(make_event("users", "v1"))
            orch.process(make_event("watch_history", "v1"))
            result = orch.process(make_event("ratings", "v1"))
            self.assertEqual(result.decision.pipeline_name, "movie_analytics")

    def test_triggered_result_has_logical_run(self) -> None:
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            orch.process(make_event("users", "v1"))
            orch.process(make_event("watch_history", "v1"))
            result = orch.process(make_event("ratings", "v1"))
            self.assertIsNotNone(result.logical_run)
            self.assertEqual(result.logical_run.pipeline_name, "movie_analytics")

    def test_first_trigger_creates_new_run(self) -> None:
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            orch.process(make_event("users", "v1"))
            orch.process(make_event("watch_history", "v1"))
            result = orch.process(make_event("ratings", "v1"))
            self.assertTrue(result.run_was_new)

    def test_single_dataset_pipeline_triggers_on_first_event(self) -> None:
        with _TmpDir() as state_dir:
            config = PipelineConfig(
                pipeline_name="solo",
                required_datasets=frozenset(["only_ds"]),
                trigger_condition="ALL",
            )
            orch = Orchestrator(config, state_dir)
            result = orch.process(make_event("only_ds", "v1"))
            self.assertEqual(result.outcome, OUTCOME_TRIGGERED)

    def test_order_of_arrival_does_not_matter(self) -> None:
        """Arriving in ratings -> watch_history -> users order still triggers."""
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            orch.process(make_event("ratings", "v1"))
            orch.process(make_event("watch_history", "v1"))
            result = orch.process(make_event("users", "v1"))
            self.assertEqual(result.outcome, OUTCOME_TRIGGERED)


# ---------------------------------------------------------------------------
# State persistence across Orchestrator instances
# ---------------------------------------------------------------------------

class TestOrchestratorStatePersistence(unittest.TestCase):

    def test_state_is_persisted_after_each_event(self) -> None:
        """A fresh Orchestrator reading the same state dir sees previous events."""
        with _TmpDir() as state_dir:
            orch1 = Orchestrator(_movie_config(), state_dir)
            orch1.process(make_event("users", "v1"))
            orch1.process(make_event("watch_history", "v1"))

            orch2 = Orchestrator(_movie_config(), state_dir)
            self.assertEqual(orch2.states["users"].status, STATUS_READY)
            self.assertEqual(orch2.states["watch_history"].status, STATUS_READY)
            self.assertEqual(orch2.states["ratings"].status, STATUS_MISSING)

    def test_version_is_persisted(self) -> None:
        with _TmpDir() as state_dir:
            orch1 = Orchestrator(_movie_config(), state_dir)
            orch1.process(make_event("ratings", "v99"))

            orch2 = Orchestrator(_movie_config(), state_dir)
            self.assertEqual(orch2.states["ratings"].version, "v99")

    def test_fresh_orchestrator_sees_all_missing_initially(self) -> None:
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            for name in ["users", "watch_history", "ratings"]:
                self.assertEqual(orch.states[name].status, STATUS_MISSING)

    def test_state_reflects_after_event(self) -> None:
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            orch.process(make_event("users", "v1"))
            self.assertEqual(orch.states["users"].status, STATUS_READY)
            self.assertEqual(orch.states["watch_history"].status, STATUS_MISSING)


# ---------------------------------------------------------------------------
# Unknown / unconfigured dataset events
# ---------------------------------------------------------------------------

class TestOrchestratorUnknownDataset(unittest.TestCase):

    def test_unknown_dataset_raises_unknown_dataset_error(self) -> None:
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            with self.assertRaises(UnknownDatasetError):
                orch.process(make_event("unrelated_dataset", "v1"))

    def test_error_message_includes_dataset_name(self) -> None:
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            with self.assertRaises(UnknownDatasetError) as ctx:
                orch.process(make_event("typo_dataset", "v1"))
            self.assertIn("typo_dataset", str(ctx.exception))

    def test_error_message_includes_pipeline_name(self) -> None:
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            with self.assertRaises(UnknownDatasetError) as ctx:
                orch.process(make_event("unknown", "v1"))
            self.assertIn("movie_analytics", str(ctx.exception))

    def test_unknown_event_does_not_corrupt_state(self) -> None:
        """After an unknown event is rejected, valid events still work."""
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            orch.process(make_event("users", "v1"))
            try:
                orch.process(make_event("bad_dataset", "v1"))
            except UnknownDatasetError:
                pass
            self.assertEqual(orch.states["users"].status, STATUS_READY)


# ---------------------------------------------------------------------------
# A. Duplicate-event handling
# ---------------------------------------------------------------------------

class TestDuplicateEventHandling(unittest.TestCase):

    def test_first_event_is_processed_normally(self) -> None:
        """A. First event is processed normally (not a duplicate)."""
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            result = orch.process(make_event("users", "v1"))
            self.assertNotEqual(result.outcome, OUTCOME_DUPLICATE_EVENT)

    def test_exact_replay_is_detected_as_duplicate(self) -> None:
        """B. Exact same (dataset, version) replay is ignored."""
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            orch.process(make_event("users", "v1"))
            result = orch.process(make_event("users", "v1"))
            self.assertEqual(result.outcome, OUTCOME_DUPLICATE_EVENT)

    def test_duplicate_result_carries_dataset_and_version(self) -> None:
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            orch.process(make_event("ratings", "v1"))
            result = orch.process(make_event("ratings", "v1"))
            self.assertEqual(result.dataset_name, "ratings")
            self.assertEqual(result.version, "v1")

    def test_duplicate_result_has_no_decision(self) -> None:
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            orch.process(make_event("users", "v1"))
            result = orch.process(make_event("users", "v1"))
            self.assertIsNone(result.decision)

    def test_duplicate_does_not_change_state(self) -> None:
        """C. Duplicate event does not alter the stored state."""
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            orch.process(make_event("users", "v1"))
            # Capture state before replay.
            ts_before = orch.states["users"].last_updated
            orch.process(make_event("users", "v1"))  # duplicate
            ts_after = orch.states["users"].last_updated
            self.assertEqual(ts_before, ts_after)

    def test_new_version_is_not_a_duplicate(self) -> None:
        """D. A new version is processed as a new event."""
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            orch.process(make_event("users", "v1"))
            result = orch.process(make_event("users", "v2"))
            self.assertNotEqual(result.outcome, OUTCOME_DUPLICATE_EVENT)

    def test_new_version_updates_state(self) -> None:
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            orch.process(make_event("users", "v1"))
            orch.process(make_event("users", "v2"))
            self.assertEqual(orch.states["users"].version, "v2")

    def test_duplicate_detection_survives_restart(self) -> None:
        """Duplicate detection works across a fresh Orchestrator instance."""
        with _TmpDir() as state_dir:
            orch1 = Orchestrator(_movie_config(), state_dir)
            orch1.process(make_event("users", "v1"))

            orch2 = Orchestrator(_movie_config(), state_dir)
            result = orch2.process(make_event("users", "v1"))
            self.assertEqual(result.outcome, OUTCOME_DUPLICATE_EVENT)

    def test_ratings_v1_replay_after_trigger_is_duplicate(self) -> None:
        """After TRIGGERED, replaying a dataset event is still a duplicate."""
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            orch.process(make_event("users", "v1"))
            orch.process(make_event("watch_history", "v1"))
            orch.process(make_event("ratings", "v1"))          # TRIGGERED
            result = orch.process(make_event("ratings", "v1")) # replay
            self.assertEqual(result.outcome, OUTCOME_DUPLICATE_EVENT)


# ---------------------------------------------------------------------------
# E–G. Idempotent logical run creation
# ---------------------------------------------------------------------------

class TestIdempotentRunCreation(unittest.TestCase):

    def test_first_trigger_creates_exactly_one_run(self) -> None:
        """E. First time all datasets are READY creates exactly one logical run."""
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            orch.process(make_event("users", "v1"))
            orch.process(make_event("watch_history", "v1"))
            orch.process(make_event("ratings", "v1"))
            self.assertEqual(len(orch.run_registry.all_runs), 1)

    def test_re_evaluation_of_same_versions_does_not_create_second_run(self) -> None:
        """F. Repeated evaluation with same versions does not create another run.

        We simulate this by sending a new-version event that doesn't change
        the trigger key (i.e., the triggering versions are the same).
        In practice the same-version replay is caught by duplicate-event
        detection; here we verify directly via the registry."""
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            orch.process(make_event("users", "v1"))
            orch.process(make_event("watch_history", "v1"))
            result1 = orch.process(make_event("ratings", "v1"))

            # Simulate the idempotency path via registry directly.
            trigger_key = build_trigger_key(orch.config, orch.states)
            existing = orch.run_registry.find_run(trigger_key)
            self.assertIsNotNone(existing)
            self.assertEqual(existing.run_id, result1.logical_run.run_id)
            # Only one run total.
            self.assertEqual(len(orch.run_registry.all_runs), 1)

    def test_new_dataset_version_creates_new_run(self) -> None:
        """G. A genuinely new dataset version can create a new logical run."""
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            # First trigger: all v1.
            orch.process(make_event("users", "v1"))
            orch.process(make_event("watch_history", "v1"))
            orch.process(make_event("ratings", "v1"))
            run1_id = orch.run_registry.all_runs[0].run_id

            # New version for ratings — different trigger key.
            result = orch.process(make_event("ratings", "v2"))
            self.assertEqual(result.outcome, OUTCOME_TRIGGERED)
            self.assertTrue(result.run_was_new)
            self.assertNotEqual(result.logical_run.run_id, run1_id)
            self.assertEqual(len(orch.run_registry.all_runs), 2)

    def test_run_contains_correct_trigger_versions(self) -> None:
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            orch.process(make_event("users", "v1"))
            orch.process(make_event("watch_history", "v1"))
            result = orch.process(make_event("ratings", "v1"))
            tv = result.logical_run.trigger_versions
            self.assertEqual(tv["users"], "v1")
            self.assertEqual(tv["watch_history"], "v1")
            self.assertEqual(tv["ratings"], "v1")

    def test_run_has_pipeline_name(self) -> None:
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            orch.process(make_event("users", "v1"))
            orch.process(make_event("watch_history", "v1"))
            result = orch.process(make_event("ratings", "v1"))
            self.assertEqual(result.logical_run.pipeline_name, "movie_analytics")


# ---------------------------------------------------------------------------
# H. Run registry persistence
# ---------------------------------------------------------------------------

class TestRunRegistryPersistence(unittest.TestCase):

    def test_registry_file_is_created_on_trigger(self) -> None:
        """H. Run registry persists and can be loaded after a new instance."""
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            orch.process(make_event("users", "v1"))
            orch.process(make_event("watch_history", "v1"))
            orch.process(make_event("ratings", "v1"))
            registry_file = state_dir / "movie_analytics_runs.json"
            self.assertTrue(registry_file.exists())

    def test_run_is_visible_in_fresh_registry(self) -> None:
        with _TmpDir() as state_dir:
            orch1 = Orchestrator(_movie_config(), state_dir)
            orch1.process(make_event("users", "v1"))
            orch1.process(make_event("watch_history", "v1"))
            result = orch1.process(make_event("ratings", "v1"))
            run_id = result.logical_run.run_id

            # Fresh registry loaded from disk.
            registry2 = RunRegistry("movie_analytics", state_dir)
            self.assertEqual(len(registry2.all_runs), 1)
            self.assertEqual(registry2.all_runs[0].run_id, run_id)

    def test_idempotency_check_works_across_restart(self) -> None:
        """A second orchestrator reuses the existing run — no new run created."""
        with _TmpDir() as state_dir:
            orch1 = Orchestrator(_movie_config(), state_dir)
            orch1.process(make_event("users", "v1"))
            orch1.process(make_event("watch_history", "v1"))
            result1 = orch1.process(make_event("ratings", "v1"))

            # Second orchestrator; ratings v1 is a duplicate — outcome is DUPLICATE_EVENT.
            orch2 = Orchestrator(_movie_config(), state_dir)
            result2 = orch2.process(make_event("ratings", "v1"))
            self.assertEqual(result2.outcome, OUTCOME_DUPLICATE_EVENT)
            # Still only one run exists.
            self.assertEqual(len(orch2.run_registry.all_runs), 1)
            self.assertEqual(orch2.run_registry.all_runs[0].run_id, result1.logical_run.run_id)

    def test_trigger_key_is_deterministic(self) -> None:
        """Same pipeline + same versions always produce the same trigger key."""
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            orch.process(make_event("users", "v1"))
            orch.process(make_event("watch_history", "v1"))
            orch.process(make_event("ratings", "v1"))
            key1 = build_trigger_key(orch.config, orch.states)
            key2 = build_trigger_key(orch.config, orch.states)
            self.assertEqual(key1, key2)


# ---------------------------------------------------------------------------
# Full Movie Analytics end-to-end scenario (README demonstration)
# ---------------------------------------------------------------------------

class TestMovieAnalyticsEndToEnd(unittest.TestCase):
    """
    Reproduces the complete demonstration including duplicate suppression.

    Step 1  users v1          -> BLOCKED
    Step 2  watch_history v1  -> BLOCKED
    Step 3  ratings v1        -> TRIGGERED  (run created)
    Step 4  ratings v1 replay -> DUPLICATE_EVENT  (no new run)
    """

    def test_full_scenario_with_duplicate(self) -> None:
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)

            # Step 1
            r1 = orch.process(make_event("users", "v1"))
            self.assertEqual(r1.outcome, OUTCOME_BLOCKED)
            self.assertEqual(set(r1.decision.missing_datasets), {"watch_history", "ratings"})

            # Step 2
            r2 = orch.process(make_event("watch_history", "v1"))
            self.assertEqual(r2.outcome, OUTCOME_BLOCKED)
            self.assertEqual(set(r2.decision.missing_datasets), {"ratings"})

            # Step 3
            r3 = orch.process(make_event("ratings", "v1"))
            self.assertEqual(r3.outcome, OUTCOME_TRIGGERED)
            self.assertIsNotNone(r3.logical_run)
            self.assertTrue(r3.run_was_new)

            # Step 4 — replay
            r4 = orch.process(make_event("ratings", "v1"))
            self.assertEqual(r4.outcome, OUTCOME_DUPLICATE_EVENT)
            self.assertIsNone(r4.decision)
            self.assertIsNone(r4.logical_run)

            # Only one run total.
            self.assertEqual(len(orch.run_registry.all_runs), 1)

    def test_state_snapshot_in_triggered_result_shows_all_ready(self) -> None:
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            orch.process(make_event("users", "v1"))
            orch.process(make_event("watch_history", "v1"))
            r3 = orch.process(make_event("ratings", "v1"))

            for name in ["users", "watch_history", "ratings"]:
                self.assertIn(name, r3.decision.dataset_snapshot)
                self.assertEqual(r3.decision.dataset_snapshot[name].status, STATUS_READY)

# ---------------------------------------------------------------------------
# G. Simulated Pipeline Trigger
# ---------------------------------------------------------------------------

class TestSimulatedPipelineTrigger(unittest.TestCase):

    def test_newly_created_logical_run_calls_simulated_trigger(self) -> None:
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            orch.process(make_event("users", "v1"))
            orch.process(make_event("watch_history", "v1"))
            r3 = orch.process(make_event("ratings", "v1"))

            self.assertEqual(r3.outcome, OUTCOME_TRIGGERED)
            self.assertTrue(r3.run_was_new)
            self.assertEqual(r3.pipeline_trigger_result, "SIMULATED_PIPELINE_TRIGGER")

    def test_blocked_does_not_call_trigger(self) -> None:
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            r1 = orch.process(make_event("users", "v1"))
            self.assertEqual(r1.outcome, OUTCOME_BLOCKED)
            self.assertIsNone(r1.pipeline_trigger_result)

    def test_duplicate_event_does_not_call_trigger(self) -> None:
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            orch.process(make_event("users", "v1"))
            r2 = orch.process(make_event("users", "v1"))
            self.assertEqual(r2.outcome, OUTCOME_DUPLICATE_EVENT)
            self.assertIsNone(r2.pipeline_trigger_result)

    def test_existing_logical_run_does_not_call_trigger(self) -> None:
        # Create a registry with an existing run, or simulate restarting
        with _TmpDir() as state_dir:
            orch1 = Orchestrator(_movie_config(), state_dir)
            orch1.process(make_event("users", "v1"))
            orch1.process(make_event("watch_history", "v1"))
            r3 = orch1.process(make_event("ratings", "v1"))
            self.assertEqual(r3.pipeline_trigger_result, "SIMULATED_PIPELINE_TRIGGER")
            
            # Simulate state having users MISSING on disk while the (v1, v1, v1) run
            # already exists in RunRegistry, then restart and re-advance users to v1.
            from src.engine.state_store import save_state
            from src.models.dataset_state import DatasetState
            reset_states = orch1.states
            reset_states["users"] = DatasetState(dataset_name="users", status=STATUS_MISSING)
            save_state("movie_analytics", reset_states, state_dir)

            orch2 = Orchestrator(_movie_config(), state_dir)
            r_retrigger = orch2.process(make_event("users", "v1"))
            self.assertEqual(r_retrigger.outcome, OUTCOME_TRIGGERED)
            self.assertFalse(r_retrigger.run_was_new)
            self.assertIsNone(r_retrigger.pipeline_trigger_result)

    def test_new_version_calls_trigger_again(self) -> None:
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            orch.process(make_event("users", "v1"))
            orch.process(make_event("watch_history", "v1"))
            r3 = orch.process(make_event("ratings", "v1"))
            self.assertEqual(r3.pipeline_trigger_result, "SIMULATED_PIPELINE_TRIGGER")

            # New version
            r4 = orch.process(make_event("ratings", "v2"))
            self.assertEqual(r4.outcome, OUTCOME_TRIGGERED)
            self.assertTrue(r4.run_was_new)
            self.assertEqual(r4.pipeline_trigger_result, "SIMULATED_PIPELINE_TRIGGER")


class TestOrchestratorStateIsolation(unittest.TestCase):
    """External callers must not be able to mutate internal or persisted orchestrator state."""

    def test_mutating_returned_states_snapshot_does_not_affect_orchestrator(self) -> None:
        with _TmpDir() as state_dir:
            orch = Orchestrator(_movie_config(), state_dir)
            orch.process(make_event("users", "v1", sequence=1))
            r_partial = orch.process(make_event("watch_history", "v1", sequence=1))

            # Mutate returned dict, nested DatasetState, and decision snapshot
            leaked_view = orch.states
            leaked_view["users"].version = "TAMPERED"
            leaked_view["users"].accepted_sequence = None
            leaked_view["ratings"] = leaked_view["users"]
            r_partial.decision.dataset_snapshot["users"].version = "TAMPERED_DECISION"

            # Internal orchestrator state must remain intact
            self.assertEqual(orch.states["users"].version, "v1")
            self.assertEqual(orch.states["users"].accepted_sequence, 1)
            self.assertEqual(orch.states["ratings"].status, STATUS_MISSING)

            # Replaying users v1 must still be detected as duplicate, not advancement
            dup = orch.process(make_event("users", "v1", sequence=1))
            self.assertEqual(dup.outcome, OUTCOME_DUPLICATE_EVENT)

            # Reloading from disk must still reflect clean state
            orch_reloaded = Orchestrator(_movie_config(), state_dir)
            self.assertEqual(orch_reloaded.states["users"].version, "v1")
            self.assertEqual(orch_reloaded.states["ratings"].status, STATUS_MISSING)


class TestUnsupportedGeneralizedOrchestrationRejected(unittest.TestCase):
    """Generalized condition_rule configs must fail explicitly before state mutation or dispatch."""

    def test_orchestrator_init_rejects_condition_rule_without_touching_storage(self) -> None:
        storage = InMemoryStorage()
        cfg = PipelineConfig(
            pipeline_name="movie_analytics_rule",
            required_datasets=frozenset(["ratings", "users", "watch_history"]),
            condition_rule="(ratings AND users) OR watch_history",
        )
        with self.assertRaises(UnsupportedConditionError):
            Orchestrator(cfg, storage=storage)

        self.assertEqual(storage.load_state("movie_analytics_rule"), {})
        self.assertEqual(storage.load_runs("movie_analytics_rule"), ([], {}))
        self.assertEqual(storage.stats["state_writes"], 0)
        self.assertEqual(storage.stats["run_writes"], 0)

    def test_orchestrator_process_rejects_condition_rule_before_state_mutation(self) -> None:
        storage = InMemoryStorage()
        base_cfg = _movie_config()
        orch = Orchestrator(base_cfg, storage=storage)
        rule_cfg = PipelineConfig(
            pipeline_name="movie_analytics",
            required_datasets=frozenset(["users", "watch_history", "ratings"]),
            condition_rule="ANY(users, watch_history, ratings)",
        )
        # Swap _config directly to verify process() and reconcile_pending_runs() guards too
        orch._config = rule_cfg
        with self.assertRaises(UnsupportedConditionError):
            orch.process(make_event("users", "v1", sequence=1))
        with self.assertRaises(UnsupportedConditionError):
            orch.reconcile_pending_runs()

        # State and runs must remain completely untouched
        self.assertEqual(orch.states["users"].status, STATUS_MISSING)
        self.assertEqual(len(orch.run_registry.all_runs), 0)


if __name__ == "__main__":
    unittest.main()
