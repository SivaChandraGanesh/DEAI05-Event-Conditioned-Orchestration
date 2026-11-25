"""
Tests for the condition evaluation engine (src/engine/condition_engine.py).

All tests use the Python standard library (unittest).  No external dependencies.

Test groups
-----------
- TestAllConditionBlocked      – various BLOCKED scenarios for the ALL evaluator
- TestAllConditionTriggered    – TRIGGERED scenario for the ALL evaluator
- TestExtraStatesIgnored       – states for datasets outside the config are ignored
- TestUnsupportedCondition     – unknown condition type raises clearly
- TestMovieAnalyticsScenario   – full four-step demonstration from the README
"""

import unittest
from typing import Dict

from src.engine.condition_engine import evaluate_condition, UnsupportedConditionError
from src.models.dataset_state import DatasetState, STATUS_READY, STATUS_MISSING
from src.models.pipeline_config import PipelineConfig
from src.models.pipeline_decision import VERDICT_TRIGGERED, VERDICT_BLOCKED


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _config(
    required: tuple,
    condition: str = "ALL",
    name: str = "test_pipeline",
) -> PipelineConfig:
    return PipelineConfig(
        pipeline_name=name,
        required_datasets=frozenset(required),
        trigger_condition=condition,
    )


def _ready(dataset_name: str, version: str = "v1") -> DatasetState:
    return DatasetState(
        dataset_name=dataset_name,
        status=STATUS_READY,
        version=version,
        last_updated="2025-01-01T00:00:00+00:00",
    )


def _missing(dataset_name: str) -> DatasetState:
    return DatasetState(dataset_name=dataset_name, status=STATUS_MISSING)


# ---------------------------------------------------------------------------
# ALL condition — BLOCKED scenarios
# ---------------------------------------------------------------------------

class TestAllConditionBlocked(unittest.TestCase):

    def test_all_datasets_missing_returns_blocked(self) -> None:
        config = _config(("users", "watch_history", "ratings"))
        states: Dict[str, DatasetState] = {
            "users": _missing("users"),
            "watch_history": _missing("watch_history"),
            "ratings": _missing("ratings"),
        }
        decision = evaluate_condition(config, states)
        self.assertEqual(decision.verdict, VERDICT_BLOCKED)
        self.assertTrue(decision.is_blocked())
        self.assertFalse(decision.is_triggered())

    def test_all_datasets_missing_reports_all_missing_names(self) -> None:
        config = _config(("users", "watch_history", "ratings"))
        states = {
            "users": _missing("users"),
            "watch_history": _missing("watch_history"),
            "ratings": _missing("ratings"),
        }
        decision = evaluate_condition(config, states)
        self.assertEqual(
            set(decision.missing_datasets),
            {"users", "watch_history", "ratings"},
        )

    def test_one_dataset_missing_returns_blocked(self) -> None:
        config = _config(("users", "watch_history", "ratings"))
        states = {
            "users": _ready("users"),
            "watch_history": _ready("watch_history"),
            "ratings": _missing("ratings"),
        }
        decision = evaluate_condition(config, states)
        self.assertEqual(decision.verdict, VERDICT_BLOCKED)

    def test_one_dataset_missing_reports_exact_missing_name(self) -> None:
        config = _config(("users", "watch_history", "ratings"))
        states = {
            "users": _ready("users"),
            "watch_history": _ready("watch_history"),
            "ratings": _missing("ratings"),
        }
        decision = evaluate_condition(config, states)
        self.assertEqual(decision.missing_datasets, ("ratings",))

    def test_two_datasets_missing_reports_both(self) -> None:
        config = _config(("users", "watch_history", "ratings"))
        states = {
            "users": _ready("users"),
            "watch_history": _missing("watch_history"),
            "ratings": _missing("ratings"),
        }
        decision = evaluate_condition(config, states)
        self.assertEqual(decision.verdict, VERDICT_BLOCKED)
        self.assertEqual(
            set(decision.missing_datasets),
            {"watch_history", "ratings"},
        )

    def test_dataset_absent_from_states_counts_as_missing(self) -> None:
        """A required dataset not yet in the states dict is treated as MISSING."""
        config = _config(("users", "ratings"))
        states = {
            "users": _ready("users"),
            # "ratings" not present at all
        }
        decision = evaluate_condition(config, states)
        self.assertEqual(decision.verdict, VERDICT_BLOCKED)
        self.assertIn("ratings", decision.missing_datasets)

    def test_blocked_decision_has_empty_missing_tuple_only_when_triggered(self) -> None:
        config = _config(("ds_a",))
        states = {"ds_a": _missing("ds_a")}
        decision = evaluate_condition(config, states)
        self.assertGreater(len(decision.missing_datasets), 0)

    def test_pipeline_name_echoed_in_blocked_decision(self) -> None:
        config = _config(("ds",), name="my_pipeline")
        states = {"ds": _missing("ds")}
        decision = evaluate_condition(config, states)
        self.assertEqual(decision.pipeline_name, "my_pipeline")


# ---------------------------------------------------------------------------
# ALL condition — TRIGGERED scenario
# ---------------------------------------------------------------------------

class TestAllConditionTriggered(unittest.TestCase):

    def test_all_ready_returns_triggered(self) -> None:
        config = _config(("users", "watch_history", "ratings"))
        states = {
            "users": _ready("users"),
            "watch_history": _ready("watch_history"),
            "ratings": _ready("ratings"),
        }
        decision = evaluate_condition(config, states)
        self.assertEqual(decision.verdict, VERDICT_TRIGGERED)
        self.assertTrue(decision.is_triggered())
        self.assertFalse(decision.is_blocked())

    def test_triggered_decision_has_empty_missing_datasets(self) -> None:
        config = _config(("users", "watch_history", "ratings"))
        states = {
            "users": _ready("users"),
            "watch_history": _ready("watch_history"),
            "ratings": _ready("ratings"),
        }
        decision = evaluate_condition(config, states)
        self.assertEqual(decision.missing_datasets, ())

    def test_single_required_dataset_ready_triggers(self) -> None:
        config = _config(("sole_ds",))
        states = {"sole_ds": _ready("sole_ds")}
        decision = evaluate_condition(config, states)
        self.assertEqual(decision.verdict, VERDICT_TRIGGERED)

    def test_pipeline_name_echoed_in_triggered_decision(self) -> None:
        config = _config(("ds",), name="analytics_pipeline")
        states = {"ds": _ready("ds")}
        decision = evaluate_condition(config, states)
        self.assertEqual(decision.pipeline_name, "analytics_pipeline")

    def test_triggered_snapshot_contains_required_datasets(self) -> None:
        config = _config(("users", "ratings"))
        states = {
            "users": _ready("users"),
            "ratings": _ready("ratings"),
        }
        decision = evaluate_condition(config, states)
        self.assertIn("users", decision.dataset_snapshot)
        self.assertIn("ratings", decision.dataset_snapshot)


# ---------------------------------------------------------------------------
# Extra states outside config are ignored
# ---------------------------------------------------------------------------

class TestExtraStatesIgnored(unittest.TestCase):

    def test_extra_ready_dataset_does_not_trigger_if_required_missing(self) -> None:
        """A READY dataset not in the config must not inflate the readiness check."""
        config = _config(("users", "ratings"))
        states = {
            "users": _ready("users"),
            "ratings": _missing("ratings"),
            "unrelated_ds": _ready("unrelated_ds"),  # not in config
        }
        decision = evaluate_condition(config, states)
        self.assertEqual(decision.verdict, VERDICT_BLOCKED)
        self.assertIn("ratings", decision.missing_datasets)

    def test_extra_dataset_absent_from_snapshot(self) -> None:
        """Snapshot should contain only required datasets."""
        config = _config(("users",))
        states = {
            "users": _ready("users"),
            "extra": _ready("extra"),
        }
        decision = evaluate_condition(config, states)
        self.assertNotIn("extra", decision.dataset_snapshot)

    def test_extra_missing_dataset_not_in_missing_list(self) -> None:
        """Datasets outside the config must not appear in missing_datasets."""
        config = _config(("users",))
        states = {
            "users": _ready("users"),
            "extra": _missing("extra"),
        }
        decision = evaluate_condition(config, states)
        self.assertEqual(decision.verdict, VERDICT_TRIGGERED)
        self.assertNotIn("extra", decision.missing_datasets)


# ---------------------------------------------------------------------------
# Unsupported condition type
# ---------------------------------------------------------------------------

class TestUnsupportedCondition(unittest.TestCase):

    def test_unknown_condition_raises_unsupported_condition_error(self) -> None:
        config = _config(("ds",), condition="ANY")
        states = {"ds": _ready("ds")}
        with self.assertRaises(UnsupportedConditionError):
            evaluate_condition(config, states)

    def test_error_message_names_the_bad_condition(self) -> None:
        config = _config(("ds",), condition="QUORUM")
        states = {"ds": _ready("ds")}
        with self.assertRaises(UnsupportedConditionError) as ctx:
            evaluate_condition(config, states)
        self.assertIn("QUORUM", str(ctx.exception))

    def test_error_message_names_supported_conditions(self) -> None:
        config = _config(("ds",), condition="BOGUS")
        states = {"ds": _ready("ds")}
        with self.assertRaises(UnsupportedConditionError) as ctx:
            evaluate_condition(config, states)
        self.assertIn("ALL", str(ctx.exception))

    def test_condition_rule_config_rejected_cleanly_by_legacy_engine(self) -> None:
        config = PipelineConfig(
            pipeline_name="rule_pipeline",
            required_datasets=frozenset(["ratings", "users"]),
            condition_rule="ratings OR users",
        )
        states = {"ratings": _ready("ratings")}
        with self.assertRaises(UnsupportedConditionError) as ctx:
            evaluate_condition(config, states)
        self.assertIn("evaluate_config_rule", str(ctx.exception))


# ---------------------------------------------------------------------------
# Movie Analytics full four-step scenario (README demonstration)
# ---------------------------------------------------------------------------

class TestMovieAnalyticsScenario(unittest.TestCase):
    """
    Reproduces the exact demonstration from the README:

    Step 1 – users arrives       → BLOCKED (watch_history, ratings missing)
    Step 2 – watch_history arrives → BLOCKED (ratings missing)
    Step 3 – ratings arrives     → TRIGGERED
    Step 4 – repeat step 3 (same states) → still TRIGGERED (idempotent eval)
    """

    def setUp(self) -> None:
        self.config = PipelineConfig(
            pipeline_name="movie_analytics",
            required_datasets=frozenset(["users", "watch_history", "ratings"]),
            trigger_condition="ALL",
        )

    def _states(self, ready_names: tuple) -> Dict[str, DatasetState]:
        all_names = ["users", "watch_history", "ratings"]
        return {
            name: _ready(name) if name in ready_names else _missing(name)
            for name in all_names
        }

    def test_step1_only_users_ready(self) -> None:
        states = self._states(("users",))
        decision = evaluate_condition(self.config, states)

        self.assertEqual(decision.verdict, VERDICT_BLOCKED)
        self.assertEqual(set(decision.missing_datasets), {"watch_history", "ratings"})

    def test_step2_users_and_watch_history_ready(self) -> None:
        states = self._states(("users", "watch_history"))
        decision = evaluate_condition(self.config, states)

        self.assertEqual(decision.verdict, VERDICT_BLOCKED)
        self.assertEqual(decision.missing_datasets, ("ratings",))

    def test_step3_all_ready_triggered(self) -> None:
        states = self._states(("users", "watch_history", "ratings"))
        decision = evaluate_condition(self.config, states)

        self.assertEqual(decision.verdict, VERDICT_TRIGGERED)
        self.assertEqual(decision.missing_datasets, ())

    def test_step4_re_evaluation_of_same_states_still_triggered(self) -> None:
        """Evaluating the same READY states twice produces the same result —
        condition evaluation itself is pure and has no side-effects."""
        states = self._states(("users", "watch_history", "ratings"))
        d1 = evaluate_condition(self.config, states)
        d2 = evaluate_condition(self.config, states)

        self.assertEqual(d1.verdict, VERDICT_TRIGGERED)
        self.assertEqual(d2.verdict, VERDICT_TRIGGERED)

    def test_pipeline_name_preserved_throughout(self) -> None:
        for ready_names in [("users",), ("users", "watch_history"), ("users", "watch_history", "ratings")]:
            with self.subTest(ready=ready_names):
                decision = evaluate_condition(self.config, self._states(ready_names))
                self.assertEqual(decision.pipeline_name, "movie_analytics")


if __name__ == "__main__":
    unittest.main()
