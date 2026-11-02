"""
Tests for the Independent Correctness Oracle (src/baselines/oracle.py).

Verifies:
1. Oracle standalone behavior (is_dataset_ready, missing datasets, non-READY states).
2. Direct comparison between the production condition engine
   (src/engine/condition_engine.py) and the independent oracle across
   deterministic combinations of dataset states.
"""

import itertools
import unittest
from typing import Dict, List, Optional

from src.baselines.oracle import (
    ORACLE_BLOCKED,
    ORACLE_TRIGGERED,
    OracleDecision,
    is_dataset_ready,
    oracle_evaluate_all,
)
from src.engine.condition_engine import evaluate_condition
from src.models.dataset_state import (
    DatasetState,
    STATUS_MISSING,
    STATUS_READY,
)
from src.models.pipeline_config import PipelineConfig
from src.models.pipeline_decision import VERDICT_BLOCKED, VERDICT_TRIGGERED


# ---------------------------------------------------------------------------
# Test Helpers
# ---------------------------------------------------------------------------

def _make_config(
    datasets: tuple = ("users", "watch_history", "ratings"),
    name: str = "movie_analytics",
) -> PipelineConfig:
    return PipelineConfig(
        pipeline_name=name,
        required_datasets=frozenset(datasets),
        trigger_condition="ALL",
    )


def _ready_state(name: str, version: str = "v1") -> DatasetState:
    return DatasetState(
        dataset_name=name,
        status=STATUS_READY,
        version=version,
        last_updated="2025-01-01T00:00:00+00:00",
    )


def _missing_state(name: str) -> DatasetState:
    return DatasetState(dataset_name=name, status=STATUS_MISSING)


# ---------------------------------------------------------------------------
# Unit Tests for Oracle Readiness Logic
# ---------------------------------------------------------------------------

class TestOracleReadinessCheck(unittest.TestCase):
    """Test is_dataset_ready() across various data types and edge cases."""

    def test_none_is_not_ready(self) -> None:
        self.assertFalse(is_dataset_ready(None))

    def test_dataset_state_ready(self) -> None:
        ds = DatasetState(dataset_name="d1", status=STATUS_READY)
        self.assertTrue(is_dataset_ready(ds))

    def test_dataset_state_missing(self) -> None:
        ds = DatasetState(dataset_name="d1", status=STATUS_MISSING)
        self.assertFalse(is_dataset_ready(ds))

    def test_string_ready_case_insensitive(self) -> None:
        self.assertTrue(is_dataset_ready("READY"))
        self.assertTrue(is_dataset_ready("ready"))
        self.assertTrue(is_dataset_ready(" Ready "))

    def test_string_non_ready(self) -> None:
        self.assertFalse(is_dataset_ready("MISSING"))
        self.assertFalse(is_dataset_ready("FAILED"))
        self.assertFalse(is_dataset_ready("PENDING"))
        self.assertFalse(is_dataset_ready(""))

    def test_dict_ready(self) -> None:
        self.assertTrue(is_dataset_ready({"status": "READY"}))
        self.assertTrue(is_dataset_ready({"status": "ready"}))

    def test_dict_non_ready(self) -> None:
        self.assertFalse(is_dataset_ready({"status": "MISSING"}))
        self.assertFalse(is_dataset_ready({"status": "FAILED"}))
        self.assertFalse(is_dataset_ready({}))

    def test_custom_object_with_is_ready_method(self) -> None:
        class ReadyObj:
            def is_ready(self) -> bool:
                return True

        class NotReadyObj:
            def is_ready(self) -> bool:
                return False

        self.assertTrue(is_dataset_ready(ReadyObj()))
        self.assertFalse(is_dataset_ready(NotReadyObj()))

    def test_custom_object_with_status_attr(self) -> None:
        class StatusObj:
            def __init__(self, status: str) -> None:
                self.status = status

        self.assertTrue(is_dataset_ready(StatusObj("READY")))
        self.assertFalse(is_dataset_ready(StatusObj("MISSING")))
        self.assertFalse(is_dataset_ready(StatusObj("PROCESSING")))


# ---------------------------------------------------------------------------
# Unit Tests for Oracle Evaluation
# ---------------------------------------------------------------------------

class TestOracleEvaluationStandalone(unittest.TestCase):
    """Test oracle_evaluate_all() independently from the engine."""

    def test_all_ready_triggers(self) -> None:
        required = ["users", "ratings"]
        states = {"users": "READY", "ratings": "READY"}
        decision = oracle_evaluate_all(required, states, pipeline_name="test_pipe")

        self.assertEqual(decision.verdict, ORACLE_TRIGGERED)
        self.assertTrue(decision.is_triggered())
        self.assertFalse(decision.is_blocked())
        self.assertEqual(decision.missing_datasets, ())
        self.assertEqual(decision.pipeline_name, "test_pipe")

    def test_one_missing_blocks(self) -> None:
        required = ["users", "ratings"]
        states = {"users": "READY", "ratings": "MISSING"}
        decision = oracle_evaluate_all(required, states, pipeline_name="test_pipe")

        self.assertEqual(decision.verdict, ORACLE_BLOCKED)
        self.assertFalse(decision.is_triggered())
        self.assertTrue(decision.is_blocked())
        self.assertEqual(decision.missing_datasets, ("ratings",))

    def test_dataset_absent_from_dict_is_treated_as_missing(self) -> None:
        required = ["users", "ratings"]
        states = {"users": "READY"}  # ratings absent
        decision = oracle_evaluate_all(required, states)

        self.assertEqual(decision.verdict, ORACLE_BLOCKED)
        self.assertEqual(decision.missing_datasets, ("ratings",))

    def test_multiple_missing_deterministically_sorted(self) -> None:
        required = ["zebra_ds", "alpha_ds", "beta_ds"]
        states = {"beta_ds": "READY"}  # alpha and zebra missing
        decision = oracle_evaluate_all(required, states)

        self.assertEqual(decision.verdict, ORACLE_BLOCKED)
        self.assertEqual(decision.missing_datasets, ("alpha_ds", "zebra_ds"))

    def test_extra_datasets_ignored_by_oracle(self) -> None:
        required = ["users"]
        states = {
            "users": "READY",
            "unrelated_a": "MISSING",
            "unrelated_b": "READY",
        }
        decision = oracle_evaluate_all(required, states)

        self.assertEqual(decision.verdict, ORACLE_TRIGGERED)
        self.assertEqual(decision.missing_datasets, ())

    def test_accepts_pipeline_config_object(self) -> None:
        config = _make_config(("users", "ratings"), name="my_app")
        states = {"users": _ready_state("users"), "ratings": _missing_state("ratings")}
        decision = oracle_evaluate_all(config, states)

        self.assertEqual(decision.verdict, ORACLE_BLOCKED)
        self.assertEqual(decision.pipeline_name, "my_app")
        self.assertEqual(decision.missing_datasets, ("ratings",))


# ---------------------------------------------------------------------------
# Oracle vs Production Evaluator Combinatorial Comparison
# ---------------------------------------------------------------------------

class TestOracleVsProductionEvaluator(unittest.TestCase):
    """
    Exhaustively compares the production evaluate_condition() with
    the independent oracle_evaluate_all() across deterministic state spaces.
    """

    def test_single_dataset_exhaustive(self) -> None:
        config = _make_config(("ds_only",), name="single_ds")
        # 3 possible states: READY, MISSING, absent from mapping
        scenarios = [
            ({"ds_only": _ready_state("ds_only")}, "READY"),
            ({"ds_only": _missing_state("ds_only")}, "MISSING"),
            ({}, "ABSENT"),
        ]

        for states, label in scenarios:
            with self.subTest(scenario=label):
                prod_decision = evaluate_condition(config, states)
                oracle_decision = oracle_evaluate_all(config, states)

                self.assertEqual(prod_decision.verdict, oracle_decision.verdict)
                self.assertEqual(
                    prod_decision.missing_datasets,
                    oracle_decision.missing_datasets,
                )
                self.assertEqual(
                    prod_decision.is_triggered(),
                    oracle_decision.is_triggered(),
                )
                self.assertEqual(
                    prod_decision.is_blocked(),
                    oracle_decision.is_blocked(),
                )
                self.assertEqual(
                    prod_decision.pipeline_name,
                    oracle_decision.pipeline_name,
                )

    def test_two_datasets_exhaustive_combinations(self) -> None:
        """3^2 = 9 combinations for 2 required datasets."""
        config = _make_config(("ds_a", "ds_b"), name="two_ds_pipe")
        state_options = ["READY", "MISSING", "ABSENT"]

        for opt_a, opt_b in itertools.product(state_options, repeat=2):
            states: Dict[str, DatasetState] = {}
            if opt_a == "READY":
                states["ds_a"] = _ready_state("ds_a")
            elif opt_a == "MISSING":
                states["ds_a"] = _missing_state("ds_a")

            if opt_b == "READY":
                states["ds_b"] = _ready_state("ds_b")
            elif opt_b == "MISSING":
                states["ds_b"] = _missing_state("ds_b")

            with self.subTest(ds_a=opt_a, ds_b=opt_b):
                prod = evaluate_condition(config, states)
                oracle = oracle_evaluate_all(config, states)

                self.assertEqual(prod.verdict, oracle.verdict)
                self.assertEqual(prod.missing_datasets, oracle.missing_datasets)
                self.assertEqual(prod.is_triggered(), oracle.is_triggered())
                self.assertEqual(prod.is_blocked(), oracle.is_blocked())

    def test_three_datasets_movie_analytics_exhaustive_combinations(self) -> None:
        """3^3 = 27 combinations for Movie Analytics ('users', 'watch_history', 'ratings')."""
        config = _make_config(("users", "watch_history", "ratings"), name="movie_analytics")
        datasets = ["users", "watch_history", "ratings"]
        state_options = ["READY", "MISSING", "ABSENT"]

        for combo in itertools.product(state_options, repeat=3):
            states: Dict[str, DatasetState] = {}
            for ds_name, opt in zip(datasets, combo):
                if opt == "READY":
                    states[ds_name] = _ready_state(ds_name)
                elif opt == "MISSING":
                    states[ds_name] = _missing_state(ds_name)
                # ABSENT means key is not added

            with self.subTest(combo=combo):
                prod = evaluate_condition(config, states)
                oracle = oracle_evaluate_all(config, states)

                self.assertEqual(prod.verdict, oracle.verdict)
                self.assertEqual(prod.missing_datasets, oracle.missing_datasets)
                self.assertEqual(prod.is_triggered(), oracle.is_triggered())
                self.assertEqual(prod.is_blocked(), oracle.is_blocked())
                self.assertEqual(prod.pipeline_name, oracle.pipeline_name)

    def test_extra_unconfigured_datasets_with_combinations(self) -> None:
        """Verify that extra unconfigured datasets do not alter agreement."""
        config = _make_config(("a", "b"), name="pipe_extra")
        states = {
            "a": _ready_state("a"),
            "b": _missing_state("b"),
            "extra_ready": _ready_state("extra_ready"),
            "extra_missing": _missing_state("extra_missing"),
        }
        prod = evaluate_condition(config, states)
        oracle = oracle_evaluate_all(config, states)

        self.assertEqual(prod.verdict, VERDICT_BLOCKED)
        self.assertEqual(prod.verdict, oracle.verdict)
        self.assertEqual(prod.missing_datasets, ("b",))
        self.assertEqual(prod.missing_datasets, oracle.missing_datasets)


if __name__ == "__main__":
    unittest.main()
