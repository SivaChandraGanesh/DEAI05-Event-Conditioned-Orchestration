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
    OracleExpectedRun,
    OracleTraceResult,
    is_dataset_ready,
    oracle_compute_trigger_key,
    oracle_evaluate_all,
    oracle_evaluate_workload,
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


# ---------------------------------------------------------------------------
# Unit Tests for Oracle Workload-Level Evaluation & Trigger Keys
# ---------------------------------------------------------------------------

class TestOracleTriggerKey(unittest.TestCase):
    """Test oracle_compute_trigger_key independence and consistency."""

    def test_deterministic_hashing(self) -> None:
        k1 = oracle_compute_trigger_key("pipeline_a", ["ds1", "ds2"], {"ds1": "v1", "ds2": "v2"})
        k2 = oracle_compute_trigger_key("pipeline_a", ["ds2", "ds1"], {"ds1": "v1", "ds2": "v2"})
        self.assertEqual(k1, k2)
        self.assertEqual(len(k1), 64)  # sha256 hex string

    def test_version_change_changes_key(self) -> None:
        k1 = oracle_compute_trigger_key("p", ["d1"], {"d1": "v1"})
        k2 = oracle_compute_trigger_key("p", ["d1"], {"d1": "v2"})
        self.assertNotEqual(k1, k2)

    def test_dataset_name_changes_key(self) -> None:
        k1 = oracle_compute_trigger_key("p", ["d1"], {"d1": "v1"})
        k2 = oracle_compute_trigger_key("p", ["d2"], {"d2": "v1"})
        self.assertNotEqual(k1, k2)


class TestOracleWorkloadEvaluation(unittest.TestCase):
    """Test oracle_evaluate_workload across workload patterns."""

    def setUp(self) -> None:
        self.config = _make_config(("ds_a", "ds_b", "ds_c"), name="test_pipe")

    def test_in_order_workload_triggers_once(self) -> None:
        from src.baselines.polling_baseline import make_timed_event
        workload = [
            make_timed_event(1.0, "ds_a", "v1", sequence=1),
            make_timed_event(2.0, "ds_b", "v1", sequence=1),
            make_timed_event(3.0, "ds_c", "v1", sequence=1),
        ]
        res = oracle_evaluate_workload(self.config, workload)
        self.assertEqual(res.final_verdict, ORACLE_TRIGGERED)
        self.assertEqual(res.total_runs_expected, 1)
        self.assertEqual(res.final_missing_datasets, ())
        self.assertEqual(len(res.expected_runs), 1)
        self.assertEqual(res.expected_runs[0].trigger_index, 0)
        self.assertEqual(res.final_accepted_versions["ds_c"], "v1")

    def test_incomplete_workload_blocks(self) -> None:
        from src.baselines.polling_baseline import make_timed_event
        workload = [
            make_timed_event(1.0, "ds_a", "v1", sequence=1),
            make_timed_event(2.0, "ds_b", "v1", sequence=1),
        ]
        res = oracle_evaluate_workload(self.config, workload)
        self.assertEqual(res.final_verdict, ORACLE_BLOCKED)
        self.assertEqual(res.total_runs_expected, 0)
        self.assertEqual(res.final_missing_datasets, ("ds_c",))

    def test_duplicate_event_suppressed(self) -> None:
        from src.baselines.polling_baseline import make_timed_event
        workload = [
            make_timed_event(1.0, "ds_a", "v1", sequence=1),
            make_timed_event(2.0, "ds_b", "v1", sequence=1),
            make_timed_event(3.0, "ds_c", "v1", sequence=1),
            make_timed_event(4.0, "ds_a", "v1", sequence=1),  # Duplicate
        ]
        res = oracle_evaluate_workload(self.config, workload)
        self.assertEqual(res.final_verdict, ORACLE_TRIGGERED)
        self.assertEqual(res.total_runs_expected, 1)

    def test_out_of_order_workload_triggers_on_final(self) -> None:
        from src.baselines.polling_baseline import make_timed_event
        workload = [
            make_timed_event(1.0, "ds_c", "v1", sequence=1),
            make_timed_event(2.0, "ds_a", "v1", sequence=1),
            make_timed_event(3.0, "ds_b", "v1", sequence=1),
        ]
        res = oracle_evaluate_workload(self.config, workload)
        self.assertEqual(res.final_verdict, ORACLE_TRIGGERED)
        self.assertEqual(res.total_runs_expected, 1)
        self.assertEqual(len(res.expected_runs), 1)
        self.assertEqual(res.expected_runs[0].trigger_versions, {"ds_a": "v1", "ds_b": "v1", "ds_c": "v1"})

    def test_stale_event_rejected(self) -> None:
        from src.baselines.polling_baseline import make_timed_event
        workload = [
            make_timed_event(1.0, "ds_a", "v2", sequence=2),
            make_timed_event(2.0, "ds_a", "v1", sequence=1),  # Stale, sequence 1 < 2
            make_timed_event(3.0, "ds_b", "v1", sequence=1),
            make_timed_event(4.0, "ds_c", "v1", sequence=1),
        ]
        res = oracle_evaluate_workload(self.config, workload)
        self.assertEqual(res.final_verdict, ORACLE_TRIGGERED)
        self.assertEqual(res.total_runs_expected, 1)
        self.assertEqual(res.expected_runs[0].trigger_versions["ds_a"], "v2")
        self.assertEqual(res.final_accepted_versions["ds_a"], "v2")

    def test_replay_after_trigger_suppressed(self) -> None:
        from src.baselines.polling_baseline import make_timed_event
        workload = [
            make_timed_event(1.0, "ds_a", "v1", sequence=1),
            make_timed_event(2.0, "ds_b", "v1", sequence=1),
            make_timed_event(3.0, "ds_c", "v1", sequence=1),
            # Replay all 3
            make_timed_event(4.0, "ds_a", "v1", sequence=1),
            make_timed_event(5.0, "ds_b", "v1", sequence=1),
            make_timed_event(6.0, "ds_c", "v1", sequence=1),
        ]
        res = oracle_evaluate_workload(self.config, workload)
        self.assertEqual(res.final_verdict, ORACLE_TRIGGERED)
        self.assertEqual(res.total_runs_expected, 1)

    def test_mixed_sequence_contract_matches_expected_results(self) -> None:
        from src.baselines.polling_baseline import TimedEvent
        from src.models.dataset_event import DatasetEvent

        # ds_a starts sequenced (seq=2), then receives unsequenced v99 (must be rejected)
        # ds_b starts unsequenced (2025-01-15), transitions to seq=1, then receives unsequenced v99 (rejected)
        workload = [
            TimedEvent(1.0, DatasetEvent("ds_a", "v2", "2025-01-01T00:00:01+00:00", sequence=2)),
            TimedEvent(2.0, DatasetEvent("ds_a", "v99", "2025-01-01T00:00:02+00:00", sequence=None)),
            TimedEvent(3.0, DatasetEvent("ds_b", "2025-01-15", "2025-01-01T00:00:03+00:00", sequence=None)),
            TimedEvent(4.0, DatasetEvent("ds_b", "v1", "2025-01-01T00:00:04+00:00", sequence=1)),
            TimedEvent(5.0, DatasetEvent("ds_b", "v99", "2025-01-01T00:00:05+00:00", sequence=None)),
            TimedEvent(6.0, DatasetEvent("ds_c", "v1", "2025-01-01T00:00:06+00:00", sequence=1)),
        ]
        res = oracle_evaluate_workload(self.config, workload)
        self.assertEqual(res.final_verdict, ORACLE_TRIGGERED)
        self.assertEqual(res.total_runs_expected, 1)
        self.assertEqual(res.final_accepted_versions, {"ds_a": "v2", "ds_b": "v1", "ds_c": "v1"})


if __name__ == "__main__":
    unittest.main()
