"""Reproducible ALL-vs-ANY dependency evaluation tests tied to Airflow Issue #34534.

Strictly separates:
  1. DEAI-05 standalone rule evaluation (``ALL`` vs ``ANY`` vs ``AT_LEAST`` vs
     Strong Kleene three-valued missing/expired/failed differentiation).
  2. Current Apache Airflow ``2.10.5`` runtime dataset expressions (``DatasetAll``
     with ``&`` vs ``DatasetAny`` with ``|``, introduced by PR #37101 in Airflow 2.9.0).

Note: Historical Airflow ``2.4–2.8`` (which lacked ``|`` / ``DatasetAny`` at scheduling
time and motivated issue #34534) is documented by primary-source evidence and manual
reproduction protocol in ``reports/source_to_claim_map.md`` rather than downgraded or
conflated with the in-process simulator.
"""

from __future__ import annotations

import json
import os
import subprocess
import unittest

from src.adapters.event_simulator import make_event
from src.engine.condition_engine import UnsupportedConditionError
from src.engine.grammar.evaluator import TruthValue, evaluate_config_rule
from src.engine.orchestrator import Orchestrator
from src.engine.storage import InMemoryStorage
from src.models.dataset_state import DatasetState, STATUS_MISSING, STATUS_READY
from src.models.pipeline_config import PipelineConfig


def _airflow_container_running() -> bool:
    try:
        proc = subprocess.run(
            ["docker", "inspect", "-f", "{{.State.Running}}", "airflow-airflow-webserver-1"],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
        return proc.returncode == 0 and proc.stdout.strip().lower() == "true"
    except (OSError, subprocess.SubprocessError):
        return False


class TestSourceIssueAllVsAnyDistinction(unittest.TestCase):
    """Demonstrates DEAI-05 ALL vs ANY vs AT_LEAST evaluation and runtime guardrails."""

    def test_single_ready_dataset_blocks_under_all_but_satisfies_under_any(self) -> None:
        required = frozenset(["ratings", "users"])
        cfg_all = PipelineConfig(
            pipeline_name="repro_all",
            required_datasets=required,
            condition_rule="ALL(ratings, users)",
        )
        cfg_any = PipelineConfig(
            pipeline_name="repro_any",
            required_datasets=required,
            condition_rule="ANY(ratings, users)",
        )
        partial_states = {
            "ratings": DatasetState(
                dataset_name="ratings",
                status=STATUS_READY,
                version="v1",
                last_updated="2026-11-26T12:00:00+00:00",
            ),
            "users": DatasetState(dataset_name="users", status=STATUS_MISSING),
        }

        res_all = evaluate_config_rule(cfg_all, partial_states)
        res_any = evaluate_config_rule(cfg_any, partial_states)

        self.assertEqual(res_all.truth_value, TruthValue.UNKNOWN)
        self.assertFalse(res_all.is_satisfied())
        self.assertEqual(res_all.missing_datasets, ("users",))

        self.assertEqual(res_any.truth_value, TruthValue.TRUE)
        self.assertTrue(res_any.is_satisfied())

        # Standalone quorum (not natively available in Airflow 2.10.5 DatasetAll/DatasetAny)
        cfg_quorum = PipelineConfig(
            pipeline_name="repro_quorum",
            required_datasets=frozenset(["ratings", "users", "watch_history"]),
            condition_rule="AT_LEAST(2, ratings, users, watch_history)",
        )
        q_states_two = {
            **partial_states,
            "watch_history": DatasetState(
                dataset_name="watch_history",
                status=STATUS_READY,
                version="v1",
                last_updated="2026-11-26T12:00:00+00:00",
            ),
        }
        res_quorum = evaluate_config_rule(cfg_quorum, q_states_two)
        self.assertEqual(res_quorum.truth_value, TruthValue.TRUE)

    def test_cp1_orchestrator_supports_all_equivalent_and_defers_any_to_cp2(self) -> None:
        cfg_all = PipelineConfig(
            pipeline_name="repro_runtime_all",
            required_datasets=frozenset(["ratings", "users"]),
            condition_rule="ALL(ratings, users)",
        )
        orch = Orchestrator(cfg_all, storage=InMemoryStorage())
        r1 = orch.process(make_event("ratings", "v1", sequence=1))
        self.assertTrue(r1.is_blocked())

        cfg_any = PipelineConfig(
            pipeline_name="repro_runtime_any",
            required_datasets=frozenset(["ratings", "users"]),
            condition_rule="ANY(ratings, users)",
        )
        with self.assertRaises(UnsupportedConditionError):
            Orchestrator(cfg_any, storage=InMemoryStorage())


@unittest.skipUnless(
    _airflow_container_running() and bool(os.environ.get("DEAI05_AIRFLOW_URL")),
    "Live Airflow 2.10.5 container verification requires running stack and configured env.",
)
class TestLiveAirflow2105DatasetExpressions(unittest.TestCase):
    """Confirms modern Airflow 2.10.5 (post-PR #37101) supports BOTH DatasetAll (&) and DatasetAny (|)."""

    def test_airflow_2105_dataset_all_vs_dataset_any(self) -> None:
        script = (
            "import json, airflow; "
            "from airflow.datasets import Dataset, DatasetAll, DatasetAny; "
            "a, b, c = Dataset('deai05://ratings'), Dataset('deai05://users'), Dataset('deai05://watch_history'); "
            "one = {a.uri: True, b.uri: False}; "
            "both = {a.uri: True, b.uri: True}; "
            "out = {"
            "'version': airflow.__version__, "
            "'and_class': type(a & b).__name__, "
            "'or_class': type(a | b).__name__, "
            "'nested_class': type((a | b) & c).__name__, "
            "'one_ready_all': (a & b).evaluate(one), "
            "'one_ready_any': (a | b).evaluate(one), "
            "'both_ready_all': (a & b).evaluate(both), "
            "'both_ready_any': (a | b).evaluate(both)"
            "}; "
            "print(json.dumps(out))"
        )
        proc = subprocess.run(
            ["docker", "exec", "airflow-airflow-webserver-1", "python", "-c", script],
            capture_output=True,
            text=True,
            timeout=20,
            check=True,
        )
        data = json.loads(proc.stdout.strip().splitlines()[-1])
        self.assertEqual(data["version"], "2.10.5")
        self.assertEqual(data["and_class"], "DatasetAll")
        self.assertEqual(data["or_class"], "DatasetAny")
        self.assertEqual(data["nested_class"], "DatasetAll")
        self.assertFalse(data["one_ready_all"])
        self.assertTrue(data["one_ready_any"])
        self.assertTrue(data["both_ready_all"])
        self.assertTrue(data["both_ready_any"])


if __name__ == "__main__":
    unittest.main()

