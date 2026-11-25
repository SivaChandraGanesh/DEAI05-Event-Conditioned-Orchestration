"""Integration tests for ALL-equivalent condition_rule runtime execution (Task 8)."""

from datetime import datetime, timedelta, timezone
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from src.adapters.event_simulator import make_event
from src.baselines.oracle import oracle_evaluate_all
from src.baselines.polling_baseline import PollingBaseline
from src.engine.condition_engine import PartitionMismatchError, UnsupportedConditionError, evaluate_condition
from src.engine.config_loader import ConfigurationError, load_pipeline_config
from src.engine.grammar import TruthValue, evaluate_config_rule
from src.engine.orchestrator import Orchestrator
from src.engine.storage import InMemoryStorage, JsonFileStorage
from src.models.dataset_state import DatasetState, STATUS_MISSING, STATUS_READY
from src.models.logical_run import RUN_STATUS_PENDING, RUN_STATUS_TRIGGERED
from src.models.pipeline_config import PARTITION_MODE_SAME_PARTITION, PipelineConfig
from src.models.pipeline_decision import VERDICT_BLOCKED, VERDICT_TRIGGERED
from src.models.process_result import OUTCOME_BLOCKED, OUTCOME_DUPLICATE_EVENT, OUTCOME_TRIGGERED


T0 = datetime(2026, 11, 25, 14, 0, 0, tzinfo=timezone.utc)


class TestSupportedAllEquivalentRuleExecution(unittest.TestCase):
    """Verify explicit ALL(), single-dataset, and AND rule execution through Orchestrator."""

    def test_explicit_all_single_dataset_and_conjunction_rules_execute(self) -> None:
        # 1. Explicit ALL(ratings, users, watch_history)
        cfg_all = PipelineConfig(
            pipeline_name="movie_all_rule",
            required_datasets=frozenset(["ratings", "users", "watch_history"]),
            condition_rule="ALL(ratings, users, watch_history)",
        )
        # 2. Single dataset rule
        cfg_single = PipelineConfig(
            pipeline_name="single_rule",
            required_datasets=frozenset(["ratings"]),
            condition_rule="ratings",
        )
        # 3. AND conjunction normalized cleanly to ALL semantics
        cfg_and = PipelineConfig(
            pipeline_name="movie_and_rule",
            required_datasets=frozenset(["ratings", "users", "watch_history"]),
            condition_rule="(ratings AND users) AND watch_history",
        )

        for cfg in (cfg_all, cfg_and):
            with self.subTest(pipeline=cfg.pipeline_name):
                for mode in ("memory", "disk"):
                    with tempfile.TemporaryDirectory() as tmp:
                        storage = InMemoryStorage() if mode == "memory" else JsonFileStorage(Path(tmp))
                        orch = Orchestrator(cfg, state_dir=Path(tmp), storage=storage)
                        r1 = orch.process(make_event("ratings", "v1", sequence=1))
                        self.assertEqual(r1.outcome, OUTCOME_BLOCKED)
                        self.assertEqual(set(r1.decision.missing_datasets), {"users", "watch_history"})

                        r2 = orch.process(make_event("users", "v1", sequence=1))
                        self.assertEqual(r2.outcome, OUTCOME_BLOCKED)
                        self.assertEqual(r2.decision.missing_datasets, ("watch_history",))

                        r3 = orch.process(make_event("watch_history", "v1", sequence=1))
                        self.assertEqual(r3.outcome, OUTCOME_TRIGGERED)
                        self.assertTrue(r3.run_was_new)

        orch_single = Orchestrator(cfg_single, storage=InMemoryStorage())
        res = orch_single.process(make_event("ratings", "v1", sequence=1))
        self.assertEqual(res.outcome, OUTCOME_TRIGGERED)
        self.assertTrue(res.run_was_new)

    def test_runtime_evaluation_actually_invokes_parsed_ast_evaluator(self) -> None:
        cfg = PipelineConfig(
            pipeline_name="movie_ast_spy",
            required_datasets=frozenset(["ratings", "users"]),
            condition_rule="ratings AND users",
        )
        with patch(
            "src.engine.grammar.evaluator.evaluate_rule",
            wraps=__import__("src.engine.grammar.evaluator", fromlist=["evaluate_rule"]).evaluate_rule,
        ) as spy_eval:
            orch = Orchestrator(cfg, storage=InMemoryStorage())
            orch.process(make_event("ratings", "v1", sequence=1))
            orch.process(make_event("users", "v1", sequence=1))
            self.assertGreaterEqual(spy_eval.call_count, 2)


class TestUnsupportedRuleGuardsAndValidation(unittest.TestCase):
    """Verify unsupported constructs fail pre-mutation while standalone eval stays active."""

    def test_unsupported_constructs_rejected_without_storage_writes_or_dispatch(self) -> None:
        unsupported_rules = [
            "ANY(ratings, users, watch_history)",
            "AT_LEAST(2, ratings, users, watch_history)",
            "ratings OR users OR watch_history",
            "ratings AND users AND NOT watch_history",
            "ALL(ratings, users)",
            "ratings AND users",
            "ratings AND users AND watch_history AND ratings",
            "ALL(ratings, users) AND watch_history",
        ]
        for rule in unsupported_rules:
            with self.subTest(rule=rule):
                cfg = PipelineConfig(
                    pipeline_name="guarded",
                    required_datasets=frozenset(["ratings", "users", "watch_history"]),
                    condition_rule=rule,
                )
                storage = InMemoryStorage()
                with patch("src.engine.orchestrator.trigger_pipeline") as mock_trigger:
                    with self.assertRaises(UnsupportedConditionError):
                        Orchestrator(cfg, storage=storage)
                mock_trigger.assert_not_called()
                self.assertEqual(storage.stats["total_writes"], 0)
                with self.assertRaises(UnsupportedConditionError):
                    evaluate_condition(cfg, {})

        # Standalone evaluator must still execute ANY / OR / NOT / AT_LEAST cleanly
        res = evaluate_config_rule(
            PipelineConfig(
                pipeline_name="standalone_any",
                required_datasets=frozenset(["ratings", "users", "watch_history"]),
                condition_rule="ANY(ratings, users, watch_history)",
            ),
            {"ratings": DatasetState("ratings", STATUS_READY, "v1")},
        )
        self.assertEqual(res.truth_value, TruthValue.TRUE)

    def test_config_validation_failures(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            bad_unknown = Path(tmp) / "unknown.json"
            bad_unknown.write_text(
                json.dumps(
                    {
                        "pipeline_name": "p",
                        "required_datasets": ["ratings"],
                        "condition_rule": "ratings AND ghost",
                    }
                ),
                encoding="utf-8",
            )
            with self.assertRaises(ConfigurationError):
                load_pipeline_config(bad_unknown)

            bad_syntax = Path(tmp) / "syntax.json"
            bad_syntax.write_text(
                json.dumps(
                    {
                        "pipeline_name": "p",
                        "required_datasets": ["ratings"],
                        "condition_rule": "ratings AND",
                    }
                ),
                encoding="utf-8",
            )
            with self.assertRaises(ConfigurationError):
                load_pipeline_config(bad_syntax)


class TestRuleRuntimeFreshnessPartitionsAndRecovery(unittest.TestCase):
    """Test freshness, partitions, legacy ALL run-identity equivalence, and recovery."""

    def test_freshness_windows_with_explicit_and_rule(self) -> None:
        now = T0
        cfg = PipelineConfig(
            pipeline_name="fresh_rule",
            required_datasets=frozenset(["ratings", "users"]),
            condition_rule="ratings AND users",
            freshness_windows_seconds={"ratings": 60, "users": 3600},
        )
        orch = Orchestrator(cfg, storage=InMemoryStorage(), clock=lambda: now)
        orch.process(make_event("ratings", "v1", sequence=1, clock=lambda: T0.isoformat()))

        now = T0 + timedelta(seconds=120)
        res_exp = orch.process(make_event("users", "v1", sequence=1, clock=lambda: now.isoformat()))
        self.assertEqual(res_exp.outcome, OUTCOME_BLOCKED)
        self.assertEqual(res_exp.decision.expired_datasets, ("ratings",))
        self.assertEqual(len(orch.run_registry.all_runs), 0)

        res_ok = orch.process(make_event("ratings", "v2", sequence=2, clock=lambda: now.isoformat()))
        self.assertEqual(res_ok.outcome, OUTCOME_TRIGGERED)
        self.assertEqual(len(orch.run_registry.all_runs), 1)

    def test_same_partition_rule_execution_isolation(self) -> None:
        cfg = PipelineConfig(
            pipeline_name="part_rule",
            required_datasets=frozenset(["ratings", "users"]),
            condition_rule="ratings AND users",
            partition_mode=PARTITION_MODE_SAME_PARTITION,
        )
        orch = Orchestrator(cfg, storage=InMemoryStorage())

        r1 = orch.process(make_event("ratings", "v1", sequence=1, partition_key="2026-11-25"))
        r2 = orch.process(make_event("users", "v1", sequence=1, partition_key="2026-11-26"))
        self.assertEqual(r1.outcome, OUTCOME_BLOCKED)
        self.assertEqual(r2.outcome, OUTCOME_BLOCKED)

        r3 = orch.process(make_event("users", "v1", sequence=1, partition_key="2026-11-25"))
        r4 = orch.process(make_event("ratings", "v1", sequence=1, partition_key="2026-11-26"))
        self.assertEqual(r3.outcome, OUTCOME_TRIGGERED)
        self.assertEqual(r4.outcome, OUTCOME_TRIGGERED)
        self.assertNotEqual(r3.logical_run.run_id, r4.logical_run.run_id)
        self.assertEqual(r3.logical_run.partition_key, "2026-11-25")
        self.assertEqual(r4.logical_run.partition_key, "2026-11-26")

    def test_legacy_all_to_explicit_rule_migration_preserves_run_identity_and_recovery(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            state_dir = Path(tmp)
            cfg_legacy = PipelineConfig(
                pipeline_name="movie_analytics",
                required_datasets=frozenset(["ratings", "users"]),
                trigger_condition="ALL",
            )
            cfg_explicit_all = PipelineConfig(
                pipeline_name="movie_analytics",
                required_datasets=frozenset(["ratings", "users"]),
                condition_rule="ALL(ratings, users)",
            )
            cfg_explicit_and = PipelineConfig(
                pipeline_name="movie_analytics",
                required_datasets=frozenset(["ratings", "users"]),
                condition_rule="ratings AND users",
            )

            orch1 = Orchestrator(cfg_legacy, state_dir=state_dir)
            orch1.process(make_event("ratings", "v1", sequence=1))
            r_trig = orch1.process(make_event("users", "v1", sequence=1))
            original_run_id = r_trig.logical_run.run_id

            # Reopen persisted state with equivalent explicit ALL and AND rules -> no re-dispatch
            with patch("src.engine.orchestrator.trigger_pipeline") as mock_trigger:
                orch2 = Orchestrator(cfg_explicit_all, state_dir=state_dir)
                orch3 = Orchestrator(cfg_explicit_and, state_dir=state_dir)
            mock_trigger.assert_not_called()
            self.assertEqual(len(orch3.run_registry.all_runs), 1)
            self.assertEqual(orch3.run_registry.all_runs[0].run_id, original_run_id)

            # Duplicate event still idempotent
            dup = orch3.process(make_event("ratings", "v1", sequence=1))
            self.assertEqual(dup.outcome, OUTCOME_DUPLICATE_EVENT)

        # Missing eligible run & PENDING run recovery under explicit rule + freshness
        with tempfile.TemporaryDirectory() as tmp2:
            state_dir2 = Path(tmp2)
            cfg_rule = PipelineConfig(
                pipeline_name="recover_rule",
                required_datasets=frozenset(["ratings", "users"]),
                condition_rule="ratings AND users",
                freshness_windows_seconds={"ratings": 60, "users": 3600},
            )
            storage = JsonFileStorage(state_dir2)
            storage.save_state(
                cfg_rule.pipeline_name,
                {
                    "ratings": DatasetState("ratings", STATUS_READY, "v1", T0.isoformat(), 1),
                    "users": DatasetState("users", STATUS_READY, "v1", T0.isoformat(), 1),
                },
            )

            # Expired snapshot creates NO run on startup
            orch_exp = Orchestrator(cfg_rule, state_dir=state_dir2, clock=lambda: T0 + timedelta(seconds=120))
            self.assertEqual(len(orch_exp.run_registry.all_runs), 0)

            # Fresh snapshot recovers missing run cleanly on startup
            orch_fresh = Orchestrator(cfg_rule, state_dir=state_dir2, clock=lambda: T0 + timedelta(seconds=30))
            self.assertEqual(len(orch_fresh.run_registry.all_runs), 1)
            self.assertEqual(orch_fresh.run_registry.all_runs[0].status, RUN_STATUS_TRIGGERED)

    def test_pending_run_recovers_with_original_run_id_under_explicit_rule(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            state_dir = Path(tmp)
            cfg = PipelineConfig(
                pipeline_name="pending_rule",
                required_datasets=frozenset(["ratings", "users"]),
                condition_rule="ALL(ratings, users)",
            )
            orch1 = Orchestrator(cfg, state_dir=state_dir)
            orch1.process(make_event("ratings", "v1", sequence=1))
            with patch(
                "src.engine.orchestrator.trigger_pipeline",
                side_effect=RuntimeError("Transient adapter failure"),
            ):
                with self.assertRaises(RuntimeError):
                    orch1.process(make_event("users", "v1", sequence=1))

            pending_id = orch1.run_registry.all_runs[0].run_id
            self.assertEqual(orch1.run_registry.all_runs[0].status, RUN_STATUS_PENDING)

            orch2 = Orchestrator(cfg, state_dir=state_dir)
            self.assertEqual(len(orch2.run_registry.all_runs), 1)
            self.assertEqual(orch2.run_registry.all_runs[0].run_id, pending_id)
            self.assertEqual(orch2.run_registry.all_runs[0].status, RUN_STATUS_TRIGGERED)

    def test_polling_baseline_and_oracle_still_reject_explicit_condition_rule(self) -> None:
        cfg = PipelineConfig(
            pipeline_name="p",
            required_datasets=frozenset(["ratings", "users"]),
            condition_rule="ratings AND users",
        )
        with self.assertRaises(UnsupportedConditionError):
            PollingBaseline(cfg, polling_interval=5.0)
        with self.assertRaises(ValueError):
            oracle_evaluate_all(cfg, {})


if __name__ == "__main__":
    unittest.main()

