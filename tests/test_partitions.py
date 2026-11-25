"""Comprehensive unit, storage, ordering, freshness, and recovery tests for partitions."""

from datetime import datetime, timedelta, timezone
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from src.adapters.event_simulator import make_event
from src.baselines.oracle import oracle_evaluate_all, oracle_evaluate_workload
from src.baselines.polling_baseline import (
    EventDrivenBaseline,
    PollingBaseline,
    compare_baselines,
)
from src.engine.condition_engine import PartitionMismatchError, evaluate_condition
from src.engine.config_loader import ConfigurationError, load_pipeline_config
from src.engine.freshness import FreshnessTimestampError
from src.engine.grammar import TruthValue, evaluate_config_rule
from src.engine.orchestrator import Orchestrator
from src.engine.run_registry import RunRegistry, build_trigger_key
from src.engine.storage import InMemoryStorage, JsonFileStorage
from src.models.dataset_event import DatasetEvent
from src.models.dataset_state import DatasetState, STATUS_MISSING, STATUS_READY
from src.models.logical_run import LogicalRun, RUN_STATUS_PENDING, RUN_STATUS_TRIGGERED
from src.models.pipeline_config import (
    PARTITION_MODE_SAME_PARTITION,
    PARTITION_MODE_UNPARTITIONED,
    PipelineConfig,
)
from src.models.pipeline_decision import VERDICT_BLOCKED, VERDICT_TRIGGERED
from src.models.process_result import (
    OUTCOME_BLOCKED,
    OUTCOME_DUPLICATE_EVENT,
    OUTCOME_STALE_EVENT,
    OUTCOME_TRIGGERED,
)


T0 = datetime(2026, 11, 25, 10, 0, 0, tzinfo=timezone.utc)
P1 = "2026-11-25"
P2 = "2026-11-26"


def _partitioned_config(
    datasets: tuple[str, ...] = ("ratings", "users"),
    freshness: dict[str, float] | None = None,
    condition_rule: str | None = None,
) -> PipelineConfig:
    return PipelineConfig(
        pipeline_name="movie_analytics_part",
        required_datasets=frozenset(datasets),
        condition_rule=condition_rule,
        freshness_windows_seconds=freshness,
        partition_mode=PARTITION_MODE_SAME_PARTITION,
    )


class TestModelsAndSerialization(unittest.TestCase):
    """Test DatasetEvent, DatasetState, LogicalRun, and PipelineConfig partition contracts."""

    def test_legacy_unpartitioned_event_and_serialization(self) -> None:
        ev_legacy = DatasetEvent("ratings", "v1", T0.isoformat())
        self.assertIsNone(ev_legacy.partition_key)
        st_legacy = DatasetState("ratings", STATUS_READY, "v1", T0.isoformat(), accepted_sequence=1)
        self.assertNotIn("partition_key", st_legacy.to_dict())
        run_legacy = LogicalRun("run1", "p", T0.isoformat(), {"ratings": "v1"})
        self.assertNotIn("partition_key", run_legacy.to_dict())

        # Deserialization of legacy dicts defaults partition_key to None
        st_restored = DatasetState.from_dict(st_legacy.to_dict())
        self.assertIsNone(st_restored.partition_key)
        run_restored = LogicalRun.from_dict(run_legacy.to_dict())
        self.assertIsNone(run_restored.partition_key)

    def test_partitioned_event_id_distinct_and_validation(self) -> None:
        ev1 = make_event("ratings", "v1", clock=lambda: T0.isoformat(), sequence=1, partition_key=P1)
        ev2 = make_event("ratings", "v1", clock=lambda: T0.isoformat(), sequence=1, partition_key=P2)
        ev0 = make_event("ratings", "v1", clock=lambda: T0.isoformat(), sequence=1)

        self.assertEqual(ev1.partition_key, P1)
        self.assertEqual(ev2.partition_key, P2)
        self.assertNotEqual(ev1.event_id, ev2.event_id)
        self.assertNotEqual(ev1.event_id, ev0.event_id)

        for bad_pk in ("", "   ", " 2026-11-25", "2026-11-25 ", "2026 11", "bad\npk", 123):
            with self.subTest(bad_pk=bad_pk):
                with self.assertRaises(ValueError):
                    DatasetEvent("ratings", "v1", T0.isoformat(), partition_key=bad_pk)  # type: ignore[arg-type]
                with self.assertRaises(ValueError):
                    DatasetState("ratings", STATUS_READY, partition_key=bad_pk)  # type: ignore[arg-type]

        st_part = DatasetState("ratings", STATUS_READY, "v1", T0.isoformat(), 1, "id1", partition_key=P1)
        self.assertEqual(DatasetState.from_dict(st_part.to_dict()), st_part)
        run_part = LogicalRun("r1", "p", T0.isoformat(), {"ratings": "v1"}, RUN_STATUS_PENDING, partition_key=P1)
        self.assertEqual(LogicalRun.from_dict(run_part.to_dict()), run_part)


class TestPartitionStateIsolationAndStorage(unittest.TestCase):
    """Verify partition state isolation across disk and memory backends."""

    def test_two_partitions_isolated_across_disk_and_memory_restarts(self) -> None:
        cfg = _partitioned_config()
        for mode in ("disk", "memory"):
            with self.subTest(mode=mode):
                with tempfile.TemporaryDirectory() as tmp:
                    storage = JsonFileStorage(Path(tmp)) if mode == "disk" else InMemoryStorage()
                    orch1 = Orchestrator(cfg, state_dir=Path(tmp), storage=storage)

                    orch1.process(make_event("ratings", "v1", sequence=1, partition_key=P1))
                    orch1.process(make_event("ratings", "v1", sequence=1, partition_key=P2))

                    # Both partitions exist independently with identical versions
                    snap = orch1.partition_states
                    self.assertEqual(snap[("ratings", P1)].version, "v1")
                    self.assertEqual(snap[("ratings", P2)].version, "v1")

                    # Mutating snapshot must not affect internal orchestrator state
                    snap[("ratings", P1)].version = "TAMPERED"
                    self.assertEqual(orch1.partition_states[("ratings", P1)].version, "v1")

                    # Partition scope helper fills missing dataset safely
                    p1_scope = orch1.get_partition_states(P1)
                    self.assertEqual(p1_scope["ratings"].status, STATUS_READY)
                    self.assertEqual(p1_scope["users"].status, STATUS_MISSING)
                    self.assertEqual(p1_scope["users"].partition_key, P1)

                    # Restart recovers persisted partition states accurately
                    orch2 = Orchestrator(cfg, state_dir=Path(tmp), storage=storage)
                    self.assertEqual(orch2.partition_states[("ratings", P1)].version, "v1")
                    self.assertEqual(orch2.partition_states[("ratings", P2)].version, "v1")

    def test_ambiguous_delimiter_partitions_never_collide(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            storage = JsonFileStorage(Path(tmp))
            cfg = _partitioned_config(datasets=("a:b", "a"))
            orch = Orchestrator(cfg, storage=storage)
            orch.process(make_event("a:b", "v1", sequence=1, partition_key="c"))
            orch.process(make_event("a", "v2", sequence=1, partition_key="b:c"))

            states = orch.partition_states
            self.assertEqual(states[("a:b", "c")].version, "v1")
            self.assertEqual(states[("a", "b:c")].version, "v2")

    def test_partition_mode_mismatch_rejected_before_mutation(self) -> None:
        storage_unpart = InMemoryStorage()
        orch_unpart = Orchestrator(
            PipelineConfig("unpart", frozenset(["ratings"]), PARTITION_MODE_UNPARTITIONED if False else "ALL"),
            storage=storage_unpart,
        )
        writes_before = storage_unpart.stats["state_writes"]
        with self.assertRaises(PartitionMismatchError):
            orch_unpart.process(make_event("ratings", "v1", sequence=1, partition_key=P1))
        self.assertEqual(storage_unpart.stats["state_writes"], writes_before)

        storage_part = InMemoryStorage()
        orch_part = Orchestrator(_partitioned_config(), storage=storage_part)
        writes_before2 = storage_part.stats["state_writes"]
        with self.assertRaises(PartitionMismatchError):
            orch_part.process(make_event("ratings", "v1", sequence=1))
        self.assertEqual(storage_part.stats["state_writes"], writes_before2)


class TestPartitionEventOrderingAndBackfill(unittest.TestCase):
    """Verify per-partition sequence tracking, stale rejection, and older backfill."""

    def test_independent_sequences_and_older_partition_backfill(self) -> None:
        cfg = _partitioned_config()
        orch = Orchestrator(cfg, storage=InMemoryStorage())

        # Newer partition P2 reaches seq=5
        orch.process(make_event("ratings", "v5", sequence=5, partition_key=P2))

        # Older partition P1 backfill at seq=1 must still be accepted (no lexicographic check)
        backfill = orch.process(make_event("ratings", "v1", sequence=1, partition_key=P1))
        self.assertEqual(backfill.outcome, OUTCOME_BLOCKED)
        self.assertEqual(orch.partition_states[("ratings", P1)].accepted_sequence, 1)
        self.assertEqual(orch.partition_states[("ratings", P2)].accepted_sequence, 5)

        # Lower sequence within P2 IS rejected as stale without affecting P1
        stale_p2 = orch.process(make_event("ratings", "v3", sequence=3, partition_key=P2))
        self.assertEqual(stale_p2.outcome, OUTCOME_STALE_EVENT)

        # Equal sequence conflicting version in P1 IS rejected as stale
        conflict_p1 = orch.process(make_event("ratings", "v1_alt", sequence=1, partition_key=P1))
        self.assertEqual(conflict_p1.outcome, OUTCOME_STALE_EVENT)

        # Mixed sequence policy is also isolated per partition
        orch.process(make_event("users", "2026-11-25-batch", sequence=None, partition_key=P1))
        unseq_in_p2 = orch.process(
            make_event("ratings", "unseq", sequence=None, partition_key=P2)
        )
        self.assertEqual(unseq_in_p2.outcome, OUTCOME_STALE_EVENT)
        dup_unseq_p1 = orch.process(
            make_event("users", "2026-11-25-batch", sequence=None, partition_key=P1)
        )
        self.assertEqual(dup_unseq_p1.outcome, OUTCOME_DUPLICATE_EVENT)


class TestSamePartitionEvaluationFreshnessAndRecovery(unittest.TestCase):
    """Verify same-partition ALL-only evaluation, freshness, run keys, and crash recovery."""

    def test_same_partition_required_and_distinct_run_keys(self) -> None:
        cfg = _partitioned_config()
        orch = Orchestrator(cfg, storage=InMemoryStorage())

        # ratings(P1) + users(P2) MUST remain BLOCKED (no cross-partition join)
        r1 = orch.process(make_event("ratings", "v1", sequence=1, partition_key=P1))
        r2 = orch.process(make_event("users", "v1", sequence=1, partition_key=P2))
        self.assertEqual(r1.outcome, OUTCOME_BLOCKED)
        self.assertEqual(r2.outcome, OUTCOME_BLOCKED)
        self.assertEqual(r2.decision.missing_datasets, ("ratings",))
        self.assertEqual(r2.decision.partition_key, P2)
        self.assertEqual(len(orch.run_registry.all_runs), 0)

        # Completing P1 triggers ONLY P1 with partition_key=P1
        r3 = orch.process(make_event("users", "v1", sequence=1, partition_key=P1))
        self.assertEqual(r3.outcome, OUTCOME_TRIGGERED)
        self.assertTrue(r3.run_was_new)
        self.assertEqual(r3.logical_run.partition_key, P1)

        # Completing P2 with IDENTICAL versions triggers distinct run for P2
        r4 = orch.process(make_event("ratings", "v1", sequence=1, partition_key=P2))
        self.assertEqual(r4.outcome, OUTCOME_TRIGGERED)
        self.assertTrue(r4.run_was_new)
        self.assertEqual(r4.logical_run.partition_key, P2)
        self.assertNotEqual(r3.logical_run.run_id, r4.logical_run.run_id)
        self.assertEqual(len(orch.run_registry.all_runs), 2)

        # Duplicate replay in P1 does not create a third run
        dup = orch.process(make_event("users", "v1", sequence=1, partition_key=P1))
        self.assertEqual(dup.outcome, OUTCOME_DUPLICATE_EVENT)
        self.assertEqual(len(orch.run_registry.all_runs), 2)

    def test_partition_specific_freshness_isolation(self) -> None:
        now = T0
        cfg = _partitioned_config(freshness={"ratings": 60, "users": 3600})
        orch = Orchestrator(cfg, storage=InMemoryStorage(), clock=lambda: now)

        # Partition P1 ratings arrives at T0 (will expire at T0+120s)
        orch.process(make_event("ratings", "v1", sequence=1, partition_key=P1, clock=lambda: T0.isoformat()))

        now = T0 + timedelta(seconds=120)
        # Partition P2 receives fresh ratings & users at T0+120s -> P2 TRIGGERS
        orch.process(make_event("ratings", "v1", sequence=1, partition_key=P2, clock=lambda: now.isoformat()))
        p2_res = orch.process(
            make_event("users", "v1", sequence=1, partition_key=P2, clock=lambda: now.isoformat())
        )
        self.assertEqual(p2_res.outcome, OUTCOME_TRIGGERED)
        self.assertEqual(p2_res.logical_run.partition_key, P2)

        # Meanwhile users arrives for P1 -> P1 BLOCKED because P1 ratings expired
        p1_res = orch.process(
            make_event("users", "v1", sequence=1, partition_key=P1, clock=lambda: now.isoformat())
        )
        self.assertEqual(p1_res.outcome, OUTCOME_BLOCKED)
        self.assertEqual(p1_res.decision.expired_datasets, ("ratings",))
        self.assertEqual(p1_res.decision.partition_key, P1)
        self.assertEqual(len(orch.run_registry.all_runs), 1)

    def test_partition_crash_recovery_pending_and_missing_and_expired(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            state_dir = Path(tmp)
            cfg = _partitioned_config(freshness={"ratings": 60, "users": 3600})
            now = T0
            orch1 = Orchestrator(cfg, state_dir=state_dir, clock=lambda: now)

            # Simulate crash during P1 dispatch leaving P1 PENDING
            orch1.process(make_event("ratings", "v1", sequence=1, partition_key=P1, clock=lambda: T0.isoformat()))
            with patch(
                "src.engine.orchestrator.trigger_pipeline",
                side_effect=RuntimeError("Airflow timeout"),
            ):
                with self.assertRaises(RuntimeError):
                    orch1.process(
                        make_event("users", "v1", sequence=1, partition_key=P1, clock=lambda: T0.isoformat())
                    )

            pending_id = orch1.run_registry.all_runs[0].run_id
            self.assertEqual(orch1.run_registry.all_runs[0].status, RUN_STATUS_PENDING)
            self.assertEqual(orch1.run_registry.all_runs[0].partition_key, P1)

            # Also write persisted READY state for P2 WITHOUT a run record
            storage = JsonFileStorage(state_dir)
            p_states = storage.load_partitioned_state(cfg.pipeline_name)
            p_states[("ratings", P2)] = DatasetState("ratings", STATUS_READY, "v1", T0.isoformat(), 1, partition_key=P2)
            p_states[("users", P2)] = DatasetState("users", STATUS_READY, "v1", T0.isoformat(), 1, partition_key=P2)
            storage.save_partitioned_state(cfg.pipeline_name, p_states)

            # Restart AFTER ratings expiration: P1 PENDING must recover; P2 EXPIRED must NOT create a run
            orch2 = Orchestrator(cfg, state_dir=state_dir, clock=lambda: T0 + timedelta(seconds=120))
            self.assertEqual(len(orch2.run_registry.all_runs), 1)
            self.assertEqual(orch2.run_registry.all_runs[0].run_id, pending_id)
            self.assertEqual(orch2.run_registry.all_runs[0].status, RUN_STATUS_TRIGGERED)
            self.assertEqual(orch2.run_registry.all_runs[0].partition_key, P1)

            # Restart WHILE fresh for a P3 missing run recovers P3 cleanly
            p_states2 = storage.load_partitioned_state(cfg.pipeline_name)
            p_states2[("ratings", "2026-11-27")] = DatasetState("ratings", STATUS_READY, "v1", T0.isoformat(), 1, partition_key="2026-11-27")
            p_states2[("users", "2026-11-27")] = DatasetState("users", STATUS_READY, "v1", T0.isoformat(), 1, partition_key="2026-11-27")
            storage.save_partitioned_state(cfg.pipeline_name, p_states2)

            orch3 = Orchestrator(cfg, state_dir=state_dir, clock=lambda: T0 + timedelta(seconds=30))
            recovered_p3 = [r for r in orch3.run_registry.all_runs if r.partition_key == "2026-11-27"]
            self.assertEqual(len(recovered_p3), 1)
            self.assertEqual(recovered_p3[0].status, RUN_STATUS_TRIGGERED)


class TestFuturePoisoningAndRuleEvaluatorAndBaselines(unittest.TestCase):
    """Test future-timestamp pre-mutation fix, partitioned K3 eval, config loader, and baseline guards."""

    def test_high_sequence_future_event_does_not_poison_accepted_sequence(self) -> None:
        now = T0
        storage = InMemoryStorage()
        cfg = _partitioned_config(freshness={"ratings": 60, "users": 3600})
        orch = Orchestrator(cfg, storage=storage, clock=lambda: now)

        # Valid event seq=1 for P1 arrives
        orch.process(make_event("ratings", "v1", sequence=1, partition_key=P1, clock=lambda: T0.isoformat()))
        writes_before = storage.stats["state_writes"]

        # Future event seq=999 arrives for P1 -> MUST fail pre-mutation without overwriting seq=1
        with self.assertRaises(FreshnessTimestampError):
            orch.process(
                make_event(
                    "ratings",
                    "v999",
                    sequence=999,
                    partition_key=P1,
                    clock=lambda: (T0 + timedelta(seconds=120)).isoformat(),
                )
            )
        self.assertEqual(storage.stats["state_writes"], writes_before)
        self.assertEqual(orch.partition_states[("ratings", P1)].accepted_sequence, 1)
        self.assertEqual(orch.partition_states[("ratings", P1)].version, "v1")

        # Subsequent legitimate event seq=2 at current time is still accepted and triggers!
        now = T0 + timedelta(seconds=10)
        orch.process(make_event("ratings", "v2", sequence=2, partition_key=P1, clock=lambda: now.isoformat()))
        res = orch.process(make_event("users", "v1", sequence=1, partition_key=P1, clock=lambda: now.isoformat()))
        self.assertEqual(res.outcome, OUTCOME_TRIGGERED)
        self.assertEqual(orch.partition_states[("ratings", P1)].accepted_sequence, 2)

    def test_standalone_rule_evaluator_with_selected_partition_only(self) -> None:
        cfg = _partitioned_config(condition_rule="ratings AND users")
        multi_partition_states = {
            ("ratings", P1): DatasetState("ratings", STATUS_READY, "v1", T0.isoformat(), 1, partition_key=P1),
            ("users", P2): DatasetState("users", STATUS_READY, "v1", T0.isoformat(), 1, partition_key=P2),
        }

        res_p1 = evaluate_config_rule(cfg, multi_partition_states, partition_key=P1)
        self.assertEqual(res_p1.truth_value, TruthValue.UNKNOWN)
        self.assertEqual(res_p1.true_datasets, ("ratings",))
        self.assertEqual(res_p1.missing_datasets, ("users",))
        self.assertEqual(res_p1.partition_key, P1)

        multi_partition_states[("users", P1)] = DatasetState("users", STATUS_READY, "v1", T0.isoformat(), 1, partition_key=P1)
        res_p1_ready = evaluate_config_rule(cfg, multi_partition_states, partition_key=P1)
        self.assertEqual(res_p1_ready.truth_value, TruthValue.TRUE)

        with self.assertRaises(PartitionMismatchError):
            evaluate_config_rule(cfg, multi_partition_states)

    def test_config_loader_and_baseline_oracle_partition_policies(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "part.json"
            p.write_text(
                json.dumps(
                    {
                        "pipeline_name": "part_pipe",
                        "required_datasets": ["ratings", "users"],
                        "trigger_condition": "ALL",
                        "partition_mode": "same_partition",
                    }
                ),
                encoding="utf-8",
            )
            cfg = load_pipeline_config(p)
            self.assertEqual(cfg.partition_mode, PARTITION_MODE_SAME_PARTITION)
            self.assertTrue(cfg.is_partitioned)

            bad_p = Path(tmp) / "bad_part.json"
            bad_p.write_text(
                json.dumps(
                    {
                        "pipeline_name": "part_pipe",
                        "required_datasets": ["ratings"],
                        "trigger_condition": "ALL",
                        "partition_mode": "CROSS_PARTITION",
                    }
                ),
                encoding="utf-8",
            )
            with self.assertRaises(ConfigurationError):
                load_pipeline_config(bad_p)

        cfg_part = _partitioned_config()
        with self.assertRaises(Exception):
            PollingBaseline(cfg_part, polling_interval=5.0)
        with self.assertRaises(Exception):
            EventDrivenBaseline(cfg_part, storage=InMemoryStorage())
        with self.assertRaises(Exception):
            compare_baselines(cfg_part, [], polling_interval=5.0, storage_mode="memory")
        with self.assertRaises(ValueError):
            oracle_evaluate_all(cfg_part, {})
        with self.assertRaises(ValueError):
            oracle_evaluate_workload(cfg_part, [])


if __name__ == "__main__":
    unittest.main()

