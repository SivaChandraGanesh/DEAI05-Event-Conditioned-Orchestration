"""Focused unit, orchestration, recovery, and K3 tests for freshness windows & event time."""

from datetime import datetime, timedelta, timezone
import json
import math
import tempfile
import unittest
from pathlib import Path

from src.adapters.event_simulator import make_event
from src.baselines.oracle import oracle_evaluate_all, oracle_evaluate_workload
from src.baselines.polling_baseline import (
    EventDrivenBaseline,
    PollingBaseline,
    compare_baselines,
)
from src.engine.condition_engine import UnsupportedConditionError, evaluate_condition
from src.engine.config_loader import ConfigurationError, load_pipeline_config
from src.engine.freshness import (
    FreshnessStatus,
    FreshnessTimestampError,
    evaluate_dataset_freshness,
    parse_utc_timestamp,
    resolve_evaluation_time,
)
from src.engine.grammar import TruthValue, evaluate_config_rule
from src.engine.orchestrator import Orchestrator
from src.engine.run_registry import RunRegistry, build_trigger_key
from src.engine.storage import InMemoryStorage, JsonFileStorage
from src.models.dataset_event import DatasetEvent
from src.models.dataset_state import DatasetState, STATUS_MISSING, STATUS_READY
from src.models.logical_run import RUN_STATUS_PENDING, RUN_STATUS_TRIGGERED
from src.models.pipeline_config import PipelineConfig
from src.models.pipeline_decision import VERDICT_BLOCKED, VERDICT_TRIGGERED
from src.models.process_result import (
    OUTCOME_BLOCKED,
    OUTCOME_DUPLICATE_EVENT,
    OUTCOME_STALE_EVENT,
    OUTCOME_TRIGGERED,
)


T0 = datetime(2026, 1, 10, 12, 0, 0, tzinfo=timezone.utc)


def _freshness_config(
    windows: dict[str, float] | None = None,
    datasets: tuple[str, ...] = ("ratings", "users"),
    condition_rule: str | None = None,
) -> PipelineConfig:
    return PipelineConfig(
        pipeline_name="movie_analytics",
        required_datasets=frozenset(datasets),
        condition_rule=condition_rule,
        freshness_windows_seconds=windows,
    )


class TestTimestampValidationAndUtcNormalization(unittest.TestCase):
    """Verify strict timezone-aware ISO parsing and UTC normalization."""

    def test_valid_utc_and_offset_timestamps_normalize_to_utc(self) -> None:
        dt_plus = parse_utc_timestamp("2026-01-10T12:00:00+00:00")
        dt_z = parse_utc_timestamp("2026-01-10T12:00:00Z")
        dt_ist = parse_utc_timestamp("2026-01-10T17:30:00+05:30")
        dt_est = parse_utc_timestamp("2026-01-10T07:00:00-05:00")

        for parsed in (dt_plus, dt_z, dt_ist, dt_est):
            self.assertEqual(parsed.tzinfo, timezone.utc)
            self.assertEqual(parsed, T0)

    def test_rejects_malformed_and_timezone_naive_timestamps(self) -> None:
        bad_inputs = [
            "",
            "   ",
            "not-a-timestamp",
            "2026-13-45T00:00:00+00:00",
            "2026-01-10",
            "2026-01-10T12:00:00",
        ]
        for bad in bad_inputs:
            with self.subTest(raw=bad):
                with self.assertRaises(FreshnessTimestampError):
                    parse_utc_timestamp(bad)

        with self.assertRaises(FreshnessTimestampError):
            resolve_evaluation_time(datetime(2026, 1, 10, 12, 0, 0))

    def test_deterministic_clock_resolution(self) -> None:
        ist_dt = datetime(
            2026, 1, 10, 17, 30, 0, tzinfo=timezone(timedelta(hours=5, minutes=30))
        )
        resolved = resolve_evaluation_time(lambda: ist_dt)
        self.assertEqual(resolved, T0)
        self.assertEqual(resolved.tzinfo, timezone.utc)


class TestFreshnessBoundariesAndConfig(unittest.TestCase):
    """Verify exact inclusive window boundaries, missing vs expired, and config validation."""

    def test_inclusive_boundary_and_future_handling(self) -> None:
        state = DatasetState("ratings", STATUS_READY, version="v1", last_updated=T0.isoformat())

        fresh = evaluate_dataset_freshness("ratings", state, 3600, T0 + timedelta(seconds=100))
        self.assertTrue(fresh.is_fresh)
        self.assertEqual(fresh.status, FreshnessStatus.FRESH)
        self.assertEqual(fresh.age_seconds, 100.0)

        at_limit = evaluate_dataset_freshness("ratings", state, 3600, T0 + timedelta(seconds=3600))
        self.assertTrue(at_limit.is_fresh)
        self.assertEqual(at_limit.status, FreshnessStatus.FRESH)
        self.assertEqual(at_limit.age_seconds, 3600.0)

        beyond_limit = evaluate_dataset_freshness(
            "ratings", state, 3600, T0 + timedelta(seconds=3600.001)
        )
        self.assertFalse(beyond_limit.is_fresh)
        self.assertEqual(beyond_limit.status, FreshnessStatus.EXPIRED)
        self.assertGreater(beyond_limit.age_seconds, 3600.0)

        future = evaluate_dataset_freshness("ratings", state, 3600, T0 - timedelta(seconds=10))
        self.assertFalse(future.is_fresh)
        self.assertEqual(future.status, FreshnessStatus.FUTURE)
        self.assertEqual(future.age_seconds, -10.0)

    def test_missing_versus_expired_and_per_dataset_windows(self) -> None:
        cfg = _freshness_config({"ratings": 60, "users": 3600})
        eval_dt = T0 + timedelta(seconds=120)
        states = {
            "ratings": DatasetState("ratings", STATUS_READY, version="v1", last_updated=T0.isoformat()),
            "users": DatasetState("users", STATUS_READY, version="v1", last_updated=T0.isoformat()),
        }
        decision = evaluate_condition(cfg, states, evaluation_time=eval_dt)
        self.assertEqual(decision.verdict, VERDICT_BLOCKED)
        self.assertEqual(decision.expired_datasets, ("ratings",))
        self.assertEqual(decision.missing_datasets, ())
        self.assertEqual(decision.evaluation_time, eval_dt.isoformat())

        # Also distinguish MISSING vs EXPIRED simultaneously
        cfg2 = _freshness_config({"ratings": 60, "users": 3600}, datasets=("ratings", "users", "watch_history"))
        states2 = {
            "ratings": DatasetState("ratings", STATUS_READY, version="v1", last_updated=T0.isoformat()),
            "users": DatasetState("users", STATUS_READY, version="v1", last_updated=T0.isoformat()),
            "watch_history": DatasetState("watch_history", STATUS_MISSING),
        }
        decision2 = evaluate_condition(cfg2, states2, evaluation_time=eval_dt)
        self.assertEqual(decision2.verdict, VERDICT_BLOCKED)
        self.assertEqual(decision2.expired_datasets, ("ratings",))
        self.assertEqual(decision2.missing_datasets, ("watch_history",))

    def test_freshness_config_validation_immutability_and_json_loader(self) -> None:
        source_map = {"ratings": 60}
        cfg = _freshness_config(source_map)
        source_map["ratings"] = 1  # External mutation must not affect frozen config
        self.assertEqual(cfg.get_freshness_window("ratings"), 60.0)
        self.assertIsNone(cfg.get_freshness_window("users"))
        # Hashable despite internal MappingProxyType
        self.assertIn(cfg, {cfg})
        with self.assertRaises(TypeError):
            cfg.freshness_windows_seconds["ratings"] = 999  # type: ignore[index]

        invalid_durations = [True, False, 0, -5, math.nan, math.inf, -math.inf, "60", None]
        for bad_val in invalid_durations:
            with self.subTest(bad_duration=bad_val):
                with self.assertRaises(ValueError):
                    _freshness_config({"ratings": bad_val})  # type: ignore[dict-item]

        with self.assertRaises(ValueError):
            _freshness_config({"unknown_ds": 60})

        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "fresh.json"
            p.write_text(
                json.dumps(
                    {
                        "pipeline_name": "movie_analytics",
                        "required_datasets": ["ratings", "users"],
                        "trigger_condition": "ALL",
                        "freshness_windows_seconds": {"ratings": 60, "users": 300},
                    }
                ),
                encoding="utf-8",
            )
            loaded = load_pipeline_config(p)
            self.assertEqual(loaded.get_freshness_window("ratings"), 60.0)
            self.assertEqual(loaded.get_freshness_window("users"), 300.0)

            bad_p = Path(tmp) / "bad_fresh.json"
            bad_p.write_text(
                json.dumps(
                    {
                        "pipeline_name": "movie_analytics",
                        "required_datasets": ["ratings"],
                        "trigger_condition": "ALL",
                        "freshness_windows_seconds": {"ratings": -10},
                    }
                ),
                encoding="utf-8",
            )
            with self.assertRaises(ConfigurationError):
                load_pipeline_config(bad_p)


class TestOrchestratorFreshnessAndRecovery(unittest.TestCase):
    """End-to-end runtime orchestration, sequence safety, and crash recovery tests."""

    def test_fresh_triggers_expired_blocks_and_newer_event_restores(self) -> None:
        now = T0
        storage = InMemoryStorage()
        cfg = _freshness_config({"ratings": 60, "users": 3600})
        orch = Orchestrator(cfg, storage=storage, clock=lambda: now)

        r1 = orch.process(
            make_event("ratings", "v1", sequence=1, clock=lambda: T0.isoformat())
        )
        self.assertEqual(r1.outcome, OUTCOME_BLOCKED)

        # Advance clock past ratings' 60s window
        now = T0 + timedelta(seconds=120)
        r2 = orch.process(
            make_event("users", "v1", sequence=1, clock=lambda: now.isoformat())
        )
        self.assertEqual(r2.outcome, OUTCOME_BLOCKED)
        self.assertIsNotNone(r2.decision)
        self.assertEqual(r2.decision.expired_datasets, ("ratings",))
        self.assertEqual(r2.decision.missing_datasets, ())
        self.assertEqual(len(orch.run_registry.all_runs), 0)

        # Durable state must still hold READY and accepted_sequence=1 (not overwritten to EXPIRED)
        self.assertEqual(orch.states["ratings"].status, STATUS_READY)
        self.assertEqual(orch.states["ratings"].accepted_sequence, 1)

        # Stale/replayed events cannot bypass ordering protection or expired check
        stale = orch.process(
            make_event("ratings", "v0", sequence=0, clock=lambda: now.isoformat())
        )
        self.assertEqual(stale.outcome, OUTCOME_STALE_EVENT)
        replay = orch.process(
            make_event("ratings", "v1", sequence=1, clock=lambda: T0.isoformat())
        )
        self.assertEqual(replay.outcome, OUTCOME_DUPLICATE_EVENT)
        self.assertEqual(len(orch.run_registry.all_runs), 0)

        # Newer valid update restores freshness and triggers cleanly
        r3 = orch.process(
            make_event("ratings", "v2", sequence=2, clock=lambda: now.isoformat())
        )
        self.assertEqual(r3.outcome, OUTCOME_TRIGGERED)
        self.assertTrue(r3.run_was_new)
        self.assertEqual(len(orch.run_registry.all_runs), 1)

    def test_invalid_or_naive_incoming_timestamp_rejected_before_state_mutation(self) -> None:
        storage = InMemoryStorage()
        cfg = _freshness_config({"ratings": 60})
        orch = Orchestrator(cfg, storage=storage, clock=lambda: T0)
        writes_after_init = storage.stats["state_writes"]

        with self.assertRaises(FreshnessTimestampError):
            orch.process(
                DatasetEvent("ratings", "v1", "2026-01-10T12:00:00", sequence=1)
            )
        with self.assertRaises(FreshnessTimestampError):
            orch.process(DatasetEvent("ratings", "v1", "invalid-date", sequence=1))

        self.assertEqual(orch.states["ratings"].status, STATUS_MISSING)
        self.assertEqual(storage.stats["state_writes"], writes_after_init)

        # Future incoming event must be rejected BEFORE mutating state or sequence
        with self.assertRaises(FreshnessTimestampError):
            orch.process(
                DatasetEvent(
                    "ratings",
                    "v99",
                    (T0 + timedelta(seconds=30)).isoformat(),
                    sequence=99,
                )
            )
        self.assertEqual(orch.states["ratings"].status, STATUS_MISSING)
        self.assertIsNone(orch.states["ratings"].accepted_sequence)
        self.assertEqual(storage.stats["state_writes"], writes_after_init)
        self.assertEqual(len(orch.run_registry.all_runs), 0)

        # Historical persisted future state must still evaluate safely as FUTURE (BLOCKED)
        hist_decision = evaluate_condition(
            cfg,
            {
                "ratings": DatasetState(
                    "ratings",
                    STATUS_READY,
                    "v1",
                    (T0 + timedelta(seconds=30)).isoformat(),
                    accepted_sequence=1,
                )
            },
            evaluation_time=T0,
        )
        self.assertEqual(hist_decision.verdict, VERDICT_BLOCKED)
        self.assertEqual(hist_decision.future_datasets, ("ratings",))

    def test_startup_recovery_distinguishes_missing_run_vs_existing_pending_and_triggered(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            state_dir = Path(tmp)
            cfg = _freshness_config({"ratings": 60, "users": 3600})
            storage = JsonFileStorage(state_dir)

            # Persist satisfied states WITHOUT any logical run
            storage.save_state(
                cfg.pipeline_name,
                {
                    "ratings": DatasetState(
                        "ratings", STATUS_READY, "v1", T0.isoformat(), accepted_sequence=1
                    ),
                    "users": DatasetState(
                        "users", STATUS_READY, "v1", T0.isoformat(), accepted_sequence=1
                    ),
                },
            )

            # 1. Restart AFTER expiration -> must NOT create a missing run from expired snapshot
            expired_clock = lambda: T0 + timedelta(seconds=120)
            orch_expired = Orchestrator(cfg, state_dir=state_dir, clock=expired_clock)
            self.assertEqual(len(orch_expired.run_registry.all_runs), 0)

            # 2. Restart WHILE fresh -> must recover missing run cleanly
            fresh_clock = lambda: T0 + timedelta(seconds=30)
            orch_fresh = Orchestrator(cfg, state_dir=state_dir, clock=fresh_clock)
            self.assertEqual(len(orch_fresh.run_registry.all_runs), 1)
            original_run = orch_fresh.run_registry.all_runs[0]
            self.assertEqual(original_run.status, RUN_STATUS_TRIGGERED)

            # 3. Restart again after expiration -> existing TRIGGERED run remains TRIGGERED
            orch_later = Orchestrator(cfg, state_dir=state_dir, clock=expired_clock)
            self.assertEqual(len(orch_later.run_registry.all_runs), 1)
            self.assertEqual(orch_later.run_registry.all_runs[0].run_id, original_run.run_id)
            self.assertEqual(
                orch_later.run_registry.all_runs[0].status, RUN_STATUS_TRIGGERED
            )

        # 4. Existing PENDING run must be reconciled with original run_id even if inputs later expired
        with tempfile.TemporaryDirectory() as tmp2:
            state_dir2 = Path(tmp2)
            cfg2 = _freshness_config({"ratings": 60, "users": 3600})
            storage2 = JsonFileStorage(state_dir2)
            states2 = {
                "ratings": DatasetState(
                    "ratings", STATUS_READY, "v1", T0.isoformat(), accepted_sequence=1
                ),
                "users": DatasetState(
                    "users", STATUS_READY, "v1", T0.isoformat(), accepted_sequence=1
                ),
            }
            storage2.save_state(cfg2.pipeline_name, states2)
            reg = RunRegistry(cfg2.pipeline_name, state_dir=state_dir2, storage=storage2)
            t_key = build_trigger_key(cfg2, states2)
            pending_run = reg.create_run(t_key, cfg2, states2, status=RUN_STATUS_PENDING)

            orch_pending = Orchestrator(
                cfg2, state_dir=state_dir2, clock=lambda: T0 + timedelta(seconds=300)
            )
            self.assertEqual(len(orch_pending.run_registry.all_runs), 1)
            recovered = orch_pending.run_registry.all_runs[0]
            self.assertEqual(recovered.run_id, pending_run.run_id)
            self.assertEqual(recovered.status, RUN_STATUS_TRIGGERED)


class TestThreeValuedFreshnessIntegration(unittest.TestCase):
    """Verify Kleene K3 mapping and diagnostics when freshness windows are enabled."""

    def test_fresh_expired_missing_and_boolean_combinations(self) -> None:
        eval_dt = T0 + timedelta(seconds=120)
        states = {
            "ratings": DatasetState("ratings", STATUS_READY, "v1", T0.isoformat()),  # expired for w=60
            "users": DatasetState("users", STATUS_READY, "v1", T0.isoformat()),      # fresh for w=300
            "watch_history": DatasetState("watch_history", STATUS_MISSING),          # missing
        }

        # Expired AND Fresh -> UNKNOWN (expired_datasets tracks ratings, missing stays separate)
        cfg_and = _freshness_config(
            {"ratings": 60, "users": 300},
            datasets=("ratings", "users"),
            condition_rule="ratings AND users",
        )
        res_and = evaluate_config_rule(cfg_and, states, evaluation_time=eval_dt)
        self.assertEqual(res_and.truth_value, TruthValue.UNKNOWN)
        self.assertEqual(res_and.expired_datasets, ("ratings",))
        self.assertEqual(res_and.missing_datasets, ())
        self.assertEqual(res_and.evaluation_time, eval_dt.isoformat())

        # Expired OR Fresh -> TRUE
        cfg_or = _freshness_config(
            {"ratings": 60, "users": 300},
            datasets=("ratings", "users"),
            condition_rule="ratings OR users",
        )
        res_or = evaluate_config_rule(cfg_or, states, evaluation_time=eval_dt)
        self.assertEqual(res_or.truth_value, TruthValue.TRUE)
        self.assertTrue(res_or.is_satisfied())

        # Crucially: NOT expired must remain UNKNOWN (never triggers FALSE->TRUE)
        cfg_not = _freshness_config(
            {"ratings": 60},
            datasets=("ratings", "users"),
            condition_rule="users AND NOT ratings",
        )
        res_not = evaluate_config_rule(cfg_not, states, evaluation_time=eval_dt)
        self.assertEqual(res_not.truth_value, TruthValue.UNKNOWN)
        self.assertFalse(res_not.is_satisfied())
        self.assertEqual(res_not.expired_datasets, ("ratings",))


class TestCompatibilityAndBaselineGuards(unittest.TestCase):
    """Ensure legacy no-freshness configs remain unaffected while unsupported baselines reject safely."""

    def test_legacy_config_ignores_old_timestamps_and_calendar_date(self) -> None:
        legacy_cfg = PipelineConfig(
            pipeline_name="legacy",
            required_datasets=frozenset(["ratings", "users"]),
            trigger_condition="ALL",
        )
        states = {
            "ratings": DatasetState("ratings", STATUS_READY, "v1", "2020-01-01T00:00:00+00:00"),
            "users": DatasetState("users", STATUS_READY, "v1", "non-iso-legacy-ts"),
        }
        decision = evaluate_condition(legacy_cfg, states)
        self.assertEqual(decision.verdict, VERDICT_TRIGGERED)
        self.assertEqual(decision.expired_datasets, ())
        self.assertIsNone(decision.evaluation_time)

    def test_polling_benchmark_and_oracle_reject_freshness_configs_explicitly(self) -> None:
        cfg = _freshness_config({"ratings": 60})
        with self.assertRaises(UnsupportedConditionError):
            PollingBaseline(cfg, polling_interval=5.0)
        with self.assertRaises(UnsupportedConditionError):
            EventDrivenBaseline(cfg, storage=InMemoryStorage())
        with self.assertRaises(UnsupportedConditionError):
            compare_baselines(cfg, [], polling_interval=5.0, storage_mode="memory")
        with self.assertRaises(ValueError):
            oracle_evaluate_all(cfg, {})
        with self.assertRaises(ValueError):
            oracle_evaluate_workload(cfg, [])


if __name__ == "__main__":
    unittest.main()
