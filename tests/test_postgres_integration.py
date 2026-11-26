"""Real PostgreSQL integration & concurrency tests (skipped unless configured).

Execution instructions:
    1. Ensure a PostgreSQL 12+ server is reachable and psycopg[binary] is installed
       (e.g., inside .venv via ``pip install -r requirements-postgres.txt``).
    2. Set environment variable ``DEAI05_POSTGRES_DSN`` pointing to a dedicated
       scratch/test database (do not commit credentials to version control):
           $env:DEAI05_POSTGRES_DSN = "postgresql://user:pass@localhost:5432/deai05_test"
    3. Run explicitly:
           python -m pytest tests/test_postgres_integration.py -v
"""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import os
import threading
import unittest
from unittest.mock import patch
import uuid

from src.adapters.event_simulator import make_event
from src.adapters.postgres_storage import ENV_POSTGRES_DSN, PostgresStorage
from src.engine.orchestrator import Orchestrator
from src.engine.run_registry import DuplicateRunConflictError, build_trigger_key
from src.models.dataset_state import DatasetState, STATUS_MISSING, STATUS_READY
from src.models.logical_run import LogicalRun, RUN_STATUS_PENDING, RUN_STATUS_TRIGGERED
from src.models.pipeline_config import PARTITION_MODE_SAME_PARTITION, PipelineConfig
from src.models.process_result import (
    OUTCOME_BLOCKED,
    OUTCOME_DUPLICATE_EVENT,
    OUTCOME_STALE_EVENT,
    OUTCOME_TRIGGERED,
)


def _pg_env_ready() -> bool:
    if not os.environ.get(ENV_POSTGRES_DSN):
        return False
    try:
        import psycopg  # type: ignore[import-not-found]
    except ImportError:
        return False
    return True


_SKIP_REASON = (
    f"Live PostgreSQL integration tests require installed 'psycopg' and "
    f"configured '{ENV_POSTGRES_DSN}' environment variable."
)


@unittest.skipUnless(_pg_env_ready(), _SKIP_REASON)
class TestLivePostgresIntegrationAndConcurrency(unittest.TestCase):
    """Actual PostgreSQL transactional, constraint, recovery, and concurrency suite."""

    def setUp(self) -> None:
        self.dsn = os.environ[ENV_POSTGRES_DSN]
        self.storage = PostgresStorage(dsn=self.dsn, auto_initialize_schema=True)
        self.created_pipelines: list[str] = []

    def tearDown(self) -> None:
        # Remove only rows created by these tests without destructive schema DDL
        import psycopg  # type: ignore[import-not-found]

        with psycopg.connect(self.dsn, autocommit=True) as conn:
            with conn.cursor() as cur:
                for p_name in self.created_pipelines:
                    cur.execute("DELETE FROM deai_logical_runs WHERE pipeline_name = %s", (p_name,))
                    cur.execute("DELETE FROM deai_dataset_states WHERE pipeline_name = %s", (p_name,))
                    cur.execute("DELETE FROM deai_pipeline_scopes WHERE pipeline_name = %s", (p_name,))

    def _new_pipeline(
        self,
        *,
        datasets=("ratings", "users"),
        freshness=None,
        partition_mode="UNPARTITIONED",
        condition_rule=None,
    ) -> PipelineConfig:
        name = f"pg_it_{uuid.uuid4().hex[:10]}"
        self.created_pipelines.append(name)
        return PipelineConfig(
            pipeline_name=name,
            required_datasets=frozenset(datasets),
            condition_rule=condition_rule,
            freshness_windows_seconds=freshness,
            partition_mode=partition_mode,
        )

    def test_1_and_2_and_3_persistence_reload_duplicate_and_stale_rejection(self) -> None:
        cfg = self._new_pipeline()
        orch1 = Orchestrator(cfg, storage=self.storage)
        r1 = orch1.process(make_event("ratings", "v1", sequence=1))
        self.assertEqual(r1.outcome, OUTCOME_BLOCKED)
        r2 = orch1.process(make_event("users", "v1", sequence=1))
        self.assertEqual(r2.outcome, OUTCOME_TRIGGERED)
        run_id = r2.logical_run.run_id

        # Separate storage instance & Orchestrator reload
        storage2 = PostgresStorage(dsn=self.dsn, auto_initialize_schema=False)
        orch2 = Orchestrator(cfg, storage=storage2)
        self.assertEqual(orch2.states["ratings"].status, STATUS_READY)
        self.assertEqual(len(orch2.run_registry.all_runs), 1)
        self.assertEqual(orch2.run_registry.all_runs[0].run_id, run_id)

        dup = orch2.process(make_event("users", "v1", sequence=1))
        self.assertEqual(dup.outcome, OUTCOME_DUPLICATE_EVENT)
        stale = orch2.process(make_event("ratings", "v0", sequence=0))
        self.assertEqual(stale.outcome, OUTCOME_STALE_EVENT)

    def test_4_trigger_key_and_nullable_partition_constraints_enforced(self) -> None:
        import psycopg  # type: ignore[import-not-found]

        cfg = self._new_pipeline()
        Orchestrator(cfg, storage=self.storage)
        t_key = build_trigger_key(
            cfg,
            {
                "ratings": DatasetState("ratings", STATUS_READY, "v1"),
                "users": DatasetState("users", STATUS_READY, "v1"),
            },
        )
        run_a = LogicalRun("run_a", cfg.pipeline_name, "2026-11-26T00:00:00Z", {"ratings": "v1", "users": "v1"})
        run_b = LogicalRun("run_b", cfg.pipeline_name, "2026-11-26T00:00:01Z", {"ratings": "v2", "users": "v1"})

        with self.storage.transaction(cfg.pipeline_name) as tx:
            tx.insert_logical_run(cfg.pipeline_name, t_key, run_a)
            with self.assertRaises(DuplicateRunConflictError):
                tx.insert_logical_run(cfg.pipeline_name, t_key, run_b)

        # Direct SQL check against empty/null uniqueness loophole on deai_dataset_states
        with psycopg.connect(self.dsn, autocommit=True) as conn:
            with conn.cursor() as cur:
                with self.assertRaises(psycopg.errors.CheckViolation):
                    cur.execute(
                        """
                        INSERT INTO deai_dataset_states (
                            pipeline_name, dataset_name, is_partitioned, partition_key, status
                        ) VALUES (%s, %s, TRUE, '', 'MISSING')
                        """,
                        (cfg.pipeline_name, "ratings"),
                    )

    def test_5_real_transaction_rollback_between_state_and_run_intent(self) -> None:
        cfg = self._new_pipeline()
        orch = Orchestrator(cfg, storage=self.storage)
        orch.process(make_event("ratings", "v1", sequence=1))

        with patch(
            "src.adapters.postgres_storage.PostgresTransaction.insert_logical_run",
            side_effect=RuntimeError("Simulated failure after state write"),
        ):
            with self.assertRaises(RuntimeError):
                orch.process(make_event("users", "v1", sequence=1))

        reloaded = self.storage.load_state(cfg.pipeline_name, cfg.required_datasets)
        self.assertEqual(reloaded["users"].status, STATUS_MISSING)
        self.assertIsNone(reloaded["users"].accepted_sequence)
        runs, _ = self.storage.load_runs(cfg.pipeline_name)
        self.assertEqual(len(runs), 0)

    def test_6_concurrent_connections_prevent_missed_runs_duplicates_and_stale_overwrites(self) -> None:
        # Case A: Two independent connections complete ratings + users simultaneously
        cfg = self._new_pipeline()
        Orchestrator(cfg, storage=self.storage)
        gate_a = threading.Barrier(2, timeout=10.0)

        def _worker_complete(ds_name: str):
            worker_storage = PostgresStorage(dsn=self.dsn, auto_initialize_schema=False)
            worker_orch = Orchestrator(cfg, storage=worker_storage)
            gate_a.wait()
            return worker_orch.process(make_event(ds_name, "v1", sequence=1))

        with ThreadPoolExecutor(max_workers=2) as pool:
            f1 = pool.submit(_worker_complete, "ratings")
            f2 = pool.submit(_worker_complete, "users")
            res1 = f1.result(timeout=15.0)
            res2 = f2.result(timeout=15.0)

        runs, _ = self.storage.load_runs(cfg.pipeline_name)
        self.assertEqual(len(runs), 1)
        self.assertEqual(runs[0].status, RUN_STATUS_TRIGGERED)
        outcomes = sorted([res1.outcome, res2.outcome])
        self.assertEqual(outcomes, [OUTCOME_BLOCKED, OUTCOME_TRIGGERED])

        # Case B: Competing higher vs lower sequences on same dataset serialize safely
        cfg_seq = self._new_pipeline(datasets=("ratings",))
        Orchestrator(cfg_seq, storage=self.storage)
        gate_b = threading.Barrier(4, timeout=10.0)

        def _worker_seq(seq: int):
            ws = PostgresStorage(dsn=self.dsn, auto_initialize_schema=False)
            wo = Orchestrator(cfg_seq, storage=ws)
            gate_b.wait()
            return wo.process(make_event("ratings", f"v{seq}", sequence=seq))

        with ThreadPoolExecutor(max_workers=4) as pool:
            futures = [pool.submit(_worker_seq, s) for s in (10, 2, 5, 1)]
            _ = [f.result(timeout=15.0) for f in futures]

        final_state = self.storage.load_state(cfg_seq.pipeline_name)["ratings"]
        self.assertEqual(final_state.accepted_sequence, 10)
        self.assertEqual(final_state.version, "v10")

    def test_7_and_8_pending_recovery_and_partition_freshness_isolation(self) -> None:
        t0 = datetime(2026, 11, 26, 10, 0, 0, tzinfo=timezone.utc)
        now = t0
        cfg = self._new_pipeline(
            freshness={"ratings": 60, "users": 3600},
            partition_mode=PARTITION_MODE_SAME_PARTITION,
            condition_rule="ratings AND users",
        )
        orch1 = Orchestrator(cfg, storage=self.storage, clock=lambda: now)
        orch1.process(make_event("ratings", "v1", sequence=1, partition_key="2026-11-25", clock=lambda: t0.isoformat()))

        with patch("src.engine.orchestrator.trigger_pipeline", side_effect=RuntimeError("Downstream down")):
            with self.assertRaises(RuntimeError):
                orch1.process(make_event("users", "v1", sequence=1, partition_key="2026-11-25", clock=lambda: t0.isoformat()))

        runs_pending, _ = self.storage.load_runs(cfg.pipeline_name)
        self.assertEqual(len(runs_pending), 1)
        self.assertEqual(runs_pending[0].status, RUN_STATUS_PENDING)
        pending_id = runs_pending[0].run_id

        # Two concurrent workers recovering the same PENDING run preserve 1 row & 1 run_id
        # (Note: external trigger_pipeline may be invoked more than once across workers,
        # requiring idempotent dag_run_id = run_id in Task 10 Airflow integration.)
        gate_rec = threading.Barrier(2, timeout=10.0)

        def _recover_worker():
            ws = PostgresStorage(dsn=self.dsn, auto_initialize_schema=False)
            gate_rec.wait()
            return Orchestrator(
                cfg,
                storage=ws,
                clock=lambda: t0 + timedelta(seconds=120),
            )

        with ThreadPoolExecutor(max_workers=2) as pool:
            rf1 = pool.submit(_recover_worker)
            rf2 = pool.submit(_recover_worker)
            rf1.result(timeout=15.0)
            rf2.result(timeout=15.0)

        runs_done, _ = self.storage.load_runs(cfg.pipeline_name)
        self.assertEqual(len(runs_done), 1)
        self.assertEqual(runs_done[0].run_id, pending_id)
        self.assertEqual(runs_done[0].status, RUN_STATUS_TRIGGERED)
        self.assertEqual(runs_done[0].partition_key, "2026-11-25")


if __name__ == "__main__":
    unittest.main()

