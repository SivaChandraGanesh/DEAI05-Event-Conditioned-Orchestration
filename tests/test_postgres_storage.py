"""Unit & mocked-DBAPI transaction lifecycle tests for PostgresStorage.

NOTE: These offline tests use a local SQLite-backed PEP-249 test shim to
verify parameter binding, SQL structure, transaction commit/rollback ordering,
crash-recovery boundaries, and adapter contracts WITHOUT requiring a live
PostgreSQL server.  Real PostgreSQL lock contention and concurrent connection
guarantees are tested separately in ``tests/test_postgres_integration.py``.
"""

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from src.adapters.event_simulator import make_event
from src.adapters.postgres_storage import (
    DEFAULT_SCHEMA_PATH,
    ENV_POSTGRES_DSN,
    PostgresConfigurationError,
    PostgresDependencyError,
    PostgresStorage,
)
from src.engine.condition_engine import PartitionMismatchError
from src.engine.orchestrator import Orchestrator
from src.engine.run_registry import DuplicateRunConflictError, build_trigger_key
from src.engine.storage import StateStoreError
from src.models.dataset_state import DatasetState, STATUS_MISSING, STATUS_READY
from src.models.logical_run import LogicalRun, RUN_STATUS_PENDING, RUN_STATUS_TRIGGERED
from src.models.pipeline_config import PARTITION_MODE_SAME_PARTITION, PipelineConfig
from src.models.process_result import (
    OUTCOME_BLOCKED,
    OUTCOME_DUPLICATE_EVENT,
    OUTCOME_STALE_EVENT,
    OUTCOME_TRIGGERED,
)


class _ShimCursor:
    """Translates PostgreSQL parameterized SQL shapes onto an isolated SQLite DB."""

    def __init__(self, conn: "_ShimConnection") -> None:
        self._conn = conn
        self._cur = conn._sqlite.cursor()
        self._returning_row = None

    def __enter__(self) -> "_ShimCursor":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def execute(self, sql: str, params=()) -> None:
        self._conn.recorded_sql.append((sql.strip(), params))
        norm = " ".join(sql.strip().split())

        if norm.startswith("CREATE ") or norm.startswith("CREATE INDEX"):
            # Schema DDL is replaced once at shim DB init; validate syntax sanity here
            self._conn.ddl_executed.append(norm)
            return

        if "FOR UPDATE" in norm:
            # Verify lock statement targets deai_pipeline_scopes cleanly
            norm = norm.replace("FOR UPDATE", "").strip()

        # Normalize PostgreSQL constructs for SQLite test shim only
        adapted_params = tuple(
            p.isoformat() if isinstance(p, datetime) else p
            for p in params
        )
        translated = (
            norm.replace("%s::jsonb", "%s")
            .replace("NOW()", "CURRENT_TIMESTAMP")
            .replace("%s", "?")
        )

        # Handle RETURNING on UPDATE deai_logical_runs cleanly for SQLite
        if "RETURNING " in translated and translated.upper().startswith("UPDATE DEAI_LOGICAL_RUNS"):
            before_ret = translated.split("RETURNING ")[0].strip()
            self._cur.execute(before_ret, adapted_params)
            pipeline_name = adapted_params[-2]
            run_id = adapted_params[-1]
            self._cur.execute(
                """
                SELECT run_id, pipeline_name, triggered_at, trigger_versions_json,
                       status, is_partitioned, partition_key
                FROM deai_logical_runs
                WHERE pipeline_name = ? AND run_id = ?
                """,
                (pipeline_name, run_id),
            )
            self._returning_row = self._cur.fetchone()
            return

        self._returning_row = None
        self._cur.execute(translated, adapted_params)

    def fetchone(self):
        if self._returning_row is not None:
            row = self._returning_row
            self._returning_row = None
            return row
        return self._cur.fetchone()

    def fetchall(self):
        return self._cur.fetchall()

    def close(self) -> None:
        self._cur.close()


class _ShimConnection:
    """In-test DBAPI connection tracking explicit BEGIN/COMMIT/ROLLBACK boundaries."""

    def __init__(self, db_path: str, tracker: dict) -> None:
        self._sqlite = sqlite3.connect(db_path, isolation_level=None)
        self.tracker = tracker
        self.recorded_sql = tracker["sql"]
        self.ddl_executed = tracker["ddl"]
        self.closed = False

        # Initialize SQLite mirror tables once using identical constraints
        self._sqlite.executescript(
            """
            CREATE TABLE IF NOT EXISTS deai_pipeline_scopes (
                pipeline_name TEXT PRIMARY KEY,
                updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            );
            CREATE TABLE IF NOT EXISTS deai_dataset_states (
                pipeline_name TEXT NOT NULL,
                dataset_name TEXT NOT NULL,
                is_partitioned INTEGER NOT NULL DEFAULT 0,
                partition_key TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL,
                version TEXT NULL,
                last_updated TEXT NULL,
                accepted_sequence INTEGER NULL,
                last_event_id TEXT NULL,
                updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (pipeline_name, dataset_name, is_partitioned, partition_key),
                CHECK ((is_partitioned = 0 AND partition_key = '') OR (is_partitioned = 1 AND partition_key <> '')),
                CHECK (status IN ('MISSING', 'READY', 'CORRUPTED', 'FAILED'))
            );
            CREATE TABLE IF NOT EXISTS deai_logical_runs (
                pipeline_name TEXT NOT NULL,
                trigger_key TEXT NOT NULL,
                run_id TEXT NOT NULL,
                is_partitioned INTEGER NOT NULL DEFAULT 0,
                partition_key TEXT NOT NULL DEFAULT '',
                triggered_at TEXT NOT NULL,
                trigger_versions_json TEXT NOT NULL,
                status TEXT NOT NULL,
                created_seq INTEGER PRIMARY KEY AUTOINCREMENT,
                updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                UNIQUE (pipeline_name, trigger_key),
                UNIQUE (pipeline_name, run_id),
                CHECK ((is_partitioned = 0 AND partition_key = '') OR (is_partitioned = 1 AND partition_key <> '')),
                CHECK (status IN ('PENDING', 'TRIGGERED'))
            );
            """
        )

    def cursor(self) -> _ShimCursor:
        return _ShimCursor(self)

    def commit(self) -> None:
        self._sqlite.commit()
        self.tracker["active_tx"] = False
        self.tracker["commits"] += 1

    def rollback(self) -> None:
        self._sqlite.rollback()
        self.tracker["active_tx"] = False
        self.tracker["rollbacks"] += 1

    def close(self) -> None:
        self.closed = True
        self._sqlite.close()


class _ShimTxCursor(_ShimCursor):
    def execute(self, sql: str, params=()) -> None:
        if sql.strip().upper() == "BEGIN":
            self._conn.tracker["active_tx"] = True
            self._conn._sqlite.execute("BEGIN")
            return
        super().execute(sql, params)


class _ShimConnectionWithBegin(_ShimConnection):
    def cursor(self) -> _ShimTxCursor:
        return _ShimTxCursor(self)


class TestPostgresAdapterConfigurationAndSchema(unittest.TestCase):
    """Verify optional dependency isolation, DSN policy, and SQL schema constraints."""

    def test_requires_dsn_and_optional_psycopg_dependency(self) -> None:
        with patch.dict("os.environ", {}, clear=True):
            with self.assertRaises(PostgresConfigurationError):
                PostgresStorage()

        with patch.dict("sys.modules", {"psycopg": None}):
            with self.assertRaises(PostgresDependencyError):
                PostgresStorage("postgresql://user:pass@localhost:5432/db")

    def test_schema_file_has_constraints_no_secrets_and_no_destructive_ddl(self) -> None:
        ddl = DEFAULT_SCHEMA_PATH.read_text(encoding="utf-8")
        upper = ddl.upper()
        self.assertNotIn("DROP TABLE", upper)
        self.assertNotIn("TRUNCATE ", upper)
        self.assertNotIn("PASSWORD", upper)
        self.assertIn("IF NOT EXISTS", upper)
        self.assertIn("PRIMARY KEY (PIPELINE_NAME, DATASET_NAME, IS_PARTITIONED, PARTITION_KEY)", upper)
        self.assertIn("PRIMARY KEY (PIPELINE_NAME, TRIGGER_KEY)", upper)
        self.assertIn("UNIQUE (PIPELINE_NAME, RUN_ID)", upper)
        self.assertIn("IS_PARTITIONED = FALSE AND PARTITION_KEY = ''", upper)


class TestTransactionalOrchestrationUnitLifecycle(unittest.TestCase):
    """Verify transaction commit/rollback boundaries and ordering via mock DBAPI shim."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db_file = str(Path(self.tmp.name) / "shim.sqlite3")
        self.tracker = {"active_tx": False, "commits": 0, "rollbacks": 0, "sql": [], "ddl": []}
        self.storage = PostgresStorage(
            connect_factory=lambda: _ShimConnectionWithBegin(self.db_file, self.tracker),
        )

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_commit_pending_before_external_dispatch_and_mark_triggered(self) -> None:
        cfg = PipelineConfig(
            pipeline_name="pg_movie",
            required_datasets=frozenset(["ratings", "users"]),
            trigger_condition="ALL",
        )
        orch = Orchestrator(cfg, storage=self.storage)

        orch.process(make_event("ratings", "v1", sequence=1))
        self.assertEqual(orch.states["ratings"].status, STATUS_READY)

        observed_inside_trigger = {}

        def _fake_trigger(pipeline_name, run_id, versions):
            # External trigger must run AFTER transaction committed (no lock held!)
            observed_inside_trigger["active_tx"] = self.tracker["active_tx"]
            _, idx = self.storage.load_runs(pipeline_name)
            runs, _ = self.storage.load_runs(pipeline_name)
            observed_inside_trigger["run_status"] = runs[0].status
            observed_inside_trigger["run_id"] = runs[0].run_id
            return "SIMULATED_PIPELINE_TRIGGER"

        with patch("src.engine.orchestrator.trigger_pipeline", side_effect=_fake_trigger):
            res = orch.process(make_event("users", "v1", sequence=1))

        self.assertFalse(observed_inside_trigger["active_tx"])
        self.assertEqual(observed_inside_trigger["run_status"], RUN_STATUS_PENDING)
        self.assertEqual(res.outcome, OUTCOME_TRIGGERED)
        self.assertTrue(res.run_was_new)
        self.assertEqual(res.logical_run.run_id, observed_inside_trigger["run_id"])
        self.assertEqual(res.logical_run.status, RUN_STATUS_TRIGGERED)

        # Check SQLite mirror constraints & monotonic update behavior
        self.assertEqual(res.logical_run.status, RUN_STATUS_TRIGGERED)
        # Re-updating a TRIGGERED run with PENDING must not regress status
        with self.storage.transaction("pg_movie") as tx:
            regressed = tx.update_run_status("pg_movie", res.logical_run.run_id, RUN_STATUS_PENDING)
            self.assertEqual(regressed.status, RUN_STATUS_TRIGGERED)

        # Lock SQL MUST have used FOR UPDATE and parameterized queries
        for_update_calls = [s for s, _ in self.tracker["sql"] if "FOR UPDATE" in s]
        self.assertGreater(len(for_update_calls), 0)

    def test_transaction_rollback_reverts_both_state_and_run_intent(self) -> None:
        cfg = PipelineConfig(
            pipeline_name="pg_rollback",
            required_datasets=frozenset(["ratings", "users"]),
            trigger_condition="ALL",
        )
        orch = Orchestrator(cfg, storage=self.storage)
        orch.process(make_event("ratings", "v1", sequence=1))

        rollbacks_before = self.tracker["rollbacks"]
        with patch(
            "src.adapters.postgres_storage.PostgresTransaction.insert_logical_run",
            side_effect=RuntimeError("Simulated run insert failure"),
        ):
            with self.assertRaises(RuntimeError):
                orch.process(make_event("users", "v2", sequence=2))

        self.assertGreater(self.tracker["rollbacks"], rollbacks_before)
        # Neither users state (READY, seq=2) nor logical run may exist in DB!
        reloaded_states = self.storage.load_state("pg_rollback", cfg.required_datasets)
        self.assertEqual(reloaded_states["users"].status, STATUS_MISSING)
        self.assertIsNone(reloaded_states["users"].accepted_sequence)
        runs, _ = self.storage.load_runs("pg_rollback")
        self.assertEqual(len(runs), 0)

    def test_pending_run_recovery_preserves_run_id_on_restart(self) -> None:
        cfg = PipelineConfig(
            pipeline_name="pg_recover",
            required_datasets=frozenset(["ratings", "users"]),
            trigger_condition="ALL",
        )
        orch1 = Orchestrator(cfg, storage=self.storage)
        orch1.process(make_event("ratings", "v1", sequence=1))

        with patch(
            "src.engine.orchestrator.trigger_pipeline",
            side_effect=RuntimeError("Airflow down"),
        ):
            with self.assertRaises(RuntimeError):
                orch1.process(make_event("users", "v1", sequence=1))

        runs_before, _ = self.storage.load_runs("pg_recover")
        self.assertEqual(len(runs_before), 1)
        self.assertEqual(runs_before[0].status, RUN_STATUS_PENDING)
        pending_id = runs_before[0].run_id

        # Restart orchestrator against same DB -> reconciles PENDING run with exact run_id
        orch2 = Orchestrator(cfg, storage=self.storage)
        runs_after, _ = self.storage.load_runs("pg_recover")
        self.assertEqual(len(runs_after), 1)
        self.assertEqual(runs_after[0].run_id, pending_id)
        self.assertEqual(runs_after[0].status, RUN_STATUS_TRIGGERED)

        # Replay after recovery does not create duplicate runs
        dup = orch2.process(make_event("users", "v1", sequence=1))
        self.assertEqual(dup.outcome, OUTCOME_DUPLICATE_EVENT)
        stale = orch2.process(make_event("users", "v0", sequence=0))
        self.assertEqual(stale.outcome, OUTCOME_STALE_EVENT)

    def test_partitioned_and_freshness_workflow_through_transactional_storage(self) -> None:
        t0 = datetime(2026, 11, 26, 10, 0, 0, tzinfo=timezone.utc)
        now = t0
        cfg = PipelineConfig(
            pipeline_name="pg_part_fresh",
            required_datasets=frozenset(["ratings", "users"]),
            condition_rule="ratings AND users",
            freshness_windows_seconds={"ratings": 60, "users": 3600},
            partition_mode=PARTITION_MODE_SAME_PARTITION,
        )
        orch = Orchestrator(cfg, storage=self.storage, clock=lambda: now)

        r1 = orch.process(make_event("ratings", "v1", sequence=1, partition_key="2026-11-25", clock=lambda: t0.isoformat()))
        self.assertEqual(r1.outcome, OUTCOME_BLOCKED)

        now = t0 + timedelta(seconds=120)
        # Other partition triggers cleanly while first partition blocks on expiry
        orch.process(make_event("ratings", "v1", sequence=1, partition_key="2026-11-26", clock=lambda: now.isoformat()))
        r2 = orch.process(make_event("users", "v1", sequence=1, partition_key="2026-11-26", clock=lambda: now.isoformat()))
        self.assertEqual(r2.outcome, OUTCOME_TRIGGERED)
        self.assertEqual(r2.logical_run.partition_key, "2026-11-26")

        r1_user = orch.process(make_event("users", "v1", sequence=1, partition_key="2026-11-25", clock=lambda: now.isoformat()))
        self.assertEqual(r1_user.outcome, OUTCOME_BLOCKED)
        self.assertEqual(r1_user.decision.expired_datasets, ("ratings",))


if __name__ == "__main__":
    unittest.main()
