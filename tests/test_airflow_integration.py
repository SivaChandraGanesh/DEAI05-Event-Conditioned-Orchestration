"""Opt-in live Apache Airflow integration tests (skipped unless configured).

Execution instructions:
    1. Start the reproducible local Airflow stack under ``docker/airflow/``.
    2. Set environment variables (never commit real secrets):
           $env:DEAI05_AIRFLOW_URL = "http://127.0.0.1:8081"
           $env:DEAI05_AIRFLOW_USER = "airflow"
           $env:DEAI05_AIRFLOW_PASSWORD = "<password>"
           $env:DEAI05_AIRFLOW_DAG_ID = "deai05_movie_analytics_demo"
    3. Run explicitly:
           .\\.venv\\Scripts\\python -m pytest tests/test_airflow_integration.py -v
"""

from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
import uuid

from src.adapters.airflow_trigger import (
    AirflowMetadataConflictError,
    AirflowTriggerAdapter,
    AirflowTriggerConfig,
    AirflowUnavailableError,
    ENV_AIRFLOW_PASSWORD,
    ENV_AIRFLOW_URL,
    ENV_AIRFLOW_USER,
)
from src.adapters.event_simulator import make_event
from src.adapters.postgres_storage import ENV_POSTGRES_DSN, PostgresStorage
from src.engine.orchestrator import Orchestrator
from src.models.logical_run import RUN_STATUS_PENDING, RUN_STATUS_TRIGGERED
from src.models.pipeline_config import PARTITION_MODE_SAME_PARTITION, PipelineConfig
from src.models.process_result import OUTCOME_BLOCKED, OUTCOME_TRIGGERED


DEMO_DAG_ID = "deai05_movie_analytics_demo"


def _airflow_env_ready() -> bool:
    return all(
        bool(os.environ.get(k))
        for k in (ENV_AIRFLOW_URL, ENV_AIRFLOW_USER, ENV_AIRFLOW_PASSWORD)
    )


_SKIP_REASON = (
    f"Live Airflow integration tests require {ENV_AIRFLOW_URL}, "
    f"{ENV_AIRFLOW_USER}, and {ENV_AIRFLOW_PASSWORD}."
)


@unittest.skipUnless(_airflow_env_ready(), _SKIP_REASON)
class TestLiveApacheAirflowIntegration(unittest.TestCase):
    """End-to-end tests against a running Apache Airflow REST API & Scheduler."""

    def setUp(self) -> None:
        self.airflow_config = AirflowTriggerConfig.from_env(
            dag_id=os.environ.get("DEAI05_AIRFLOW_DAG_ID", DEMO_DAG_ID),
            dag_mapping={
                "movie_analytics": os.environ.get("DEAI05_AIRFLOW_DAG_ID", DEMO_DAG_ID),
            },
        )
        self.adapter = AirflowTriggerAdapter(self.airflow_config)

    def _wait_for_dag_run_success(
        self, dag_id: str, dag_run_id: str, timeout_s: float = 90.0
    ) -> dict:
        deadline = time.monotonic() + timeout_s
        last_record = None
        while time.monotonic() < deadline:
            rec = self.adapter.get_dag_run(dag_id, dag_run_id)
            if rec is not None:
                last_record = rec
                state = str(rec.get("state", "")).lower()
                if state == "success":
                    return rec
                if state == "failed":
                    self.fail(f"Airflow DAG run '{dag_run_id}' ended in FAILED state: {rec}")
            time.sleep(2.0)
        self.fail(
            f"Timed out after {timeout_s}s waiting for DAG run '{dag_run_id}' success "
            f"(last_record={last_record})."
        )

    def test_1_health_dag_trigger_idempotent_concurrent_and_task_execution(self) -> None:
        health = self.adapter.check_health()
        self.assertEqual(health.get("metadatabase", {}).get("status"), "healthy")
        self.assertEqual(health.get("scheduler", {}).get("status"), "healthy")

        dag_info = self.adapter.get_dag(DEMO_DAG_ID)
        self.assertFalse(dag_info.get("is_paused", True))

        with tempfile.TemporaryDirectory() as tmp:
            state_dir = Path(tmp)
            pipe_cfg = PipelineConfig(
                pipeline_name="movie_analytics",
                required_datasets=frozenset(["ratings", "users"]),
                partition_mode=PARTITION_MODE_SAME_PARTITION,
            )
            orch = Orchestrator(
                pipe_cfg,
                state_dir=state_dir,
                pipeline_trigger=self.adapter,
            )
            r1 = orch.process(make_event("ratings", "v1", sequence=1, partition_key="2026-11-26"))
            self.assertEqual(r1.outcome, OUTCOME_BLOCKED)

            r2 = orch.process(make_event("users", "v1", sequence=1, partition_key="2026-11-26"))
            self.assertEqual(r2.outcome, OUTCOME_TRIGGERED)
            self.assertTrue(r2.run_was_new)
            run_id = r2.logical_run.run_id
            t_key = orch.run_registry.get_trigger_key_for_run(run_id)
            self.assertIn(f"dag_run_id={run_id}", r2.pipeline_trigger_result)

            # Repeated + concurrent duplicate triggers with SAME run_id must reconcile to 1 run
            gate = threading.Barrier(2, timeout=10.0)

            def _concurrent_dup() -> str:
                gate.wait()
                return self.adapter.trigger(
                    "movie_analytics",
                    run_id,
                    {"ratings": "v1", "users": "v1"},
                    partition_key="2026-11-26",
                    trigger_key=t_key,
                )

            with ThreadPoolExecutor(max_workers=2) as pool:
                fa = pool.submit(_concurrent_dup)
                fb = pool.submit(_concurrent_dup)
                res_a = fa.result(timeout=20.0)
                res_b = fb.result(timeout=20.0)

            self.assertTrue(res_a.startswith("AIRFLOW_DAG_RUN_RECONCILED"))
            self.assertTrue(res_b.startswith("AIRFLOW_DAG_RUN_RECONCILED"))

            # Same dag_run_id with mismatched conf metadata MUST be rejected explicitly
            with self.assertRaises(AirflowMetadataConflictError):
                self.adapter.trigger(
                    "movie_analytics",
                    run_id,
                    {"ratings": "v999", "users": "v1"},
                    partition_key="2026-11-26",
                    trigger_key=t_key,
                )

            # Wait for real Airflow Scheduler execution & verify observable task instances
            completed_run = self._wait_for_dag_run_success(DEMO_DAG_ID, run_id)
            self.assertEqual(completed_run["dag_run_id"], run_id)
            self.assertEqual(completed_run["conf"]["logical_run_id"], run_id)
            self.assertEqual(completed_run["conf"]["partition_key"], "2026-11-26")

            tasks = self.adapter.get_task_instances(DEMO_DAG_ID, run_id)
            task_states = {t["task_id"]: t["state"] for t in tasks}
            self.assertEqual(
                task_states,
                {
                    "validate_trigger_payload": "success",
                    "materialize_execution_evidence": "success",
                },
            )

    def test_2_recovery_after_failed_dispatch_reconciles_original_run_id_in_airflow(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            state_dir = Path(tmp)
            pipe_cfg = PipelineConfig(
                pipeline_name="movie_analytics",
                required_datasets=frozenset(["ratings", "users"]),
            )
            failing_adapter = AirflowTriggerAdapter(self.airflow_config)
            with patch.object(
                failing_adapter,
                "_request_json",
                side_effect=AirflowUnavailableError("Simulated network outage"),
            ):
                orch1 = Orchestrator(
                    pipe_cfg, state_dir=state_dir, pipeline_trigger=failing_adapter
                )
                orch1.process(make_event("ratings", "v1", sequence=1))
                with self.assertRaises(AirflowUnavailableError):
                    orch1.process(make_event("users", "v1", sequence=1))

            self.assertEqual(len(orch1.run_registry.all_runs), 1)
            pending_run = orch1.run_registry.all_runs[0]
            self.assertEqual(pending_run.status, RUN_STATUS_PENDING)

            # Recover with live Airflow adapter using exact original run_id
            orch2 = Orchestrator(
                pipe_cfg, state_dir=state_dir, pipeline_trigger=self.adapter
            )
            self.assertEqual(len(orch2.run_registry.all_runs), 1)
            recovered = orch2.run_registry.all_runs[0]
            self.assertEqual(recovered.run_id, pending_run.run_id)
            self.assertEqual(recovered.status, RUN_STATUS_TRIGGERED)

            completed = self._wait_for_dag_run_success(DEMO_DAG_ID, pending_run.run_id)
            self.assertEqual(completed["dag_run_id"], pending_run.run_id)

    def test_3_postgres_transactional_backend_with_live_airflow_and_recovery(self) -> None:
        dsn = os.environ.get(ENV_POSTGRES_DSN)
        if not dsn:
            self.skipTest(f"Combined PostgreSQL + Airflow test requires {ENV_POSTGRES_DSN}.")
        try:
            import psycopg  # type: ignore[import-not-found]
        except ImportError:
            self.skipTest("Combined PostgreSQL + Airflow test requires installed 'psycopg'.")

        pipeline_name = f"pg_af_{uuid.uuid4().hex[:10]}"
        dag_id = os.environ.get("DEAI05_AIRFLOW_DAG_ID", DEMO_DAG_ID)
        cfg = AirflowTriggerConfig.from_env(
            dag_id=dag_id,
            dag_mapping={pipeline_name: dag_id},
        )
        pipe_cfg = PipelineConfig(
            pipeline_name=pipeline_name,
            required_datasets=frozenset(["ratings", "users"]),
            partition_mode=PARTITION_MODE_SAME_PARTITION,
        )

        storage1 = PostgresStorage(dsn=dsn, auto_initialize_schema=True)
        failing_adapter = AirflowTriggerAdapter(cfg)
        try:
            with patch.object(
                failing_adapter,
                "_request_json",
                side_effect=AirflowUnavailableError("Simulated Airflow outage"),
            ):
                orch1 = Orchestrator(pipe_cfg, storage=storage1, pipeline_trigger=failing_adapter)
                r1 = orch1.process(make_event("ratings", "v1", sequence=1, partition_key="2026-11-26"))
                self.assertEqual(r1.outcome, OUTCOME_BLOCKED)
                with self.assertRaises(AirflowUnavailableError):
                    orch1.process(make_event("users", "v1", sequence=1, partition_key="2026-11-26"))

            self.assertEqual(len(orch1.run_registry.all_runs), 1)
            pending_run = orch1.run_registry.all_runs[0]
            self.assertEqual(pending_run.status, RUN_STATUS_PENDING)

            # Live recovery from PostgreSQL into live Airflow REST API
            storage2 = PostgresStorage(dsn=dsn, auto_initialize_schema=False)
            live_adapter = AirflowTriggerAdapter(cfg)
            orch2 = Orchestrator(pipe_cfg, storage=storage2, pipeline_trigger=live_adapter)
            self.assertEqual(len(orch2.run_registry.all_runs), 1)
            recovered = orch2.run_registry.all_runs[0]
            self.assertEqual(recovered.run_id, pending_run.run_id)
            self.assertEqual(recovered.status, RUN_STATUS_TRIGGERED)

            # Duplicate replay on recovered PostgreSQL state must not create a second run
            replay = orch2.process(make_event("users", "v1", sequence=1, partition_key="2026-11-26"))
            self.assertNotEqual(replay.outcome, OUTCOME_TRIGGERED)

            with psycopg.connect(dsn) as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT run_id, status FROM deai_logical_runs WHERE pipeline_name = %s",
                        (pipeline_name,),
                    )
                    rows = cur.fetchall()
            self.assertEqual(rows, [(pending_run.run_id, RUN_STATUS_TRIGGERED)])

            completed = self._wait_for_dag_run_success(dag_id, pending_run.run_id)
            self.assertEqual(completed["dag_run_id"], pending_run.run_id)
            self.assertEqual(completed["conf"]["pipeline_name"], pipeline_name)
            self.assertEqual(completed["conf"]["logical_run_id"], pending_run.run_id)
            tasks = live_adapter.get_task_instances(dag_id, pending_run.run_id)
            self.assertEqual(
                {t["task_id"]: t["state"] for t in tasks},
                {
                    "validate_trigger_payload": "success",
                    "materialize_execution_evidence": "success",
                },
            )
        finally:
            with psycopg.connect(dsn, autocommit=True) as conn:
                with conn.cursor() as cur:
                    cur.execute("DELETE FROM deai_logical_runs WHERE pipeline_name = %s", (pipeline_name,))
                    cur.execute("DELETE FROM deai_dataset_states WHERE pipeline_name = %s", (pipeline_name,))
                    cur.execute("DELETE FROM deai_pipeline_scopes WHERE pipeline_name = %s", (pipeline_name,))


if __name__ == "__main__":
    unittest.main()
