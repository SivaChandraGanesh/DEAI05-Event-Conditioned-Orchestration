"""Unit and mocked-HTTP failure/idempotency tests for AirflowTriggerAdapter (Task 10).

These tests use an injected mock HTTP transport to deterministically test
endpoint routing, headers, timeouts, HTTP 409 reconciliation, metadata
conflict rejection, paused DAG guards, and concurrent duplicate suppression.
They do NOT constitute live Apache Airflow server verification (see
``tests/test_airflow_integration.py``).
"""

from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch

from src.adapters.airflow_trigger import (
    AirflowAuthenticationError,
    AirflowConfigurationError,
    AirflowDagNotFoundError,
    AirflowDispatchTimeoutError,
    AirflowMetadataConflictError,
    AirflowPausedDagError,
    AirflowTriggerAdapter,
    AirflowTriggerConfig,
    AirflowUnavailableError,
)
from src.adapters.event_simulator import make_event
from src.engine.orchestrator import Orchestrator
from src.models.logical_run import RUN_STATUS_PENDING, RUN_STATUS_TRIGGERED
from src.models.pipeline_config import PARTITION_MODE_SAME_PARTITION, PipelineConfig
from src.models.process_result import OUTCOME_TRIGGERED


def _cfg(dag_id: str = "deai05_movie_analytics_demo") -> AirflowTriggerConfig:
    return AirflowTriggerConfig(
        base_url="http://127.0.0.1:8081",
        username="airflow",
        password="secret-demo-password",
        dag_id=dag_id,
        dag_mapping={"movie_analytics": dag_id},
        timeout_seconds=5.0,
    )


class TestAirflowConfigAndSecrets(unittest.TestCase):
    """Validate configuration rules and secret redaction."""

    def test_rejects_embedded_url_credentials_and_redacts_password_in_repr(self) -> None:
        with self.assertRaises(AirflowConfigurationError) as ctx:
            AirflowTriggerConfig(
                base_url="http://admin:supersecret@127.0.0.1:8081",
                username="admin",
                password="pw",
                dag_id="demo",
            )
        self.assertNotIn("supersecret", str(ctx.exception))

        cfg = _cfg()
        self.assertNotIn("secret-demo-password", repr(cfg))
        self.assertNotIn("airflow", repr(cfg))


class TestAirflowTriggerAdapterMockedHttp(unittest.TestCase):
    """Deterministic HTTP-transport unit tests for Airflow REST API v1 contract."""

    def test_1_to_4_endpoint_request_body_stable_run_id_and_success(self) -> None:
        calls = []

        def transport(method, url, headers, body, timeout):
            parsed_body = json.loads(body.decode("utf-8")) if body else None
            calls.append((method, url, headers, parsed_body, timeout))
            if method == "GET" and url.endswith("/api/v1/dags/deai05_movie_analytics_demo"):
                return 200, {"dag_id": "deai05_movie_analytics_demo", "is_paused": False}
            if method == "POST" and url.endswith("/api/v1/dags/deai05_movie_analytics_demo/dagRuns"):
                return 200, {
                    "dag_id": "deai05_movie_analytics_demo",
                    "dag_run_id": parsed_body["dag_run_id"],
                    "state": "queued",
                    "conf": parsed_body["conf"],
                }
            raise AssertionError(f"Unexpected call {method} {url}")

        adapter = AirflowTriggerAdapter(_cfg(), transport=transport)
        out = adapter.trigger(
            "movie_analytics",
            "run_abc123",
            {"users": "v1", "ratings": "v2"},
            partition_key="2026-11-26",
            trigger_key="tk_999",
        )
        self.assertIn("AIRFLOW_DAG_RUN_TRIGGERED", out)
        self.assertIn("dag_run_id=run_abc123", out)
        self.assertEqual(len(calls), 2)

        post_method, post_url, headers, post_body, post_timeout = calls[1]
        self.assertEqual(post_method, "POST")
        self.assertEqual(post_url, "http://127.0.0.1:8081/api/v1/dags/deai05_movie_analytics_demo/dagRuns")
        self.assertEqual(post_timeout, 5.0)
        self.assertTrue(headers["Authorization"].startswith("Basic "))
        self.assertEqual(post_body["dag_run_id"], "run_abc123")
        self.assertEqual(
            post_body["conf"],
            {
                "pipeline_name": "movie_analytics",
                "logical_run_id": "run_abc123",
                "dataset_versions": {"ratings": "v2", "users": "v1"},
                "partition_key": "2026-11-26",
                "trigger_key": "tk_999",
            },
        )

    def test_5_conflict_409_with_matching_metadata_reconciles_idempotently(self) -> None:
        expected_conf = AirflowTriggerAdapter.build_expected_conf(
            "movie_analytics",
            "run_same_01",
            {"ratings": "v1", "users": "v1"},
            partition_key=None,
            trigger_key="tk_1",
        )

        def transport(method, url, headers, body, timeout):
            if method == "GET" and url.endswith("/dags/deai05_movie_analytics_demo"):
                return 200, {"dag_id": "deai05_movie_analytics_demo", "is_paused": False}
            if method == "POST":
                return 409, {"title": "Conflict", "status": 409}
            if method == "GET" and url.endswith("/dagRuns/run_same_01"):
                return 200, {
                    "dag_id": "deai05_movie_analytics_demo",
                    "dag_run_id": "run_same_01",
                    "state": "running",
                    "conf": expected_conf,
                }
            raise AssertionError(f"Unexpected {method} {url}")

        adapter = AirflowTriggerAdapter(_cfg(), transport=transport)
        out = adapter.trigger(
            "movie_analytics",
            "run_same_01",
            {"ratings": "v1", "users": "v1"},
            trigger_key="tk_1",
        )
        self.assertTrue(out.startswith("AIRFLOW_DAG_RUN_RECONCILED"))
        self.assertTrue(adapter.last_result.reconciled_existing)

    def test_6_conflict_409_with_mismatched_metadata_raises_conflict_error(self) -> None:
        def transport(method, url, headers, body, timeout):
            if method == "GET" and url.endswith("/dags/deai05_movie_analytics_demo"):
                return 200, {"dag_id": "deai05_movie_analytics_demo", "is_paused": False}
            if method == "POST":
                return 409, {"title": "Conflict", "status": 409}
            if method == "GET" and url.endswith("/dagRuns/run_same_01"):
                return 200, {
                    "dag_id": "deai05_movie_analytics_demo",
                    "dag_run_id": "run_same_01",
                    "state": "success",
                    "conf": {
                        "pipeline_name": "movie_analytics",
                        "logical_run_id": "run_same_01",
                        "dataset_versions": {"ratings": "v999", "users": "v1"},
                        "partition_key": None,
                        "trigger_key": "tk_other",
                    },
                }
            raise AssertionError(f"Unexpected {method} {url}")

        adapter = AirflowTriggerAdapter(_cfg(), transport=transport)
        with self.assertRaises(AirflowMetadataConflictError):
            adapter.trigger(
                "movie_analytics",
                "run_same_01",
                {"ratings": "v1", "users": "v1"},
                trigger_key="tk_1",
            )

    def test_7_timeout_reconciles_when_created_else_fails_safely(self) -> None:
        expected_conf = AirflowTriggerAdapter.build_expected_conf(
            "movie_analytics", "run_to_1", {"ratings": "v1"}
        )

        # Case A: POST times out after Airflow accepted run -> GET confirms creation
        def transport_created(method, url, headers, body, timeout):
            if method == "GET" and url.endswith("/dags/deai05_movie_analytics_demo"):
                return 200, {"dag_id": "deai05_movie_analytics_demo", "is_paused": False}
            if method == "POST":
                raise AirflowDispatchTimeoutError("Timed out reading response")
            if method == "GET" and url.endswith("/dagRuns/run_to_1"):
                return 200, {
                    "dag_id": "deai05_movie_analytics_demo",
                    "dag_run_id": "run_to_1",
                    "state": "queued",
                    "conf": expected_conf,
                }
            raise AssertionError(f"Unexpected {method} {url}")

        adapter_ok = AirflowTriggerAdapter(_cfg(), transport=transport_created)
        out = adapter_ok.trigger("movie_analytics", "run_to_1", {"ratings": "v1"})
        self.assertIn("AIRFLOW_DAG_RUN_RECONCILED", out)

        # Case B: POST times out and GET returns 404 (not created) -> raises TimeoutError
        def transport_not_created(method, url, headers, body, timeout):
            if method == "GET" and url.endswith("/dags/deai05_movie_analytics_demo"):
                return 200, {"dag_id": "deai05_movie_analytics_demo", "is_paused": False}
            if method == "POST":
                raise AirflowDispatchTimeoutError("Timed out connecting")
            if method == "GET" and url.endswith("/dagRuns/run_to_2"):
                return 404, {"title": "Not Found"}
            raise AssertionError(f"Unexpected {method} {url}")

        adapter_fail = AirflowTriggerAdapter(_cfg(), transport=transport_not_created)
        with self.assertRaises(AirflowDispatchTimeoutError):
            adapter_fail.trigger("movie_analytics", "run_to_2", {"ratings": "v1"})

    def test_8_auth_unknown_and_paused_dag_failures_redact_secrets(self) -> None:
        def auth_fail(method, url, headers, body, timeout):
            return 401, {"title": "Unauthorized"}

        with self.assertRaises(AirflowAuthenticationError) as ctx_auth:
            AirflowTriggerAdapter(_cfg(), transport=auth_fail).trigger(
                "movie_analytics", "r1", {"ratings": "v1"}
            )
        self.assertNotIn("secret-demo-password", str(ctx_auth.exception))

        def missing_dag(method, url, headers, body, timeout):
            return 404, {"title": "DAG not found"}

        with self.assertRaises(AirflowDagNotFoundError):
            AirflowTriggerAdapter(_cfg(), transport=missing_dag).trigger(
                "movie_analytics", "r1", {"ratings": "v1"}
            )

        def paused_dag(method, url, headers, body, timeout):
            return 200, {"dag_id": "deai05_movie_analytics_demo", "is_paused": True}

        with self.assertRaises(AirflowPausedDagError):
            AirflowTriggerAdapter(_cfg(), transport=paused_dag).trigger(
                "movie_analytics", "r1", {"ratings": "v1"}
            )

    def test_9_to_12_orchestrator_pending_recovery_concurrent_reconcile_and_legacy_compat(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            state_dir = Path(tmp)
            cfg = PipelineConfig(
                pipeline_name="movie_analytics",
                required_datasets=frozenset(["ratings", "users"]),
                partition_mode=PARTITION_MODE_SAME_PARTITION,
            )

            # First dispatch fails (Airflow unavailable) -> PENDING run persisted cleanly
            def down_transport(method, url, headers, body, timeout):
                raise AirflowUnavailableError("Connection refused")

            adapter_down = AirflowTriggerAdapter(_cfg(), transport=down_transport)
            orch1 = Orchestrator(cfg, state_dir=state_dir, pipeline_trigger=adapter_down)
            orch1.process(make_event("ratings", "v1", sequence=1, partition_key="2026-11-26"))
            with self.assertRaises(AirflowUnavailableError):
                orch1.process(make_event("users", "v1", sequence=1, partition_key="2026-11-26"))

            runs = orch1.run_registry.all_runs
            self.assertEqual(len(runs), 1)
            self.assertEqual(runs[0].status, RUN_STATUS_PENDING)
            stable_run_id = runs[0].run_id
            stable_trigger_key = orch1.run_registry.get_trigger_key_for_run(stable_run_id)

            # Concurrent Airflow mock store: 2 concurrent triggers with same run_id resolve to 1 run
            lock = threading.Lock()
            airflow_runs = {}
            posted_count = 0

            def concurrent_transport(method, url, headers, body, timeout):
                nonlocal posted_count
                if method == "GET" and url.endswith("/dags/deai05_movie_analytics_demo"):
                    return 200, {"dag_id": "deai05_movie_analytics_demo", "is_paused": False}
                if method == "POST":
                    payload = json.loads(body.decode("utf-8"))
                    dr_id = payload["dag_run_id"]
                    with lock:
                        posted_count += 1
                        if dr_id in airflow_runs:
                            return 409, {"title": "Already exists"}
                        rec = {
                            "dag_id": "deai05_movie_analytics_demo",
                            "dag_run_id": dr_id,
                            "state": "queued",
                            "conf": payload["conf"],
                        }
                        airflow_runs[dr_id] = rec
                        return 200, rec
                if method == "GET" and "/dagRuns/" in url:
                    dr_id = url.rsplit("/", 1)[-1]
                    with lock:
                        rec = airflow_runs.get(dr_id)
                    if rec is None:
                        return 404, {"title": "Not found"}
                    return 200, rec
                raise AssertionError(f"Unexpected {method} {url}")

            adapter_live = AirflowTriggerAdapter(_cfg(), transport=concurrent_transport)
            gate = threading.Barrier(2, timeout=5.0)

            def _concurrent_call():
                gate.wait()
                return adapter_live.trigger(
                    "movie_analytics",
                    stable_run_id,
                    {"ratings": "v1", "users": "v1"},
                    partition_key="2026-11-26",
                    trigger_key=stable_trigger_key,
                )

            with ThreadPoolExecutor(max_workers=2) as pool:
                f1 = pool.submit(_concurrent_call)
                f2 = pool.submit(_concurrent_call)
                r1 = f1.result(timeout=10.0)
                r2 = f2.result(timeout=10.0)

            self.assertEqual(len(airflow_runs), 1)
            self.assertIn(stable_run_id, airflow_runs)
            self.assertEqual(sorted([r1.split(":")[0], r2.split(":")[0]]), [
                "AIRFLOW_DAG_RUN_RECONCILED",
                "AIRFLOW_DAG_RUN_TRIGGERED",
            ])

            # Startup recovery reconciles PENDING run via GET/reconcile preserving stable run_id
            orch2 = Orchestrator(cfg, state_dir=state_dir, pipeline_trigger=adapter_live)
            self.assertEqual(len(orch2.run_registry.all_runs), 1)
            self.assertEqual(orch2.run_registry.all_runs[0].run_id, stable_run_id)
            self.assertEqual(orch2.run_registry.all_runs[0].status, RUN_STATUS_TRIGGERED)

        # Simulated default adapter backward compatibility untouched
        with tempfile.TemporaryDirectory() as tmp_sim:
            sim_cfg = PipelineConfig(
                pipeline_name="movie_sim",
                required_datasets=frozenset(["ratings"]),
                trigger_condition="ALL",
            )
            orch_sim = Orchestrator(sim_cfg, state_dir=Path(tmp_sim))
            sim_res = orch_sim.process(make_event("ratings", "v1", sequence=1))
            self.assertEqual(sim_res.outcome, OUTCOME_TRIGGERED)
            self.assertEqual(sim_res.pipeline_trigger_result, "SIMULATED_PIPELINE_TRIGGER")


if __name__ == "__main__":
    unittest.main()
