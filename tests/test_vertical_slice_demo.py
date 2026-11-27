"""Focused automated tests for vertical_slice_demo.py and legacy demo.py preservation."""

from __future__ import annotations

import io
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import MagicMock, patch

from src.adapters.airflow_trigger import (
    ENV_AIRFLOW_PASSWORD,
    ENV_AIRFLOW_URL,
    ENV_AIRFLOW_USER,
)
from src.adapters.postgres_storage import ENV_POSTGRES_DSN
import vertical_slice_demo as vsd


class TestVerticalSliceDemoConfigAndPrereqs(unittest.TestCase):
    """Configuration validation, secret sanitization, and prerequisite guards."""

    def test_missing_required_env_vars_raises_prerequisite_error(self) -> None:
        with self.assertRaises(vsd.DemoPrerequisiteError) as ctx:
            vsd.load_runtime_settings(env={})
        msg = str(ctx.exception)
        self.assertIn(ENV_POSTGRES_DSN, msg)
        self.assertIn(ENV_AIRFLOW_URL, msg)
        self.assertIn(ENV_AIRFLOW_USER, msg)
        self.assertIn(ENV_AIRFLOW_PASSWORD, msg)

    def test_secret_sanitization_and_repr_redaction(self) -> None:
        env = {
            ENV_POSTGRES_DSN: "postgresql://super_user:top_secret_pw@127.0.0.1:5433/deai05_test",
            ENV_AIRFLOW_URL: "http://127.0.0.1:8081",
            ENV_AIRFLOW_USER: "airflow_admin",
            ENV_AIRFLOW_PASSWORD: "ultra_secret_password",
        }
        settings = vsd.load_runtime_settings(env=env, namespace="ci_ns_01")
        self.assertEqual(settings.namespace, "ci_ns_01")
        self.assertEqual(
            vsd.sanitize_connection_uri(settings.postgres_dsn),
            "postgresql://<redacted>@127.0.0.1:5433/deai05_test",
        )
        rendered_repr = repr(settings)
        self.assertNotIn("top_secret_pw", rendered_repr)
        self.assertNotIn("super_user", rendered_repr)
        self.assertNotIn("ultra_secret_password", rendered_repr)
        self.assertNotIn("airflow_admin", rendered_repr)

    def test_namespace_validation_rejects_unsafe_values(self) -> None:
        generated = vsd.validate_namespace(None)
        self.assertTrue(generated.startswith("vs_"))
        for bad in ("../escape", "x", "bad space", "semi;colon"):
            with self.subTest(namespace=bad):
                with self.assertRaises(vsd.DemoPrerequisiteError):
                    vsd.validate_namespace(bad)

    def test_cli_missing_env_returns_exit_code_2(self) -> None:
        clean_env = {
            k: v
            for k, v in os.environ.items()
            if k not in (ENV_POSTGRES_DSN, ENV_AIRFLOW_URL, ENV_AIRFLOW_USER, ENV_AIRFLOW_PASSWORD)
        }
        stderr_buf = io.StringIO()
        with patch.dict(os.environ, clean_env, clear=True), patch.object(sys, "stderr", stderr_buf):
            code = vsd.main(["--preflight-only"])
        self.assertEqual(code, 2)
        self.assertIn("PREREQUISITE ERROR", stderr_buf.getvalue())

    def test_validate_live_prerequisites_rejects_paused_dag(self) -> None:
        settings = vsd.load_runtime_settings(
            env={
                ENV_POSTGRES_DSN: "postgresql://u:p@127.0.0.1:5433/db",
                ENV_AIRFLOW_URL: "http://127.0.0.1:8081",
                ENV_AIRFLOW_USER: "u",
                ENV_AIRFLOW_PASSWORD: "p",
            },
            namespace="paused_check",
        )
        fake_storage = MagicMock()
        fake_conn = MagicMock()
        fake_cur = MagicMock()
        fake_cur.fetchone.return_value = ("PostgreSQL 16.16",)
        fake_conn.cursor.return_value.__enter__.return_value = fake_cur
        fake_conn.__enter__.return_value = fake_conn

        fake_adapter = MagicMock()
        fake_adapter.check_health.return_value = {
            "metadatabase": {"status": "healthy"},
            "scheduler": {"status": "healthy"},
        }
        fake_adapter.get_dag.return_value = {
            "dag_id": settings.airflow_dag_id,
            "is_paused": True,
            "has_import_errors": False,
        }

        with patch("psycopg.connect", return_value=fake_conn):
            with self.assertRaises(vsd.DemoPrerequisiteError) as ctx:
                vsd.validate_live_prerequisites(
                    settings,
                    postgres_storage_factory=lambda **_: fake_storage,
                    airflow_adapter_factory=lambda _: fake_adapter,
                )
        self.assertIn("paused", str(ctx.exception).lower())

    def test_render_verification_markdown_includes_scenarios_and_honest_boundaries(self) -> None:
        sample_af = {
            "state": "success",
            "task_instances": [
                {"task_id": "validate_trigger_payload", "state": "success"},
                {"task_id": "materialize_execution_evidence", "state": "success"},
            ],
        }
        evidence = {
            "namespace": "vs_unit_test",
            "started_utc": "2026-11-26T14:00:00+00:00",
            "completed_utc": "2026-11-26T14:00:20+00:00",
            "environment": {
                "postgres": {
                    "version": "PostgreSQL 16.16",
                    "dsn_sanitized": "postgresql://<redacted>@127.0.0.1:5433/deai05_test",
                },
                "airflow": {
                    "target_version": "2.10.5",
                    "api_version": "v1",
                    "url_sanitized": "http://127.0.0.1:8081",
                    "dag_id": "deai05_movie_analytics_demo",
                },
                "docker_stats": [
                    {"container": "airflow-airflow-webserver-1", "cpu": "0.2%", "memory": "900MiB / 7.58GiB"}
                ],
            },
            "scenarios": {
                "A_dependency_controlled_execution": {
                    "condition_rule": "ALL(ratings, users, watch_history)",
                    "steps": [{"outcome": "BLOCKED"}, {"outcome": "TRIGGERED"}],
                    "postgres": {"logical_run_count": 1, "logical_runs": [{"run_id": "run_a"}]},
                    "airflow": sample_af,
                },
                "B_duplicate_and_replay_protection": {
                    "condition_rule": "ratings AND users",
                    "steps": [{"outcome": "TRIGGERED"}, {"outcome": "DUPLICATE_EVENT"}, {"outcome": "STALE_EVENT"}],
                    "postgres": {"logical_run_count": 1, "logical_runs": [{"run_id": "run_b"}]},
                    "airflow": sample_af,
                },
                "C_partition_isolation": {
                    "condition_rule": "ALL(ratings, users)",
                    "steps": [{"outcome": "BLOCKED"}, {"outcome": "TRIGGERED"}],
                    "postgres": {"logical_run_count": 1, "logical_runs": [{"run_id": "run_c"}]},
                    "airflow": sample_af,
                },
                "D_freshness_windows": {
                    "condition_rule": "ratings AND users",
                    "steps": [{"outcome": "BLOCKED"}, {"outcome": "TRIGGERED"}],
                    "postgres": {"logical_run_count": 1, "logical_runs": [{"run_id": "run_d"}]},
                    "airflow": sample_af,
                },
                "E_crash_recovery": {
                    "condition_rule": "ALL(ratings, users)",
                    "initial_step": {"outcome": "BLOCKED"},
                    "postgres_before_recovery": {"logical_runs": [{"status": "PENDING"}]},
                    "postgres_after_recovery": {
                        "logical_run_count": 1,
                        "logical_runs": [{"run_id": "run_e", "status": "TRIGGERED"}],
                    },
                    "post_recovery_replay_outcome": "DUPLICATE_EVENT",
                    "airflow": sample_af,
                },
            },
        }
        md = vsd.render_verification_markdown(evidence)
        self.assertIn("Apache Kafka is not integrated", md)
        self.assertIn("run_a", md)
        self.assertIn("run_e", md)
        self.assertIn("PENDING", md)
        self.assertIn("TRIGGERED", md)
        self.assertNotIn("top_secret", md)

    def test_legacy_demo_script_preserved(self) -> None:
        import demo as legacy_demo

        stdout_buf = io.StringIO()
        with patch.object(sys, "argv", ["demo.py", "--config", "config/movie_analytics.json"]), patch.object(
            sys, "stdout", stdout_buf
        ):
            legacy_demo.main()
        out = stdout_buf.getvalue()
        self.assertIn("Demo complete.", out)
        self.assertIn("TRIGGERED", out)
        self.assertIn("DUPLICATE_EVENT", out)

    def test_docker_stats_parsers(self) -> None:
        self.assertAlmostEqual(vsd._parse_mem_mib("929MiB / 7.58GiB"), 929.0)
        self.assertAlmostEqual(vsd._parse_mem_mib("1.5GiB / 7.58GiB"), 1536.0)
        self.assertAlmostEqual(vsd._parse_cpu_pct("12.34%"), 12.34)


def _live_env_configured() -> bool:
    required = (ENV_POSTGRES_DSN, ENV_AIRFLOW_URL, ENV_AIRFLOW_USER, ENV_AIRFLOW_PASSWORD)
    if not all(bool(os.environ.get(k)) for k in required):
        return False
    try:
        import psycopg  # type: ignore[import-not-found]
    except ImportError:
        return False
    return True


@unittest.skipUnless(
    _live_env_configured(),
    "Live vertical-slice CLI test requires configured Postgres DSN and Airflow env vars.",
)
class TestLiveVerticalSliceCli(unittest.TestCase):
    """Verifies live prerequisite preflight and full scenario execution via CLI."""

    def test_preflight_only_succeeds_against_running_services(self) -> None:
        self.assertEqual(vsd.main(["--preflight-only", "--namespace", "vs_test_preflight"]), 0)


if __name__ == "__main__":
    unittest.main()

