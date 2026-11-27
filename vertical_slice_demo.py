"""DEAI-05 Reproducible End-to-End Vertical Slice & Semester VII Demonstration.

Executes Scenarios A–E end-to-end against real PostgreSQL persistence and a real
Apache Airflow 2.10.5 Docker Compose REST API stack while keeping legacy ``demo.py``
completely untouched:

  Scenario A — Dependency-controlled execution (ALL-equivalent rule over movie_analytics datasets)
  Scenario B — Duplicate and stale-sequence replay protection
  Scenario C — Partition isolation (SAME_PARTITION mode)
  Scenario D — Freshness window expiration diagnostics and qualifying fresh recovery
  Scenario E — Non-destructive dispatch outage -> PostgreSQL PENDING -> Airflow recovery

All credentials come from environment variables; no credentials or secrets are
hardcoded or emitted into console output or generated reports. Every run uses a
unique pipeline namespace so repeated executions never mutate or delete prior
PostgreSQL rows, Docker volumes, or Airflow DAG-run history.
"""

from __future__ import annotations

import argparse
from contextlib import nullcontext
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Sequence
from unittest.mock import patch
import urllib.parse
import uuid

# Ensure stdout handles UTF-8 reliably on Windows consoles.
if sys.stdout.encoding and sys.stdout.encoding.lower() not in ("utf-8", "utf8"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

from src.adapters.airflow_trigger import (
    AIRFLOW_API_VERSION,
    AIRFLOW_TARGET_VERSION,
    AirflowTriggerAdapter,
    AirflowTriggerConfig,
    AirflowTriggerError,
    AirflowUnavailableError,
    ENV_AIRFLOW_DAG_ID,
    ENV_AIRFLOW_PASSWORD,
    ENV_AIRFLOW_URL,
    ENV_AIRFLOW_USER,
)
from src.adapters.event_simulator import make_event
from src.adapters.postgres_storage import ENV_POSTGRES_DSN, PostgresStorage
from src.baselines.benchmark_runner import compute_distribution_stats
from src.engine.config_loader import load_pipeline_config
from src.engine.grammar.evaluator import evaluate_config_rule
from src.engine.orchestrator import (
    Orchestrator,
    RECOVERY_KIND_PENDING_RUN,
    RECOVERY_STATUS_RECOVERED,
)
from src.engine.storage import atomic_replace_with_retry
from src.models.dataset_event import DatasetEvent
from src.models.logical_run import RUN_STATUS_PENDING, RUN_STATUS_TRIGGERED
from src.models.pipeline_config import PARTITION_MODE_SAME_PARTITION, PipelineConfig
from src.models.process_result import (
    OUTCOME_BLOCKED,
    OUTCOME_DUPLICATE_EVENT,
    OUTCOME_STALE_EVENT,
    OUTCOME_TRIGGERED,
    ProcessResult,
)


DEFAULT_DEMO_DAG_ID = "deai05_movie_analytics_demo"
DEFAULT_CONFIG_PATH = Path("config/movie_analytics.json")
DEFAULT_JSON_REPORT_PATH = Path("reports/vertical_slice_evidence.json")
DEFAULT_MD_REPORT_PATH = Path("reports/vertical_slice_verification.md")
DEFAULT_LIVE_KPIS_PATH = Path("reports/live_vertical_slice_kpis.json")
_NAMESPACE_RE = re.compile(r"^[A-Za-z0-9_-]{3,40}$")


class DemoPrerequisiteError(RuntimeError):
    """Raised when required environment variables, dependencies, or services are not ready."""


@dataclass(frozen=True)
class DemoRuntimeSettings:
    """Validated runtime environment configuration (passwords marked repr=False)."""

    postgres_dsn: str
    airflow_url: str
    airflow_user: str
    airflow_password: str
    airflow_dag_id: str
    namespace: str
    poll_timeout_seconds: float
    poll_interval_seconds: float
    json_report_path: Path
    md_report_path: Path

    def __repr__(self) -> str:
        return (
            f"DemoRuntimeSettings(postgres_dsn={sanitize_connection_uri(self.postgres_dsn)!r}, "
            f"airflow_url={sanitize_connection_uri(self.airflow_url)!r}, "
            f"airflow_user='<redacted>', airflow_password='<redacted>', "
            f"airflow_dag_id={self.airflow_dag_id!r}, namespace={self.namespace!r})"
        )


def sanitize_connection_uri(uri: str) -> str:
    """Redact userinfo credentials from PostgreSQL DSNs or HTTP URLs for logs/reports."""
    try:
        parsed = urllib.parse.urlsplit(uri.strip())
        if parsed.scheme and parsed.netloc:
            host = parsed.hostname or ""
            port = f":{parsed.port}" if parsed.port is not None else ""
            if parsed.username is not None or parsed.password is not None:
                netloc = f"<redacted>@{host}{port}"
            else:
                netloc = f"{host}{port}"
            return urllib.parse.urlunsplit((parsed.scheme, netloc, parsed.path, "", ""))
    except Exception:
        pass
    return "<redacted-uri>"


def validate_namespace(namespace: Optional[str]) -> str:
    """Return a validated unique namespace prefix safe for SQL/Airflow identifiers."""
    if namespace is None:
        stamp = datetime.now(tz=timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        return f"vs_{stamp}_{uuid.uuid4().hex[:6]}"
    cleaned = namespace.strip()
    if not _NAMESPACE_RE.fullmatch(cleaned):
        raise DemoPrerequisiteError(
            f"Invalid --namespace {namespace!r}. Use 3–40 characters matching [A-Za-z0-9_-]."
        )
    return cleaned


def load_runtime_settings(
    *,
    env: Optional[Mapping[str, str]] = None,
    namespace: Optional[str] = None,
    poll_timeout_seconds: float = 90.0,
    poll_interval_seconds: float = 2.0,
    json_report_path: Path = DEFAULT_JSON_REPORT_PATH,
    md_report_path: Path = DEFAULT_MD_REPORT_PATH,
) -> DemoRuntimeSettings:
    """Validate required environment variables without hardcoding credentials."""
    source_env = os.environ if env is None else env
    missing = [
        var
        for var in (
            ENV_POSTGRES_DSN,
            ENV_AIRFLOW_URL,
            ENV_AIRFLOW_USER,
            ENV_AIRFLOW_PASSWORD,
        )
        if not str(source_env.get(var, "")).strip()
    ]
    if missing:
        raise DemoPrerequisiteError(
            "Missing required environment variable(s): "
            + ", ".join(missing)
            + ". Set DEAI05_POSTGRES_DSN, DEAI05_AIRFLOW_URL, DEAI05_AIRFLOW_USER, "
            "and DEAI05_AIRFLOW_PASSWORD before running vertical_slice_demo.py."
        )

    try:
        import psycopg  # noqa: F401
    except ImportError as exc:
        raise DemoPrerequisiteError(
            "Python package 'psycopg' is not installed in the active environment. "
            "Activate .venv or install requirements-postgres.txt."
        ) from exc

    dag_id = str(source_env.get(ENV_AIRFLOW_DAG_ID, DEFAULT_DEMO_DAG_ID)).strip()
    if not dag_id:
        raise DemoPrerequisiteError(f"{ENV_AIRFLOW_DAG_ID} cannot be blank.")

    if poll_timeout_seconds <= 0 or poll_interval_seconds <= 0:
        raise DemoPrerequisiteError("Polling timeout and interval must be positive numbers.")

    return DemoRuntimeSettings(
        postgres_dsn=str(source_env[ENV_POSTGRES_DSN]).strip(),
        airflow_url=str(source_env[ENV_AIRFLOW_URL]).strip(),
        airflow_user=str(source_env[ENV_AIRFLOW_USER]).strip(),
        airflow_password=str(source_env[ENV_AIRFLOW_PASSWORD]),
        airflow_dag_id=dag_id,
        namespace=validate_namespace(namespace),
        poll_timeout_seconds=float(poll_timeout_seconds),
        poll_interval_seconds=float(poll_interval_seconds),
        json_report_path=json_report_path,
        md_report_path=md_report_path,
    )


def _atomic_write_text(path: Path, content: str) -> None:
    """Write text atomically to avoid partially written report artifacts."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        atomic_replace_with_retry(tmp_name, path)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def _scenario_pipeline_names(namespace: str) -> Dict[str, str]:
    return {
        "A": f"{namespace}_scen_a_dependency",
        "B": f"{namespace}_scen_b_replay",
        "C": f"{namespace}_scen_c_partition",
        "D": f"{namespace}_scen_d_freshness",
        "E": f"{namespace}_scen_e_recovery",
    }


def _collect_docker_stats() -> List[Dict[str, str]]:
    """Best-effort sanitized Docker resource snapshot (returns empty list if unavailable)."""
    try:
        proc = subprocess.run(
            [
                "docker",
                "stats",
                "--no-stream",
                "--format",
                "{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}",
            ],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return []
    if proc.returncode != 0:
        return []
    rows: List[Dict[str, str]] = []
    for line in proc.stdout.splitlines():
        parts = [p.strip() for p in line.split("|")]
        if len(parts) == 3 and parts[0]:
            name = parts[0]
            if "airflow" in name.lower() or "deai05" in name.lower():
                rows.append({"container": name, "cpu": parts[1], "memory": parts[2]})
    return rows


def validate_live_prerequisites(
    settings: DemoRuntimeSettings,
    *,
    base_config_path: Path = DEFAULT_CONFIG_PATH,
    postgres_storage_factory: Callable[..., PostgresStorage] = PostgresStorage,
    airflow_adapter_factory: Callable[[AirflowTriggerConfig], AirflowTriggerAdapter] = AirflowTriggerAdapter,
) -> Dict[str, Any]:
    """Verify PostgreSQL connectivity/schema, Airflow health, demo DAG, and base config."""
    import psycopg  # type: ignore[import-not-found]

    repo_cfg = load_pipeline_config(base_config_path)

    # 1. PostgreSQL live check + idempotent non-destructive schema ensure
    try:
        storage = postgres_storage_factory(dsn=settings.postgres_dsn, auto_initialize_schema=True)
        storage.initialize_schema()
        with psycopg.connect(settings.postgres_dsn) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT version()")
                pg_version = str(cur.fetchone()[0])
    except Exception as exc:
        raise DemoPrerequisiteError(
            f"PostgreSQL prerequisite check failed for {sanitize_connection_uri(settings.postgres_dsn)}: "
            f"{type(exc).__name__}: {exc}"
        ) from exc

    # 2. Airflow REST API health + demo DAG readiness check
    dag_map = {
        pname: settings.airflow_dag_id
        for pname in _scenario_pipeline_names(settings.namespace).values()
    }
    airflow_cfg = AirflowTriggerConfig(
        base_url=settings.airflow_url,
        username=settings.airflow_user,
        password=settings.airflow_password,
        dag_id=settings.airflow_dag_id,
        dag_mapping=dag_map,
        timeout_seconds=10.0,
    )
    adapter = airflow_adapter_factory(airflow_cfg)

    try:
        health = adapter.check_health()
    except AirflowTriggerError as exc:
        raise DemoPrerequisiteError(
            f"Airflow REST API health check failed at {sanitize_connection_uri(settings.airflow_url)}: {exc}"
        ) from exc

    metadb_status = str(health.get("metadatabase", {}).get("status", "")).lower()
    sched_status = str(health.get("scheduler", {}).get("status", "")).lower()
    if metadb_status != "healthy" or sched_status != "healthy":
        raise DemoPrerequisiteError(
            f"Airflow components are not healthy (metadatabase={metadb_status!r}, scheduler={sched_status!r})."
        )

    try:
        dag_info = adapter.get_dag(settings.airflow_dag_id)
    except AirflowTriggerError as exc:
        raise DemoPrerequisiteError(
            f"Airflow demo DAG '{settings.airflow_dag_id}' lookup failed: {exc}"
        ) from exc

    if bool(dag_info.get("is_paused", False)):
        raise DemoPrerequisiteError(
            f"Airflow DAG '{settings.airflow_dag_id}' is paused; unpause it before running the demo."
        )
    if bool(dag_info.get("has_import_errors", False)):
        raise DemoPrerequisiteError(
            f"Airflow DAG '{settings.airflow_dag_id}' reported import errors."
        )

    return {
        "repo_base_config": {
            "path": str(base_config_path),
            "pipeline_name": repo_cfg.pipeline_name,
            "required_datasets": sorted(repo_cfg.required_datasets),
            "trigger_condition": repo_cfg.trigger_condition,
        },
        "postgres": {
            "dsn_sanitized": sanitize_connection_uri(settings.postgres_dsn),
            "version": pg_version,
        },
        "airflow": {
            "url_sanitized": sanitize_connection_uri(settings.airflow_url),
            "target_version": AIRFLOW_TARGET_VERSION,
            "api_version": AIRFLOW_API_VERSION,
            "metadatabase_status": metadb_status,
            "scheduler_status": sched_status,
            "dag_id": dag_info.get("dag_id", settings.airflow_dag_id),
            "is_paused": bool(dag_info.get("is_paused", False)),
            "is_active": bool(dag_info.get("is_active", True)),
            "has_import_errors": bool(dag_info.get("has_import_errors", False)),
        },
        "docker_stats": _collect_docker_stats(),
    }


def _evaluate_rule_snapshot(
    config: PipelineConfig,
    orch: Orchestrator,
    *,
    partition_key: Optional[str] = None,
    evaluation_time: Optional[datetime] = None,
) -> Dict[str, Any]:
    """Capture standalone K3 rule evaluation diagnostics for reporting."""
    scoped = (
        orch.get_partition_states(partition_key)
        if config.is_partitioned
        else orch.states
    )
    res = evaluate_config_rule(
        config,
        scoped,
        evaluation_time=evaluation_time,
        partition_key=partition_key,
    )
    return {
        "rule": config.condition_rule or config.trigger_condition,
        "truth_value": res.truth_value.value,
        "true_datasets": list(res.true_datasets),
        "false_datasets": list(res.false_datasets),
        "unknown_datasets": list(res.unknown_datasets),
        "missing_datasets": list(res.missing_datasets),
        "expired_datasets": list(res.expired_datasets),
        "future_datasets": list(res.future_datasets),
        "evaluation_time": res.evaluation_time,
        "partition_key": res.partition_key,
        "diagnostic_summary": res.diagnostic_summary,
    }


def _summarize_step(
    label: str,
    event: DatasetEvent,
    result: ProcessResult,
    rule_eval: Dict[str, Any],
) -> Dict[str, Any]:
    """Build a structured telemetry record for one processed event step."""
    entry: Dict[str, Any] = {
        "step": label,
        "event": {
            "dataset_name": event.dataset_name,
            "version": event.version,
            "sequence": event.sequence,
            "partition_key": event.partition_key,
            "timestamp": event.timestamp,
            "event_id": event.event_id,
        },
        "outcome": result.outcome,
        "ordering_decision": (
            "ACCEPTED"
            if result.outcome in (OUTCOME_BLOCKED, OUTCOME_TRIGGERED)
            else result.outcome
        ),
        "processing_latency_ms": (
            round(result.processing_latency_ms, 3)
            if result.processing_latency_ms is not None
            else None
        ),
        "rule_evaluation": rule_eval,
    }
    if result.decision is not None:
        entry["decision"] = {
            "verdict": result.decision.verdict,
            "missing_datasets": list(result.decision.missing_datasets),
            "expired_datasets": list(result.decision.expired_datasets),
            "future_datasets": list(result.decision.future_datasets),
            "evaluation_time": result.decision.evaluation_time,
            "partition_key": result.decision.partition_key,
        }
    else:
        entry["decision"] = None

    if result.logical_run is not None:
        entry["logical_run"] = {
            "run_id": result.logical_run.run_id,
            "status": result.logical_run.status,
            "run_was_new": result.run_was_new,
            "partition_key": result.logical_run.partition_key,
            "trigger_versions": dict(sorted(result.logical_run.trigger_versions.items())),
        }
        entry["pipeline_trigger_result"] = result.pipeline_trigger_result
    else:
        entry["logical_run"] = None
        entry["pipeline_trigger_result"] = None

    return entry


def fetch_postgres_namespace_records(dsn: str, pipeline_name: str) -> Dict[str, Any]:
    """Read isolated PostgreSQL state and logical-run rows for a demo scenario."""
    import psycopg  # type: ignore[import-not-found]

    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT dataset_name, is_partitioned, partition_key, status,
                       version, accepted_sequence, last_updated, last_event_id
                FROM deai_dataset_states
                WHERE pipeline_name = %s
                ORDER BY dataset_name ASC, is_partitioned ASC, partition_key ASC
                """,
                (pipeline_name,),
            )
            state_rows = [
                {
                    "dataset_name": r[0],
                    "is_partitioned": bool(r[1]),
                    "partition_key": r[2] if r[1] else None,
                    "status": r[3],
                    "version": r[4],
                    "accepted_sequence": r[5],
                    "last_updated": r[6],
                    "last_event_id": r[7],
                }
                for r in cur.fetchall()
            ]
            cur.execute(
                """
                SELECT run_id, trigger_key, status, is_partitioned, partition_key,
                       trigger_versions_json, triggered_at
                FROM deai_logical_runs
                WHERE pipeline_name = %s
                ORDER BY created_seq ASC
                """,
                (pipeline_name,),
            )
            run_rows = [
                {
                    "run_id": r[0],
                    "trigger_key": r[1],
                    "status": r[2],
                    "is_partitioned": bool(r[3]),
                    "partition_key": r[4] if r[3] else None,
                    "trigger_versions": (
                        dict(r[5]) if isinstance(r[5], dict) else json.loads(r[5])
                    ),
                    "triggered_at": r[6],
                }
                for r in cur.fetchall()
            ]
    return {
        "pipeline_name": pipeline_name,
        "dataset_states": state_rows,
        "logical_runs": run_rows,
        "logical_run_count": len(run_rows),
    }


def wait_for_airflow_dag_execution(
    adapter: AirflowTriggerAdapter,
    dag_id: str,
    dag_run_id: str,
    *,
    timeout_seconds: float = 90.0,
    poll_interval_seconds: float = 2.0,
) -> Dict[str, Any]:
    """Poll Airflow REST API until the triggered DAG run finishes and capture task instances."""
    deadline = time.monotonic() + timeout_seconds
    last_record: Optional[Dict[str, Any]] = None
    while time.monotonic() < deadline:
        rec = adapter.get_dag_run(dag_id, dag_run_id)
        if rec is not None:
            last_record = rec
            state = str(rec.get("state", "")).lower()
            if state == "success":
                tasks = adapter.get_task_instances(dag_id, dag_run_id)
                return {
                    "dag_id": rec.get("dag_id", dag_id),
                    "dag_run_id": rec.get("dag_run_id", dag_run_id),
                    "state": rec.get("state"),
                    "conf": dict(rec.get("conf") or {}),
                    "start_date": rec.get("start_date"),
                    "end_date": rec.get("end_date"),
                    "task_instances": [
                        {
                            "task_id": t.get("task_id"),
                            "state": t.get("state"),
                            "duration_seconds": t.get("duration"),
                            "try_number": t.get("try_number"),
                        }
                        for t in sorted(tasks, key=lambda item: str(item.get("task_id", "")))
                    ],
                }
            if state == "failed":
                tasks = adapter.get_task_instances(dag_id, dag_run_id)
                raise RuntimeError(
                    f"Airflow DAG run '{dag_run_id}' FAILED: "
                    f"tasks={[{'task_id': t.get('task_id'), 'state': t.get('state')} for t in tasks]}"
                )
        time.sleep(poll_interval_seconds)

    raise TimeoutError(
        f"Timed out after {timeout_seconds}s waiting for Airflow DAG run '{dag_run_id}' "
        f"completion (last_record={last_record})."
    )


def _assert(condition: bool, message: str) -> None:
    if not condition:
        raise AssertionError(message)


def run_vertical_slice_scenarios(
    settings: DemoRuntimeSettings,
    *,
    prereq_info: Optional[Dict[str, Any]] = None,
    postgres_storage_factory: Callable[..., PostgresStorage] = PostgresStorage,
    airflow_adapter_factory: Callable[[AirflowTriggerConfig], AirflowTriggerAdapter] = AirflowTriggerAdapter,
    poll_fn: Callable[..., Dict[str, Any]] = wait_for_airflow_dag_execution,
    progress_cb: Optional[Callable[[str], None]] = None,
) -> Dict[str, Any]:
    """Execute Scenarios A–E end-to-end against PostgreSQL and Apache Airflow."""

    def _log(msg: str) -> None:
        if progress_cb is not None:
            progress_cb(msg)

    started_utc = datetime.now(tz=timezone.utc).isoformat()
    base_cfg = load_pipeline_config(DEFAULT_CONFIG_PATH)
    names = _scenario_pipeline_names(settings.namespace)

    airflow_cfg = AirflowTriggerConfig(
        base_url=settings.airflow_url,
        username=settings.airflow_user,
        password=settings.airflow_password,
        dag_id=settings.airflow_dag_id,
        dag_mapping={p: settings.airflow_dag_id for p in names.values()},
        timeout_seconds=10.0,
    )
    adapter = airflow_adapter_factory(airflow_cfg)

    scenarios: Dict[str, Any] = {}

    # ------------------------------------------------------------------
    # Scenario A — Dependency-controlled execution (ALL-equivalent rule)
    # ------------------------------------------------------------------
    _log("[Scenario A] Running dependency-controlled execution...")
    p_a = names["A"]
    cfg_a = PipelineConfig(
        pipeline_name=p_a,
        required_datasets=base_cfg.required_datasets,
        condition_rule="ALL(ratings, users, watch_history)",
    )
    orch_a = Orchestrator(
        cfg_a,
        storage=postgres_storage_factory(dsn=settings.postgres_dsn, auto_initialize_schema=True),
        pipeline_trigger=adapter,
    )
    a_steps = []
    for idx, ds_name in enumerate(("users", "watch_history", "ratings"), start=1):
        ev = make_event(ds_name, "v1", sequence=1)
        res = orch_a.process(ev)
        rule_ev = _evaluate_rule_snapshot(cfg_a, orch_a)
        a_steps.append(_summarize_step(f"A.{idx} deliver {ds_name}=v1", ev, res, rule_ev))

    _assert(a_steps[0]["outcome"] == OUTCOME_BLOCKED, "Scenario A step 1 must be BLOCKED.")
    _assert(
        a_steps[0]["decision"]["missing_datasets"] == ["ratings", "watch_history"],
        "Scenario A step 1 missing datasets mismatch.",
    )
    _assert(a_steps[1]["outcome"] == OUTCOME_BLOCKED, "Scenario A step 2 must be BLOCKED.")
    _assert(
        a_steps[1]["decision"]["missing_datasets"] == ["ratings"],
        "Scenario A step 2 missing datasets mismatch.",
    )
    _assert(a_steps[2]["outcome"] == OUTCOME_TRIGGERED, "Scenario A step 3 must TRIGGER.")
    _assert(a_steps[2]["logical_run"]["run_was_new"] is True, "Scenario A run must be new.")
    run_id_a = a_steps[2]["logical_run"]["run_id"]

    pg_a = fetch_postgres_namespace_records(settings.postgres_dsn, p_a)
    _assert(pg_a["logical_run_count"] == 1, "Scenario A must persist exactly 1 Postgres run.")
    _assert(pg_a["logical_runs"][0]["run_id"] == run_id_a, "Scenario A run_id mismatch.")
    _assert(
        pg_a["logical_runs"][0]["status"] == RUN_STATUS_TRIGGERED,
        "Scenario A Postgres run must be TRIGGERED.",
    )

    af_a = poll_fn(
        adapter,
        settings.airflow_dag_id,
        run_id_a,
        timeout_seconds=settings.poll_timeout_seconds,
        poll_interval_seconds=settings.poll_interval_seconds,
    )
    _assert(af_a["state"] == "success", "Scenario A Airflow DAG must complete with success.")
    _assert(
        all(t["state"] == "success" for t in af_a["task_instances"]) and len(af_a["task_instances"]) == 2,
        "Scenario A Airflow tasks must both succeed.",
    )
    scenarios["A_dependency_controlled_execution"] = {
        "pipeline_name": p_a,
        "condition_rule": cfg_a.condition_rule,
        "required_datasets": sorted(cfg_a.required_datasets),
        "steps": a_steps,
        "postgres": pg_a,
        "airflow": af_a,
    }

    # ------------------------------------------------------------------
    # Scenario B — Duplicate and replay protection
    # ------------------------------------------------------------------
    _log("[Scenario B] Running duplicate and stale-sequence replay protection...")
    p_b = names["B"]
    cfg_b = PipelineConfig(
        pipeline_name=p_b,
        required_datasets=frozenset(["ratings", "users"]),
        condition_rule="ratings AND users",
    )
    orch_b = Orchestrator(
        cfg_b,
        storage=postgres_storage_factory(dsn=settings.postgres_dsn, auto_initialize_schema=False),
        pipeline_trigger=adapter,
    )
    b_events = [
        ("B.1 deliver ratings=v2 (seq=2)", make_event("ratings", "v2", sequence=2)),
        ("B.2 deliver users=v2 (seq=2)", make_event("users", "v2", sequence=2)),
        ("B.3 redeliver users=v2 (seq=2, duplicate)", make_event("users", "v2", sequence=2)),
        ("B.4 older users=v1 (seq=1, stale)", make_event("users", "v1", sequence=1)),
        (
            "B.5 conflicting equal seq users=v999 (seq=2, stale)",
            make_event("users", "v999", sequence=2),
        ),
    ]
    b_steps = []
    for label, ev in b_events:
        res = orch_b.process(ev)
        rule_ev = _evaluate_rule_snapshot(cfg_b, orch_b)
        b_steps.append(_summarize_step(label, ev, res, rule_ev))

    _assert(b_steps[0]["outcome"] == OUTCOME_BLOCKED, "Scenario B step 1 must be BLOCKED.")
    _assert(b_steps[1]["outcome"] == OUTCOME_TRIGGERED, "Scenario B step 2 must TRIGGER.")
    _assert(b_steps[2]["outcome"] == OUTCOME_DUPLICATE_EVENT, "Scenario B step 3 must be DUPLICATE_EVENT.")
    _assert(b_steps[3]["outcome"] == OUTCOME_STALE_EVENT, "Scenario B step 4 must be STALE_EVENT.")
    _assert(b_steps[4]["outcome"] == OUTCOME_STALE_EVENT, "Scenario B step 5 must be STALE_EVENT.")

    run_id_b = b_steps[1]["logical_run"]["run_id"]
    pg_b = fetch_postgres_namespace_records(settings.postgres_dsn, p_b)
    _assert(pg_b["logical_run_count"] == 1, "Scenario B must persist exactly 1 run despite replays.")
    af_b = poll_fn(
        adapter,
        settings.airflow_dag_id,
        run_id_b,
        timeout_seconds=settings.poll_timeout_seconds,
        poll_interval_seconds=settings.poll_interval_seconds,
    )
    _assert(af_b["state"] == "success", "Scenario B Airflow DAG must succeed.")
    scenarios["B_duplicate_and_replay_protection"] = {
        "pipeline_name": p_b,
        "condition_rule": cfg_b.condition_rule,
        "steps": b_steps,
        "duplicate_run_count": 0,
        "postgres": pg_b,
        "airflow": af_b,
    }

    # ------------------------------------------------------------------
    # Scenario C — Partition isolation (SAME_PARTITION)
    # ------------------------------------------------------------------
    _log("[Scenario C] Running partition isolation...")
    p_c = names["C"]
    cfg_c = PipelineConfig(
        pipeline_name=p_c,
        required_datasets=frozenset(["ratings", "users"]),
        condition_rule="ALL(ratings, users)",
        partition_mode=PARTITION_MODE_SAME_PARTITION,
    )
    orch_c = Orchestrator(
        cfg_c,
        storage=postgres_storage_factory(dsn=settings.postgres_dsn, auto_initialize_schema=False),
        pipeline_trigger=adapter,
    )
    c_events = [
        (
            "C.1 ratings=v1 partition=2026-11-26",
            make_event("ratings", "v1", sequence=1, partition_key="2026-11-26"),
        ),
        (
            "C.2 users=v1 partition=2026-11-25 (cross-partition must remain BLOCKED)",
            make_event("users", "v1", sequence=1, partition_key="2026-11-25"),
        ),
        (
            "C.3 users=v1 partition=2026-11-26 (completes 2026-11-26)",
            make_event("users", "v1", sequence=1, partition_key="2026-11-26"),
        ),
    ]
    c_steps = []
    for label, ev in c_events:
        res = orch_c.process(ev)
        rule_ev = _evaluate_rule_snapshot(cfg_c, orch_c, partition_key=ev.partition_key)
        c_steps.append(_summarize_step(label, ev, res, rule_ev))

    _assert(c_steps[0]["outcome"] == OUTCOME_BLOCKED, "Scenario C step 1 must be BLOCKED.")
    _assert(c_steps[1]["outcome"] == OUTCOME_BLOCKED, "Scenario C cross-partition step must be BLOCKED.")
    _assert(
        c_steps[1]["decision"]["missing_datasets"] == ["ratings"],
        "Partition 2026-11-25 must still report missing ratings.",
    )
    _assert(c_steps[2]["outcome"] == OUTCOME_TRIGGERED, "Scenario C step 3 must TRIGGER.")
    _assert(
        c_steps[2]["logical_run"]["partition_key"] == "2026-11-26",
        "Scenario C run must target partition 2026-11-26.",
    )

    run_id_c = c_steps[2]["logical_run"]["run_id"]
    pg_c = fetch_postgres_namespace_records(settings.postgres_dsn, p_c)
    _assert(pg_c["logical_run_count"] == 1, "Scenario C must create exactly 1 partition run.")
    _assert(pg_c["logical_runs"][0]["partition_key"] == "2026-11-26", "Postgres partition mismatch.")
    af_c = poll_fn(
        adapter,
        settings.airflow_dag_id,
        run_id_c,
        timeout_seconds=settings.poll_timeout_seconds,
        poll_interval_seconds=settings.poll_interval_seconds,
    )
    _assert(af_c["conf"].get("partition_key") == "2026-11-26", "Airflow conf partition mismatch.")
    _assert(af_c["state"] == "success", "Scenario C Airflow DAG must succeed.")
    scenarios["C_partition_isolation"] = {
        "pipeline_name": p_c,
        "partition_mode": cfg_c.partition_mode,
        "condition_rule": cfg_c.condition_rule,
        "steps": c_steps,
        "postgres": pg_c,
        "airflow": af_c,
    }

    # ------------------------------------------------------------------
    # Scenario D — Freshness windows
    # ------------------------------------------------------------------
    _log("[Scenario D] Running freshness-window expiration & fresh update...")
    p_d = names["D"]
    eval_now = datetime.now(tz=timezone.utc).replace(microsecond=0)
    cfg_d = PipelineConfig(
        pipeline_name=p_d,
        required_datasets=frozenset(["ratings", "users"]),
        condition_rule="ratings AND users",
        freshness_windows_seconds={"ratings": 60.0, "users": 60.0},
    )
    orch_d = Orchestrator(
        cfg_d,
        storage=postgres_storage_factory(dsn=settings.postgres_dsn, auto_initialize_schema=False),
        clock=lambda: eval_now,
        pipeline_trigger=adapter,
    )
    d_events = [
        (
            "D.1 expired ratings=v1 (age=120s > 60s window)",
            make_event(
                "ratings",
                "v1",
                sequence=1,
                clock=lambda: (eval_now - timedelta(seconds=120)).isoformat(),
            ),
        ),
        (
            "D.2 fresh users=v1 (age=10s <= 60s window; blocked by expired ratings)",
            make_event(
                "users",
                "v1",
                sequence=1,
                clock=lambda: (eval_now - timedelta(seconds=10)).isoformat(),
            ),
        ),
        (
            "D.3 fresh ratings=v2 (age=5s <= 60s window; satisfies rule)",
            make_event(
                "ratings",
                "v2",
                sequence=2,
                clock=lambda: (eval_now - timedelta(seconds=5)).isoformat(),
            ),
        ),
    ]
    d_steps = []
    for label, ev in d_events:
        res = orch_d.process(ev)
        rule_ev = _evaluate_rule_snapshot(cfg_d, orch_d, evaluation_time=eval_now)
        d_steps.append(_summarize_step(label, ev, res, rule_ev))

    _assert(d_steps[0]["outcome"] == OUTCOME_BLOCKED, "Scenario D step 1 must be BLOCKED.")
    _assert(d_steps[0]["decision"]["expired_datasets"] == ["ratings"], "D.1 must diagnose expired ratings.")
    _assert(d_steps[1]["outcome"] == OUTCOME_BLOCKED, "Scenario D step 2 must remain BLOCKED.")
    _assert(d_steps[1]["decision"]["missing_datasets"] == [], "D.2 must have no missing datasets.")
    _assert(d_steps[1]["decision"]["expired_datasets"] == ["ratings"], "D.2 must diagnose expired ratings.")
    _assert(d_steps[2]["outcome"] == OUTCOME_TRIGGERED, "Scenario D step 3 must TRIGGER.")
    _assert(d_steps[2]["decision"]["expired_datasets"] == [], "D.3 must clear expired datasets.")

    run_id_d = d_steps[2]["logical_run"]["run_id"]
    pg_d = fetch_postgres_namespace_records(settings.postgres_dsn, p_d)
    _assert(pg_d["logical_run_count"] == 1, "Scenario D must create exactly 1 fresh run.")
    af_d = poll_fn(
        adapter,
        settings.airflow_dag_id,
        run_id_d,
        timeout_seconds=settings.poll_timeout_seconds,
        poll_interval_seconds=settings.poll_interval_seconds,
    )
    _assert(af_d["state"] == "success", "Scenario D Airflow DAG must succeed.")
    scenarios["D_freshness_windows"] = {
        "pipeline_name": p_d,
        "condition_rule": cfg_d.condition_rule,
        "freshness_windows_seconds": dict(cfg_d.freshness_windows_seconds or {}),
        "reference_evaluation_time": eval_now.isoformat(),
        "steps": d_steps,
        "postgres": pg_d,
        "airflow": af_d,
    }

    # ------------------------------------------------------------------
    # Scenario E — Crash / unavailability recovery (PENDING -> TRIGGERED)
    # ------------------------------------------------------------------
    _log("[Scenario E] Running controlled Airflow outage -> PostgreSQL PENDING -> recovery...")
    p_e = names["E"]
    cfg_e = PipelineConfig(
        pipeline_name=p_e,
        required_datasets=frozenset(["ratings", "users"]),
        condition_rule="ALL(ratings, users)",
    )
    failing_adapter = airflow_adapter_factory(airflow_cfg)
    ev_e1 = make_event("ratings", "v1", sequence=1)
    ev_e2 = make_event("users", "v1", sequence=1)

    with patch.object(
        failing_adapter,
        "_request_json",
        side_effect=AirflowUnavailableError("Injected temporary Airflow outage for Scenario E"),
    ):
        orch_e1 = Orchestrator(
            cfg_e,
            storage=postgres_storage_factory(dsn=settings.postgres_dsn, auto_initialize_schema=False),
            pipeline_trigger=failing_adapter,
        )
        res_e1 = orch_e1.process(ev_e1)
        rule_e1 = _evaluate_rule_snapshot(cfg_e, orch_e1)
        dispatch_error: Optional[str] = None
        try:
            orch_e1.process(ev_e2)
        except AirflowUnavailableError as exc:
            dispatch_error = f"{type(exc).__name__}: {exc}"

    _assert(res_e1.outcome == OUTCOME_BLOCKED, "Scenario E step 1 must be BLOCKED.")
    _assert(dispatch_error is not None, "Scenario E step 2 must raise AirflowUnavailableError during outage.")

    pg_e_pending = fetch_postgres_namespace_records(settings.postgres_dsn, p_e)
    _assert(pg_e_pending["logical_run_count"] == 1, "Scenario E must persist 1 PENDING run in Postgres.")
    pending_run_id = pg_e_pending["logical_runs"][0]["run_id"]
    _assert(
        pg_e_pending["logical_runs"][0]["status"] == RUN_STATUS_PENDING,
        "Scenario E Postgres row must be PENDING before recovery.",
    )

    # Restore normal adapter and restart Orchestrator against existing Postgres state
    orch_e2 = Orchestrator(
        cfg_e,
        storage=postgres_storage_factory(dsn=settings.postgres_dsn, auto_initialize_schema=False),
        pipeline_trigger=adapter,
    )
    recovery_records = [
        {
            "status": rec.status,
            "recovery_kind": rec.recovery_kind,
            "trigger_key": rec.trigger_key,
            "run_id": rec.run_id,
            "trigger_result": rec.trigger_result,
            "error": rec.error,
        }
        for rec in orch_e2.startup_recovery_results
    ]
    _assert(
        len(recovery_records) == 1
        and recovery_records[0]["status"] == RECOVERY_STATUS_RECOVERED
        and recovery_records[0]["recovery_kind"] == RECOVERY_KIND_PENDING_RUN
        and recovery_records[0]["run_id"] == pending_run_id,
        "Scenario E startup recovery must recover original PENDING run_id.",
    )

    # Confirm re-delivering users=v1 is deduplicated cleanly
    replay_e = orch_e2.process(ev_e2)
    _assert(replay_e.outcome == OUTCOME_DUPLICATE_EVENT, "Scenario E post-recovery replay must be DUPLICATE_EVENT.")

    pg_e_after = fetch_postgres_namespace_records(settings.postgres_dsn, p_e)
    _assert(pg_e_after["logical_run_count"] == 1, "Scenario E must keep exactly 1 run after recovery.")
    _assert(
        pg_e_after["logical_runs"][0]["run_id"] == pending_run_id,
        "Scenario E recovered run_id must equal original PENDING run_id.",
    )
    _assert(
        pg_e_after["logical_runs"][0]["status"] == RUN_STATUS_TRIGGERED,
        "Scenario E recovered Postgres row must transition to TRIGGERED.",
    )

    af_e = poll_fn(
        adapter,
        settings.airflow_dag_id,
        pending_run_id,
        timeout_seconds=settings.poll_timeout_seconds,
        poll_interval_seconds=settings.poll_interval_seconds,
    )
    _assert(af_e["dag_run_id"] == pending_run_id, "Scenario E Airflow dag_run_id mismatch.")
    _assert(af_e["state"] == "success", "Scenario E Airflow DAG must complete with success.")
    scenarios["E_crash_recovery"] = {
        "pipeline_name": p_e,
        "condition_rule": cfg_e.condition_rule,
        "initial_step": _summarize_step("E.1 deliver ratings=v1", ev_e1, res_e1, rule_e1),
        "injected_outage_event": {
            "dataset_name": ev_e2.dataset_name,
            "version": ev_e2.version,
            "sequence": ev_e2.sequence,
            "event_id": ev_e2.event_id,
            "dispatch_exception": dispatch_error,
        },
        "postgres_before_recovery": pg_e_pending,
        "startup_recovery_records": recovery_records,
        "post_recovery_replay_outcome": replay_e.outcome,
        "postgres_after_recovery": pg_e_after,
        "airflow": af_e,
    }

    completed_utc = datetime.now(tz=timezone.utc).isoformat()

    report: Dict[str, Any] = {
        "schema_version": "deai05.vertical_slice.v1",
        "namespace": settings.namespace,
        "started_utc": started_utc,
        "completed_utc": completed_utc,
        "environment": prereq_info or {
            "postgres": {"dsn_sanitized": sanitize_connection_uri(settings.postgres_dsn)},
            "airflow": {
                "url_sanitized": sanitize_connection_uri(settings.airflow_url),
                "dag_id": settings.airflow_dag_id,
                "target_version": AIRFLOW_TARGET_VERSION,
                "api_version": AIRFLOW_API_VERSION,
            },
            "docker_stats": _collect_docker_stats(),
        },
        "scope_notes": {
            "ingestion_mode": "In-process deterministic event simulator (src/adapters/event_simulator.py); Apache Kafka is NOT integrated in this vertical slice.",
            "execution_mode": "Real PostgreSQL transactional persistence + real Apache Airflow 2.10.5 REST API v1 + real LocalExecutor DAG execution.",
            "dispatch_guarantee": "At-least-once HTTP dispatch reconciled deterministically via dag_run_id = logical_run.run_id and conf verification; TRIGGERED marks Airflow acceptance, whereas downstream DAG state ('success') confirms execution.",
            "generalized_rules": "Uses Semester VII ALL-equivalent condition_rule syntax; ANY/AT_LEAST/OR/NOT runtime dispatch, FastAPI monitoring API, and React UI remain unimplemented.",
        },
        "scenarios": scenarios,
    }
    return report


def render_verification_markdown(evidence: Mapping[str, Any]) -> str:
    """Render a concise, sanitized human-readable Markdown verification report."""
    env = evidence.get("environment", {})
    pg = env.get("postgres", {})
    af = env.get("airflow", {})
    docker_rows = env.get("docker_stats", [])
    scenarios = evidence.get("scenarios", {})

    lines: List[str] = [
        "# DEAI-05 Semester VII Vertical Slice Verification Report",
        "",
        f"- **Namespace:** `{evidence.get('namespace')}`",
        f"- **Executed (UTC):** `{evidence.get('started_utc')}` → `{evidence.get('completed_utc')}`",
        f"- **PostgreSQL:** `{pg.get('version', 'verified')}` (`{pg.get('dsn_sanitized', '')}`)",
        f"- **Apache Airflow:** `{af.get('target_version', AIRFLOW_TARGET_VERSION)}` REST API `{af.get('api_version', AIRFLOW_API_VERSION)}` (`{af.get('url_sanitized', '')}`, DAG `{af.get('dag_id', DEFAULT_DEMO_DAG_ID)}`)",
        "",
        "## Architecture & Scope Boundary",
        "",
        "- **Event Ingestion (Simulated):** Events are generated in-process via [event_simulator.py](../src/adapters/event_simulator.py) (`make_event`). **Apache Kafka is not integrated in this vertical slice** and remains an explicit remaining Semester VII / capstone evidence item.",
        "- **Orchestration Core & Rules:** `Orchestrator` evaluates `ALL`-equivalent `condition_rule` expressions, Strong Kleene diagnostics (`evaluate_config_rule`), monotonic sequences, partition scopes, and freshness windows.",
        "- **Transactional Persistence (Real PostgreSQL):** `PostgresStorage` persists dataset state and `PENDING`/`TRIGGERED` `LogicalRun` records atomically under `deai_pipeline_scopes ... FOR UPDATE` row locks.",
        "- **Downstream Execution (Real Apache Airflow 2.10.5):** `AirflowTriggerAdapter` dispatches `POST /api/v1/dags/{dag_id}/dagRuns` with deterministic `dag_run_id = run_id`. `TRIGGERED` signifies verified Airflow REST acceptance (at-least-once reconciled); downstream DAG completion (`state = success` across tasks) is verified asynchronously via bounded polling.",
        "",
        "## Reproducible Execution Command",
        "",
        "```powershell",
        "# Start PostgreSQL (127.0.0.1:5433) + Docker Compose Airflow stack (127.0.0.1:8081), then run in .venv:",
        "$env:DEAI05_POSTGRES_DSN = \"postgresql://<user>:<password>@127.0.0.1:5433/deai05_test\"",
        "$env:DEAI05_AIRFLOW_URL = \"http://127.0.0.1:8081\"",
        "$env:DEAI05_AIRFLOW_USER = \"<airflow_user>\"",
        "$env:DEAI05_AIRFLOW_PASSWORD = \"<airflow_password>\"",
        "$env:DEAI05_AIRFLOW_DAG_ID = \"deai05_movie_analytics_demo\"",
        ".\\.venv\\Scripts\\python vertical_slice_demo.py",
        "```",
        "",
        "## Scenario Summary & Real Service Evidence",
        "",
        "| Scenario | Condition / Mode | Outcomes Observed | Logical Run ID | Postgres Runs | Airflow DAG Run State & Tasks |",
        "| :--- | :--- | :--- | :--- | :---: | :--- |",
    ]

    def _add_row(label: str, rule: str, outcomes: str, run_id: str, pg_count: int, af_rec: Mapping[str, Any]) -> None:
        task_summary = ", ".join(
            f"{t.get('task_id')}={t.get('state')}" for t in af_rec.get("task_instances", [])
        )
        lines.append(
            f"| {label} | `{rule}` | {outcomes} | `{run_id}` | {pg_count} | `{af_rec.get('state')}` ({task_summary}) |"
        )

    scen_a = scenarios.get("A_dependency_controlled_execution", {})
    if scen_a:
        run_id_a = scen_a["postgres"]["logical_runs"][0]["run_id"]
        outcomes_a = " → ".join(s["outcome"] for s in scen_a["steps"])
        _add_row(
            "A — Dependency Control",
            scen_a.get("condition_rule", "ALL"),
            outcomes_a,
            run_id_a,
            scen_a["postgres"]["logical_run_count"],
            scen_a["airflow"],
        )

    scen_b = scenarios.get("B_duplicate_and_replay_protection", {})
    if scen_b:
        run_id_b = scen_b["postgres"]["logical_runs"][0]["run_id"]
        outcomes_b = " → ".join(s["outcome"] for s in scen_b["steps"])
        _add_row(
            "B — Replay & Stale Protection",
            scen_b.get("condition_rule", "AND"),
            outcomes_b,
            run_id_b,
            scen_b["postgres"]["logical_run_count"],
            scen_b["airflow"],
        )

    scen_c = scenarios.get("C_partition_isolation", {})
    if scen_c:
        run_id_c = scen_c["postgres"]["logical_runs"][0]["run_id"]
        outcomes_c = " → ".join(s["outcome"] for s in scen_c["steps"])
        _add_row(
            "C — Partition Isolation (`2026-11-26` vs `2026-11-25`)",
            scen_c.get("condition_rule", "ALL"),
            outcomes_c,
            run_id_c,
            scen_c["postgres"]["logical_run_count"],
            scen_c["airflow"],
        )

    scen_d = scenarios.get("D_freshness_windows", {})
    if scen_d:
        run_id_d = scen_d["postgres"]["logical_runs"][0]["run_id"]
        outcomes_d = " → ".join(s["outcome"] for s in scen_d["steps"])
        _add_row(
            "D — Freshness (`60s` window)",
            scen_d.get("condition_rule", "AND"),
            outcomes_d,
            run_id_d,
            scen_d["postgres"]["logical_run_count"],
            scen_d["airflow"],
        )

    scen_e = scenarios.get("E_crash_recovery", {})
    if scen_e:
        before_st = scen_e["postgres_before_recovery"]["logical_runs"][0]["status"]
        after_st = scen_e["postgres_after_recovery"]["logical_runs"][0]["status"]
        run_id_e = scen_e["postgres_after_recovery"]["logical_runs"][0]["run_id"]
        outcomes_e = (
            f"{scen_e['initial_step']['outcome']} → Outage (`{before_st}`) → "
            f"Recovered (`{after_st}`) → {scen_e['post_recovery_replay_outcome']}"
        )
        _add_row(
            "E — Dispatch Crash Recovery",
            scen_e.get("condition_rule", "ALL"),
            outcomes_e,
            run_id_e,
            scen_e["postgres_after_recovery"]["logical_run_count"],
            scen_e["airflow"],
        )

    if docker_rows:
        lines.extend(["", "## Measured Container Resource Usage", ""])
        lines.append("| Container | CPU | Memory Usage / Limit |")
        lines.append("| :--- | :---: | :--- |")
        for row in docker_rows:
            lines.append(f"| `{row['container']}` | `{row['cpu']}` | `{row['memory']}` |")

    lines.extend(
        [
            "",
            "## Remaining Limitations & Explicit Non-Claims",
            "",
            "- **No Kafka Broker Integration:** Ingestion uses deterministic `make_event()` simulation; distributed Kafka offsets/consumer rebalancing remain unimplemented.",
            "- **No Production Exactly-Once Downstream Tasks:** Airflow DAG dispatch is at-least-once reconciled per `dag_run_id`; downstream operators must remain idempotent.",
            "- **Semester VII Scope Boundaries:** Generalized `ANY`/`AT_LEAST`/`OR`/`NOT` runtime dispatch, cross-partition joins, FastAPI monitoring API, React UI, and non-code O1 artifacts remain pending.",
            "",
            f"Machine-readable telemetry: [{evidence.get('namespace')} evidence JSON](vertical_slice_evidence.json)",
            "",
        ]
    )
    return "\n".join(lines)


def _parse_mem_mib(mem_field: str) -> float:
    """Parse Docker stats MemUsage prefix (e.g. '929MiB / 7.58GiB') into MiB."""
    token = mem_field.split("/", 1)[0].strip()
    m = re.fullmatch(r"([0-9]+(?:\.[0-9]+)?)\s*([A-Za-z]+)", token)
    if not m:
        return 0.0
    val = float(m.group(1))
    unit = m.group(2).lower()
    if unit == "gib":
        return val * 1024.0
    if unit == "mib":
        return val
    if unit == "kib":
        return val / 1024.0
    if unit == "b":
        return val / (1024.0 * 1024.0)
    return val


def _parse_cpu_pct(cpu_field: str) -> float:
    cleaned = cpu_field.strip().rstrip("%")
    try:
        return float(cleaned)
    except ValueError:
        return 0.0


def run_live_kpi_measurements(
    settings: DemoRuntimeSettings,
    *,
    prereq_info: Dict[str, Any],
    repetitions: int = 30,
    warmup: int = 3,
    progress_cb: Optional[Callable[[str], None]] = None,
) -> Dict[str, Any]:
    """Run N measured sequential PostgreSQL + Apache Airflow triggers after warmup."""
    import psycopg  # type: ignore[import-not-found]

    def _log(msg: str) -> None:
        if progress_cb is not None:
            progress_cb(msg)

    if repetitions < 1 or warmup < 0:
        raise DemoPrerequisiteError("repetitions must be >= 1 and warmup >= 0.")

    pipeline_name = f"{settings.namespace}_live_kpi"
    airflow_cfg = AirflowTriggerConfig(
        base_url=settings.airflow_url,
        username=settings.airflow_user,
        password=settings.airflow_password,
        dag_id=settings.airflow_dag_id,
        dag_mapping={pipeline_name: settings.airflow_dag_id},
        timeout_seconds=15.0,
    )
    adapter = AirflowTriggerAdapter(airflow_cfg)

    class _TimedAdapter:
        def __init__(self, inner: AirflowTriggerAdapter) -> None:
            self._inner = inner
            self.last_accept_ms: float = 0.0

        def trigger(
            self,
            p_name: str,
            run_id: str,
            dataset_versions: Dict[str, str],
            *,
            partition_key: Optional[str] = None,
            trigger_key: Optional[str] = None,
        ) -> str:
            t0 = time.perf_counter()
            out = self._inner.trigger(
                p_name,
                run_id,
                dataset_versions,
                partition_key=partition_key,
                trigger_key=trigger_key,
            )
            self.last_accept_ms = (time.perf_counter() - t0) * 1000.0
            return out

    timed_adapter = _TimedAdapter(adapter)
    cfg = PipelineConfig(
        pipeline_name=pipeline_name,
        required_datasets=frozenset(["ratings", "users"]),
        condition_rule="ALL(ratings, users)",
        partition_mode=PARTITION_MODE_SAME_PARTITION,
    )
    storage = PostgresStorage(dsn=settings.postgres_dsn, auto_initialize_schema=True)
    orch = Orchestrator(cfg, storage=storage, pipeline_trigger=timed_adapter)

    docker_samples: Dict[str, Dict[str, Any]] = {}

    def _record_docker(is_baseline: bool = False) -> None:
        for row in _collect_docker_stats():
            cname = row["container"]
            mem_mib = _parse_mem_mib(row["memory"])
            cpu_pct = _parse_cpu_pct(row["cpu"])
            entry = docker_samples.setdefault(
                cname,
                {
                    "baseline_mem": row["memory"],
                    "baseline_mem_mib": mem_mib,
                    "peak_mem": row["memory"],
                    "peak_mem_mib": mem_mib,
                    "peak_cpu": row["cpu"],
                    "peak_cpu_pct": cpu_pct,
                },
            )
            if is_baseline:
                entry["baseline_mem"] = row["memory"]
                entry["baseline_mem_mib"] = mem_mib
            if mem_mib >= entry["peak_mem_mib"]:
                entry["peak_mem_mib"] = mem_mib
                entry["peak_mem"] = row["memory"]
            if cpu_pct >= entry["peak_cpu_pct"]:
                entry["peak_cpu_pct"] = cpu_pct
                entry["peak_cpu"] = row["cpu"]

    _record_docker(is_baseline=True)

    pg_blocked_latencies_ms: List[float] = []
    pg_trigger_latencies_ms: List[float] = []
    af_accept_latencies_ms: List[float] = []
    af_e2e_latencies_ms: List[float] = []

    total_iters = warmup + repetitions
    _log(f"[Live KPI] Running {warmup} warmup + {repetitions} measured live Postgres+Airflow triggers...")
    for idx in range(1, total_iters + 1):
        pk = f"kpi_{idx:03d}"
        is_warmup = idx <= warmup
        ev1 = make_event("ratings", "v1", sequence=1, partition_key=pk)
        res1 = orch.process(ev1)
        _assert(res1.outcome == OUTCOME_BLOCKED, f"Live KPI {pk} ratings must be BLOCKED.")

        ev2 = make_event("users", "v1", sequence=1, partition_key=pk)
        t_start = time.perf_counter()
        res2 = orch.process(ev2)
        _assert(res2.outcome == OUTCOME_TRIGGERED and res2.logical_run is not None, f"Live KPI {pk} must TRIGGER.")
        accept_ms = timed_adapter.last_accept_ms
        af_res = wait_for_airflow_dag_execution(
            adapter,
            settings.airflow_dag_id,
            res2.logical_run.run_id,
            timeout_seconds=settings.poll_timeout_seconds,
            poll_interval_seconds=0.5,
        )
        e2e_ms = (time.perf_counter() - t_start) * 1000.0
        _assert(af_res["state"] == "success", f"Live KPI {pk} DAG run did not succeed.")

        if not is_warmup:
            if res1.processing_latency_ms is not None:
                pg_blocked_latencies_ms.append(res1.processing_latency_ms)
            if res2.processing_latency_ms is not None:
                pg_trigger_latencies_ms.append(res2.processing_latency_ms)
            af_accept_latencies_ms.append(accept_ms)
            af_e2e_latencies_ms.append(e2e_ms)

        if idx % 5 == 0 or idx == total_iters:
            _record_docker(is_baseline=False)
            _log(f"[Live KPI] Completed {idx}/{total_iters} runs (measured={len(pg_trigger_latencies_ms)}).")

    with psycopg.connect(settings.postgres_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    pg_total_relation_size('deai_dataset_states'),
                    pg_total_relation_size('deai_logical_runs'),
                    pg_total_relation_size('deai_pipeline_scopes'),
                    (SELECT COUNT(*) FROM deai_logical_runs WHERE pipeline_name = %s AND status = 'TRIGGERED')
                """,
                (pipeline_name,),
            )
            row = cur.fetchone()
            rel_sizes = {
                "deai_dataset_states": int(row[0]),
                "deai_logical_runs": int(row[1]),
                "deai_pipeline_scopes": int(row[2]),
            }
            pg_triggered_count = int(row[3])

    _assert(
        pg_triggered_count == total_iters,
        f"Expected {total_iters} TRIGGERED rows in Postgres, got {pg_triggered_count}.",
    )

    return {
        "schema_version": "deai05.live_kpi.v1",
        "namespace": settings.namespace,
        "pipeline_name": pipeline_name,
        "measured_utc": datetime.now(tz=timezone.utc).isoformat(),
        "warmup_count": warmup,
        "measured_count": repetitions,
        "percentile_method": "linear_interpolation (numpy.percentile method='linear')",
        "scope_disclaimer": (
            "Measured using in-process make_event() simulator + live Docker PostgreSQL 16.16 + "
            "live Apache Airflow 2.10.5 REST API/LocalExecutor (poll interval 0.5s). Does NOT include Apache Kafka."
        ),
        "postgres": {
            **prereq_info.get("postgres", {}),
            "verified_triggered_rows": pg_triggered_count,
            "relation_sizes_bytes": rel_sizes,
        },
        "airflow": prereq_info.get("airflow", {}),
        "postgres_blocked_processing_latency_ms": compute_distribution_stats(
            pg_blocked_latencies_ms, allow_none=True
        ),
        "postgres_trigger_processing_latency_ms": compute_distribution_stats(
            pg_trigger_latencies_ms, allow_none=True
        ),
        "airflow_acceptance_latency_ms": compute_distribution_stats(
            af_accept_latencies_ms, allow_none=True
        ),
        "airflow_e2e_completion_latency_ms": compute_distribution_stats(
            af_e2e_latencies_ms, allow_none=True
        ),
        "docker_resource_envelope": docker_samples,
    }


def _print_console_summary(evidence: Mapping[str, Any], json_path: Path, md_path: Path) -> None:
    print()
    print("=" * 72)
    print(f"  DEAI-05 End-to-End Vertical Slice Verification ({evidence['namespace']})")
    print("=" * 72)
    env = evidence["environment"]
    print(f"  PostgreSQL : {env['postgres'].get('dsn_sanitized')}")
    print(f"  Airflow    : {env['airflow'].get('url_sanitized')} (DAG={env['airflow'].get('dag_id')})")
    print("-" * 72)
    for key, payload in evidence["scenarios"].items():
        if key == "E_crash_recovery":
            pg_after = payload["postgres_after_recovery"]
            af = payload["airflow"]
            rid = pg_after["logical_runs"][0]["run_id"]
            print(
                f"  {key:<38} run_id={rid} pg_runs={pg_after['logical_run_count']} "
                f"status={pg_after['logical_runs'][0]['status']} airflow={af['state']}"
            )
        else:
            pg = payload["postgres"]
            af = payload["airflow"]
            rid = pg["logical_runs"][0]["run_id"]
            print(
                f"  {key:<38} run_id={rid} pg_runs={pg['logical_run_count']} "
                f"status={pg['logical_runs'][0]['status']} airflow={af['state']}"
            )
    print("-" * 72)
    print(f"  JSON Evidence : {json_path}")
    print(f"  MD Report     : {md_path}")
    print("=" * 72)
    print()


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run DEAI-05 reproducible end-to-end PostgreSQL + Apache Airflow vertical slice."
    )
    parser.add_argument(
        "--namespace",
        type=str,
        default=None,
        help="Optional isolated scenario namespace prefix (defaults to UTC timestamp + random hex).",
    )
    parser.add_argument(
        "--poll-timeout",
        type=float,
        default=90.0,
        help="Seconds to wait for each live Airflow DAG run to reach terminal state (default: 90).",
    )
    parser.add_argument(
        "--poll-interval",
        type=float,
        default=2.0,
        help="Seconds between Airflow DAG run polling checks (default: 2).",
    )
    parser.add_argument(
        "--json-out",
        type=Path,
        default=DEFAULT_JSON_REPORT_PATH,
        help="Path for sanitized machine-readable JSON evidence.",
    )
    parser.add_argument(
        "--md-out",
        type=Path,
        default=DEFAULT_MD_REPORT_PATH,
        help="Path for concise Markdown verification report.",
    )
    parser.add_argument(
        "--preflight-only",
        action="store_true",
        help="Validate prerequisites and live services only without executing Scenarios A–E.",
    )
    parser.add_argument(
        "--measure-live-kpis",
        action="store_true",
        help="Run warmup + N measured PostgreSQL+Airflow triggers to quantify live latency and resource footprint.",
    )
    parser.add_argument(
        "--live-repetitions",
        type=int,
        default=30,
        help="Number of measured repetitions when --measure-live-kpis is set (default: 30).",
    )
    parser.add_argument(
        "--live-warmup",
        type=int,
        default=3,
        help="Number of warmup iterations before measured live repetitions (default: 3).",
    )
    parser.add_argument(
        "--live-kpis-out",
        type=Path,
        default=DEFAULT_LIVE_KPIS_PATH,
        help="Path for sanitized live KPI JSON output (default: reports/live_vertical_slice_kpis.json).",
    )
    args = parser.parse_args(argv)

    try:
        settings = load_runtime_settings(
            namespace=args.namespace,
            poll_timeout_seconds=args.poll_timeout,
            poll_interval_seconds=args.poll_interval,
            json_report_path=args.json_out,
            md_report_path=args.md_out,
        )
        print(f"Checking prerequisites for namespace '{settings.namespace}'...")
        prereq = validate_live_prerequisites(settings)
        print(
            f"Prerequisites verified: PostgreSQL ready; Airflow scheduler={prereq['airflow']['scheduler_status']}, "
            f"DAG={prereq['airflow']['dag_id']} (active, unpaused)."
        )
        if args.preflight_only:
            return 0

        if args.measure_live_kpis:
            live_payload = run_live_kpi_measurements(
                settings,
                prereq_info=prereq,
                repetitions=args.live_repetitions,
                warmup=args.live_warmup,
                progress_cb=print,
            )
            _atomic_write_text(
                args.live_kpis_out,
                json.dumps(live_payload, indent=2, sort_keys=False) + "\n",
            )
            print(f"Live KPI report saved to: {args.live_kpis_out}")
            return 0

        evidence = run_vertical_slice_scenarios(
            settings,
            prereq_info=prereq,
            progress_cb=print,
        )
        json_text = json.dumps(evidence, indent=2, sort_keys=False) + "\n"
        md_text = render_verification_markdown(evidence)
        _atomic_write_text(settings.json_report_path, json_text)
        _atomic_write_text(settings.md_report_path, md_text)
        _print_console_summary(evidence, settings.json_report_path, settings.md_report_path)
        return 0
    except DemoPrerequisiteError as exc:
        print(f"[PREREQUISITE ERROR] {exc}", file=sys.stderr)
        return 2
    except Exception as exc:
        print(f"[DEMO FAILURE] {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

