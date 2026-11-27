"""Bounded demonstration DAG triggered explicitly by DEAI-05 via Airflow REST API.

This DAG has ``schedule=None`` (triggered manually via POST /dagRuns with a stable
``dag_run_id`` mapped from DEAI-05 ``LogicalRun.run_id``) and emits observable
metadata execution evidence without touching external services or real files.
"""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import logging

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator


logger = logging.getLogger(__name__)


def validate_trigger_payload(**context) -> dict:
    """Validate and log dataset versions + partition metadata supplied by DEAI-05."""
    dag_run = context["dag_run"]
    conf = dict(dag_run.conf or {})

    pipeline_name = conf.get("pipeline_name")
    logical_run_id = conf.get("logical_run_id")
    dataset_versions = conf.get("dataset_versions")

    if not pipeline_name or not logical_run_id or not isinstance(dataset_versions, dict) or not dataset_versions:
        raise AirflowFailException(
            f"Missing required DEAI-05 trigger metadata in dag_run.conf: {conf!r}"
        )

    manifest = {
        "airflow_dag_id": dag_run.dag_id,
        "airflow_dag_run_id": dag_run.run_id,
        "pipeline_name": str(pipeline_name),
        "logical_run_id": str(logical_run_id),
        "dataset_versions": {str(k): str(v) for k, v in sorted(dataset_versions.items())},
        "partition_key": conf.get("partition_key"),
        "trigger_key": conf.get("trigger_key"),
    }
    logger.info("DEAI-05 validated trigger payload: %s", json.dumps(manifest, sort_keys=True))
    return manifest


def materialize_execution_evidence(**context) -> dict:
    """Produce deterministic bounded execution evidence for observability."""
    ti = context["ti"]
    manifest = ti.xcom_pull(task_ids="validate_trigger_payload")
    if not isinstance(manifest, dict):
        raise AirflowFailException("Missing validated manifest from upstream task.")

    canonical = json.dumps(manifest, sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]
    evidence = {
        **manifest,
        "manifest_digest": digest,
        "completed_utc": datetime.now(tz=timezone.utc).isoformat(),
        "mode": "DEAI05_DEMONSTRATION_ONLY",
    }
    logger.info(
        "[DEAI-05 AIRFLOW EXECUTED] dag_run_id=%s pipeline=%s partition=%s digest=%s versions=%s",
        evidence["airflow_dag_run_id"],
        evidence["pipeline_name"],
        evidence["partition_key"],
        evidence["manifest_digest"],
        evidence["dataset_versions"],
    )
    return evidence


with DAG(
    dag_id="deai05_movie_analytics_demo",
    description="DEAI-05 manual demonstration DAG validating event-conditioned trigger metadata",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=4,
    tags=["deai05", "capstone", "demo"],
) as dag:
    t_validate = PythonOperator(
        task_id="validate_trigger_payload",
        python_callable=validate_trigger_payload,
    )
    t_materialize = PythonOperator(
        task_id="materialize_execution_evidence",
        python_callable=materialize_execution_evidence,
    )
    t_validate >> t_materialize

