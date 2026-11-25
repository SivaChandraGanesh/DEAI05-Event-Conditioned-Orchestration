"""
Simulated pipeline trigger adapter for the DEAI-05 prototype.

This module simulates triggering an external orchestrator (like Apache Airflow).
It does not make network calls or execute a real pipeline.
"""
from typing import Dict, Optional


def trigger_pipeline(
    pipeline_name: str,
    run_id: str,
    dataset_versions: Dict[str, str],
    partition_key: Optional[str] = None,
) -> str:
    """
    Simulate triggering a pipeline.

    Args:
        pipeline_name: Name of the pipeline.
        run_id: The idempotency run ID.
        dataset_versions: Dictionary of dataset versions triggering this run.
        partition_key: Optional partition scope when executing a partitioned run.

    Returns:
        A deterministic string confirming the simulated trigger.
    """
    return "SIMULATED_PIPELINE_TRIGGER"
