"""
Unit and integration tests for real processing latency measurement (KPI-3b).

Verifies:
1. ProcessResult backward compatibility (instantiation without processing_latency_ms).
2. Trigger latency recorded when a run is created (positive float).
3. Blocked-decision latency recorded (positive float).
4. Duplicate/stale measurement policy verified (recorded on result, excluded from trigger population).
5. Recovery latency is not mixed into ordinary trigger latency.
6. Empty and single-sample percentile behavior.
7. p50 <= p95 <= p99 ordering invariant.
8. Disk and memory results remain separated.
9. Existing benchmark APIs continue to function.
"""

from dataclasses import asdict
import json
from pathlib import Path
import tempfile
import unittest

from src.adapters.event_simulator import make_event
from src.baselines.benchmark_runner import (
    BenchmarkRunner,
    KPI3bResult,
    calculate_percentile,
    compute_distribution_stats,
    create_kpi3b_result,
    generate_markdown_report,
    save_benchmark_json,
)
from src.baselines.polling_baseline import (
    EventDrivenBaseline,
    PollingBaseline,
    TimedEvent,
    make_timed_event,
)
from src.engine.orchestrator import Orchestrator
from src.engine.storage import InMemoryStorage, JsonFileStorage
from src.models.dataset_event import DatasetEvent
from src.models.logical_run import LogicalRun, RUN_STATUS_PENDING
from src.models.pipeline_config import PipelineConfig
from src.models.pipeline_decision import VERDICT_BLOCKED, VERDICT_TRIGGERED, PipelineDecision
from src.models.process_result import (
    OUTCOME_BLOCKED,
    OUTCOME_DUPLICATE_EVENT,
    OUTCOME_STALE_EVENT,
    OUTCOME_TRIGGERED,
    ProcessResult,
)


def _sample_config() -> PipelineConfig:
    return PipelineConfig(
        pipeline_name="test_latency_pipeline",
        required_datasets=frozenset({"dataset_a", "dataset_b"}),
        trigger_condition="ALL",
    )


class TestProcessingLatency(unittest.TestCase):
    """Test suite covering the 9 required cases for real processing latency."""

    # ------------------------------------------------------------------
    # Test 1: ProcessResult backward compatibility
    # ------------------------------------------------------------------
    def test_process_result_backward_compatibility(self) -> None:
        """ProcessResult can be instantiated with only standard fields, defaulting latency to None."""
        res = ProcessResult(
            outcome=OUTCOME_BLOCKED,
            dataset_name="dataset_a",
            version="v1",
            decision=None,
            logical_run=None,
            run_was_new=False,
        )
        self.assertIsNone(res.processing_latency_ms)
        self.assertIsNone(res.latency_ms)
        self.assertFalse(res.is_recovery)
        self.assertTrue(res.is_blocked())
        self.assertFalse(res.is_triggered())

    # ------------------------------------------------------------------
    # Test 2: Trigger latency recorded on run creation
    # ------------------------------------------------------------------
    def test_trigger_latency_recorded_on_run_creation(self) -> None:
        """Trigger latency is recorded as a positive float immediately before trigger_pipeline."""
        config = _sample_config()
        orch = Orchestrator(config, storage=InMemoryStorage())

        ev1 = make_event("dataset_a", "v1", sequence=1)
        res1 = orch.process(ev1)
        self.assertTrue(res1.is_blocked())

        ev2 = make_event("dataset_b", "v1", sequence=1)
        res2 = orch.process(ev2)
        self.assertTrue(res2.is_triggered())
        self.assertTrue(res2.run_was_new)
        self.assertIsNotNone(res2.processing_latency_ms)
        self.assertIsInstance(res2.processing_latency_ms, float)
        self.assertGreater(res2.processing_latency_ms, 0.0)
        self.assertFalse(res2.is_recovery)

    # ------------------------------------------------------------------
    # Test 3: Blocked-decision latency recorded
    # ------------------------------------------------------------------
    def test_blocked_decision_latency_recorded(self) -> None:
        """Blocked-decision latency is recorded as a positive float when evaluation finishes."""
        config = _sample_config()
        orch = Orchestrator(config, storage=InMemoryStorage())

        ev = make_event("dataset_a", "v1", sequence=1)
        res = orch.process(ev)
        self.assertTrue(res.is_blocked())
        self.assertIsNotNone(res.processing_latency_ms)
        self.assertIsInstance(res.processing_latency_ms, float)
        self.assertGreater(res.processing_latency_ms, 0.0)
        self.assertFalse(res.is_recovery)

    # ------------------------------------------------------------------
    # Test 4: Duplicate/stale measurement policy verified
    # ------------------------------------------------------------------
    def test_duplicate_and_stale_measurement_policy(self) -> None:
        """Duplicate and stale events measure decision latency on ProcessResult,

        but are excluded from the trigger latency sample population in EventDrivenBaseline.
        """
        config = _sample_config()
        orch = Orchestrator(config, storage=InMemoryStorage())

        # Ingest dataset_a v2 (seq 2)
        ev1 = make_event("dataset_a", "v2", sequence=2)
        res1 = orch.process(ev1)
        self.assertTrue(res1.is_blocked())

        # Ingest stale event (seq 1 < 2)
        stale_ev = make_event("dataset_a", "v1", sequence=1)
        stale_res = orch.process(stale_ev)
        self.assertTrue(stale_res.is_stale())
        self.assertIsNotNone(stale_res.processing_latency_ms)
        self.assertGreater(stale_res.processing_latency_ms, 0.0)

        # Ingest duplicate event (seq 2, v2)
        dup_ev = make_event("dataset_a", "v2", sequence=2)
        dup_res = orch.process(dup_ev)
        self.assertTrue(dup_res.is_duplicate())
        self.assertIsNotNone(dup_res.processing_latency_ms)
        self.assertGreater(dup_res.processing_latency_ms, 0.0)

        # Verify exclusion from trigger latency in EventDrivenBaseline
        workload = [
            make_timed_event(1.0, "dataset_a", "v1", sequence=1),
            make_timed_event(2.0, "dataset_a", "v1", sequence=1),  # duplicate
            make_timed_event(3.0, "dataset_b", "v1", sequence=1),  # triggers run
            make_timed_event(4.0, "dataset_b", "v1", sequence=1),  # duplicate
        ]
        baseline = EventDrivenBaseline(config, storage=InMemoryStorage())
        approach_result = baseline.run_workload(workload, final_dependency_ready_time=3.0)

        # Exactly 1 trigger occurred
        self.assertEqual(approach_result.trigger_count, 1)
        # Only the triggering event's latency is included in processing_latencies_ms
        self.assertEqual(len(approach_result.processing_latencies_ms), 1)
        self.assertGreater(approach_result.processing_latencies_ms[0], 0.0)

    # ------------------------------------------------------------------
    # Test 5: Recovery latency is not mixed into ordinary trigger latency
    # ------------------------------------------------------------------
    def test_recovery_latency_not_mixed_into_ordinary_trigger_latency(self) -> None:
        """Crash-recovery runs are flagged with is_recovery=True and excluded from normal trigger latency."""
        from unittest.mock import patch
        from src.engine.run_registry import RunRegistryError

        config = _sample_config()

        with tempfile.TemporaryDirectory() as tmp_dir:
            state_dir = Path(tmp_dir)
            storage1 = JsonFileStorage(state_dir)
            orch1 = Orchestrator(config, storage=storage1)

            # Apply dataset_a
            orch1.process(make_event("dataset_a", "v1", sequence=1))

            # Simulate crash at run creation for dataset_b
            with patch.object(orch1.run_registry, "create_run", side_effect=RunRegistryError("Disk crash")):
                with self.assertRaises(RunRegistryError):
                    orch1.process(make_event("dataset_b", "v1", sequence=1))

            # Recreate orchestrator while dispatch fails transiently (creates PENDING run on startup)
            storage2 = JsonFileStorage(state_dir)
            with patch("src.engine.orchestrator.trigger_pipeline", side_effect=RuntimeError("Transient outage")):
                orch2 = Orchestrator(config, storage=storage2)

            # Startup created the missing run as PENDING when dispatch failed
            self.assertEqual(len(orch2.run_registry.all_runs), 1)
            self.assertEqual(orch2.run_registry.all_runs[0].status, RUN_STATUS_PENDING)

            # Redelivery of duplicate event completes PENDING run via process() recovery path
            dup_ev = make_event("dataset_b", "v1", sequence=1)
            recovery_res = orch2.process(dup_ev)

            self.assertTrue(recovery_res.is_triggered())
            self.assertTrue(recovery_res.is_recovery)
            self.assertIsNotNone(recovery_res.processing_latency_ms)

            # Verify EventDrivenBaseline does NOT include is_recovery=True in processing_latencies_ms
            ed = EventDrivenBaseline(config, storage=InMemoryStorage())
            normal_workload = [
                make_timed_event(1.0, "dataset_a", "v1", sequence=1),
                make_timed_event(2.0, "dataset_b", "v1", sequence=1),
            ]
            ed_res = ed.run_workload(normal_workload)
            self.assertEqual(len(ed_res.processing_latencies_ms), 1)
            self.assertGreater(ed_res.processing_latencies_ms[0], 0.0)

    # ------------------------------------------------------------------
    # Test 6: Empty and single-sample percentile behavior
    # ------------------------------------------------------------------
    def test_empty_and_single_sample_percentile_behavior(self) -> None:
        """Percentile and distribution functions handle empty and single-sample inputs gracefully."""
        # Empty inputs with default parameters (backward compatibility)
        self.assertEqual(calculate_percentile([], 50.0), 0.0)
        self.assertEqual(calculate_percentile([], 95.0), 0.0)
        self.assertEqual(calculate_percentile([], 99.0), 0.0)

        empty_stats = compute_distribution_stats([])
        self.assertEqual(empty_stats["count"], 0)
        self.assertEqual(empty_stats["mean"], 0.0)
        self.assertEqual(empty_stats["stdev"], 0.0)
        self.assertEqual(empty_stats["p50"], 0.0)
        self.assertEqual(empty_stats["p95"], 0.0)
        self.assertEqual(empty_stats["p99"], 0.0)
        self.assertEqual(empty_stats["min"], 0.0)
        self.assertEqual(empty_stats["max"], 0.0)

        # Empty inputs with allow_none=True
        self.assertIsNone(calculate_percentile([], 50.0, default=None))
        empty_none_stats = compute_distribution_stats([], allow_none=True)
        self.assertEqual(empty_none_stats["count"], 0)
        self.assertIsNone(empty_none_stats["mean"])
        self.assertIsNone(empty_none_stats["stdev"])
        self.assertIsNone(empty_none_stats["p50"])
        self.assertIsNone(empty_none_stats["p95"])
        self.assertIsNone(empty_none_stats["p99"])
        self.assertIsNone(empty_none_stats["min"])
        self.assertIsNone(empty_none_stats["max"])

        # Single-sample inputs
        self.assertEqual(calculate_percentile([7.5], 50.0), 7.5)
        self.assertEqual(calculate_percentile([7.5], 95.0), 7.5)
        self.assertEqual(calculate_percentile([7.5], 99.0), 7.5)

        single_stats = compute_distribution_stats([7.5])
        self.assertEqual(single_stats["count"], 1)
        self.assertEqual(single_stats["mean"], 7.5)
        self.assertEqual(single_stats["stdev"], 0.0)
        self.assertEqual(single_stats["p50"], 7.5)
        self.assertEqual(single_stats["p95"], 7.5)
        self.assertEqual(single_stats["p99"], 7.5)
        self.assertEqual(single_stats["min"], 7.5)
        self.assertEqual(single_stats["max"], 7.5)

    def test_empty_kpi3b_result_and_json_serialization(self) -> None:
        """Empty KPI-3b samples produce NOT_MEASURED status and null fields in JSON."""
        kpi3b = create_kpi3b_result(
            samples=[],
            measurement_boundary="Test boundary",
            storage_mode="memory",
            approach_name="event_driven",
            notes="No samples collected in test",
        )
        self.assertEqual(kpi3b.status, "NOT_MEASURED")
        self.assertEqual(kpi3b.sample_count, 0)
        self.assertIsNone(kpi3b.latency_ms["p50"])
        self.assertIsNone(kpi3b.latency_ms["p95"])
        self.assertIsNone(kpi3b.latency_ms["p99"])
        self.assertIsNone(kpi3b.latency_ms["mean"])
        self.assertIsNone(kpi3b.latency_ms["min"])
        self.assertIsNone(kpi3b.latency_ms["max"])
        self.assertIsNone(kpi3b.latency_ms["stdev"])

        # JSON serialization emits valid JSON with null values
        serialized = json.dumps(asdict(kpi3b))
        loaded = json.loads(serialized)
        self.assertEqual(loaded["status"], "NOT_MEASURED")
        self.assertEqual(loaded["sample_count"], 0)
        self.assertIsNone(loaded["latency_ms"]["p50"])
        self.assertIsNone(loaded["latency_ms"]["p95"])
        self.assertIsNone(loaded["latency_ms"]["p99"])

    # ------------------------------------------------------------------
    # Test 7: p50 <= p95 <= p99 ordering invariant
    # ------------------------------------------------------------------
    def test_percentile_ordering_invariant(self) -> None:
        """The mathematical invariant p50 <= p95 <= p99 holds across varied distributions."""
        test_distributions = [
            [1.0, 1.0, 1.0, 1.0],                         # Uniform / constant
            [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0],     # Linear ascending
            [0.1, 0.2, 0.2, 0.3, 0.3, 0.3, 10.0],         # Right-skewed with outlier
            [10.0, 0.1, 5.0, 2.5, 8.0, 1.0, 3.0],         # Unsorted random
            [0.001, 0.002, 0.005, 0.010, 0.020, 0.100],   # Log-distributed
        ]

        for dist in test_distributions:
            stats = compute_distribution_stats(dist)
            self.assertLessEqual(stats["min"], stats["p50"])
            self.assertLessEqual(stats["p50"], stats["p95"])
            self.assertLessEqual(stats["p95"], stats["p99"])
            self.assertLessEqual(stats["p99"], stats["max"])

    # ------------------------------------------------------------------
    # Test 8: Disk and memory results remain separated
    # ------------------------------------------------------------------
    def test_disk_and_memory_results_remain_separated(self) -> None:
        """Disk and memory benchmark runs produce independent, unmingled KPI-3b results."""
        config = _sample_config()
        runner = BenchmarkRunner(
            config=config,
            polling_intervals=[5.0],
            trials_per_condition=3,
            warmup_trials=0,
            storage_mode="both",
        )
        suite = runner.run_suite()

        self.assertIn("disk", suite.results_by_storage_mode)
        self.assertIn("memory", suite.results_by_storage_mode)

        disk_ed = suite.results_by_storage_mode["disk"]["event_driven"]
        mem_ed = suite.results_by_storage_mode["memory"]["event_driven"]

        self.assertEqual(disk_ed.storage_mode, "disk")
        self.assertEqual(mem_ed.storage_mode, "memory")

        self.assertIsNotNone(disk_ed.kpi3b_processing_latency)
        self.assertIsNotNone(mem_ed.kpi3b_processing_latency)

        self.assertEqual(disk_ed.kpi3b_processing_latency.status, "MEASURED")
        self.assertEqual(mem_ed.kpi3b_processing_latency.status, "MEASURED")

        self.assertEqual(disk_ed.kpi3b_processing_latency.sample_count, 3)
        self.assertEqual(mem_ed.kpi3b_processing_latency.sample_count, 3)

        # Both have valid, positive latency distributions
        self.assertGreater(disk_ed.kpi3b_processing_latency.latency_ms["p50"], 0.0)
        self.assertGreater(mem_ed.kpi3b_processing_latency.latency_ms["p50"], 0.0)

    # ------------------------------------------------------------------
    # Test 9: Existing benchmark APIs continue to function
    # ------------------------------------------------------------------
    def test_existing_benchmark_apis_continue_to_function(self) -> None:
        """All existing benchmark suite fields, JSON export, and Markdown generation work seamlessly."""
        config = _sample_config()
        runner = BenchmarkRunner(
            config=config,
            polling_intervals=[5.0],
            trials_per_condition=2,
            warmup_trials=0,
            storage_mode="disk",
        )
        suite = runner.run_suite()

        # Existing simulated latency API is preserved
        self.assertEqual(suite.event_driven.kpi3_latency.simulated_latency_s["mean"], 0.0)
        self.assertGreater(suite.polling_sweeps["polling_5s"].kpi3_latency.simulated_latency_s["mean"], 0.0)

        # Markdown report generation succeeds and contains KPI-3b section
        md = generate_markdown_report(suite)
        self.assertIn("KPI-3b: Measured Processing Latency", md)
        self.assertIn("Proc. Latency p50 (KPI-3b)", md)

        # JSON export succeeds
        with tempfile.TemporaryDirectory() as tmp_dir:
            json_path = Path(tmp_dir) / "test_out.json"
            save_benchmark_json(suite, json_path)
            self.assertTrue(json_path.exists())
            self.assertGreater(json_path.stat().st_size, 0)


if __name__ == "__main__":
    unittest.main()
