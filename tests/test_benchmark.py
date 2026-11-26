"""
Tests for the Benchmark Measurement Harness (src/baselines/benchmark_runner.py).

Verifies:
1. Percentile calculations (linear interpolation, edge cases, boundaries).
2. Distribution statistics (count, min, max, mean, stdev, p50, p95, p99).
3. Deterministic workload generation and reproducibility across random seeds.
4. Metric calculations for KPI-1, KPI-2, KPI-3, and KPI-4.
5. End-to-end benchmark suite execution and output validation (JSON + Markdown).
"""

import json
from pathlib import Path
import tempfile
import unittest

from src.baselines.benchmark_runner import (
    BenchmarkRunner,
    BenchmarkSuiteResult,
    SCENARIOS_ALL,
    calculate_percentile,
    compute_distribution_stats,
    generate_markdown_report,
    generate_resource_envelope_report,
    generate_trial_workload,
    inspect_system_environment,
    save_benchmark_json,
    save_markdown_report,
    save_resource_envelope,
)
from src.models.pipeline_config import PipelineConfig


def _test_config() -> PipelineConfig:
    return PipelineConfig(
        pipeline_name="benchmark_test_pipeline",
        required_datasets=frozenset(["users", "watch_history", "ratings"]),
        trigger_condition="ALL",
    )


# ---------------------------------------------------------------------------
# Percentile & Distribution Statistics Tests
# ---------------------------------------------------------------------------

class TestPercentileCalculations(unittest.TestCase):
    """Test calculate_percentile across edge cases and known values."""

    def test_empty_list_returns_zero(self) -> None:
        self.assertEqual(calculate_percentile([], 50.0), 0.0)

    def test_single_element(self) -> None:
        self.assertEqual(calculate_percentile([42.0], 50.0), 42.0)
        self.assertEqual(calculate_percentile([42.0], 99.0), 42.0)

    def test_two_elements(self) -> None:
        data = [10.0, 20.0]
        self.assertEqual(calculate_percentile(data, 0.0), 10.0)
        self.assertEqual(calculate_percentile(data, 50.0), 15.0)
        self.assertEqual(calculate_percentile(data, 100.0), 20.0)

    def test_five_elements_linear_interpolation(self) -> None:
        # [10, 20, 30, 40, 50]
        # rank = (p / 100) * 4
        # p50 -> rank 2.0 -> 30.0
        # p95 -> rank 3.8 -> 40 + 0.8 * 10 = 48.0
        data = [10.0, 20.0, 30.0, 40.0, 50.0]
        self.assertAlmostEqual(calculate_percentile(data, 0.0), 10.0)
        self.assertAlmostEqual(calculate_percentile(data, 50.0), 30.0)
        self.assertAlmostEqual(calculate_percentile(data, 95.0), 48.0)
        self.assertAlmostEqual(calculate_percentile(data, 100.0), 50.0)

    def test_unsorted_input_is_handled_correctly(self) -> None:
        data = [50.0, 10.0, 40.0, 20.0, 30.0]
        self.assertAlmostEqual(calculate_percentile(data, 50.0), 30.0)


class TestDistributionStatistics(unittest.TestCase):
    """Test compute_distribution_stats."""

    def test_empty_data(self) -> None:
        stats = compute_distribution_stats([])
        self.assertEqual(stats["count"], 0)
        self.assertEqual(stats["mean"], 0.0)

    def test_single_element(self) -> None:
        stats = compute_distribution_stats([100.0])
        self.assertEqual(stats["count"], 1)
        self.assertEqual(stats["min"], 100.0)
        self.assertEqual(stats["max"], 100.0)
        self.assertEqual(stats["mean"], 100.0)
        self.assertEqual(stats["stdev"], 0.0)
        self.assertEqual(stats["p50"], 100.0)

    def test_multi_element_stats(self) -> None:
        data = [10.0, 20.0, 30.0, 40.0, 50.0]
        stats = compute_distribution_stats(data)
        self.assertEqual(stats["count"], 5)
        self.assertEqual(stats["min"], 10.0)
        self.assertEqual(stats["max"], 50.0)
        self.assertAlmostEqual(stats["mean"], 30.0)
        # sample stdev of [10, 20, 30, 40, 50] with n-1: sqrt(250) ≈ 15.811
        self.assertAlmostEqual(stats["stdev"], 15.811388, places=4)
        self.assertAlmostEqual(stats["p50"], 30.0)
        self.assertAlmostEqual(stats["p95"], 48.0)


# ---------------------------------------------------------------------------
# Workload Generator & Reproducibility Tests
# ---------------------------------------------------------------------------

class TestWorkloadGenerator(unittest.TestCase):
    """Test deterministic workload generation."""

    def test_same_seed_produces_identical_workload(self) -> None:
        config = _test_config()
        w1, f1, p1 = generate_trial_workload(config, trial_idx=1, base_seed=123)
        w2, f2, p2 = generate_trial_workload(config, trial_idx=1, base_seed=123)

        self.assertEqual(len(w1), len(w2))
        self.assertEqual(f1, f2)
        for e1, e2 in zip(w1, w2):
            self.assertEqual(e1.time, e2.time)
            self.assertEqual(e1.dataset_name, e2.dataset_name)
            self.assertEqual(e1.version, e2.version)

    def test_different_trial_idx_produces_different_times(self) -> None:
        config = _test_config()
        w1, f1, _ = generate_trial_workload(config, trial_idx=1, base_seed=123)
        w2, f2, _ = generate_trial_workload(config, trial_idx=2, base_seed=123)

        self.assertNotEqual(f1, f2)

    def test_duplicate_injection(self) -> None:
        config = _test_config()
        # 3 required datasets + 1 injected duplicate = 4 events
        w_dup, _, _ = generate_trial_workload(config, trial_idx=0, inject_duplicate=True)
        w_no_dup, _, _ = generate_trial_workload(config, trial_idx=0, inject_duplicate=False)

        self.assertEqual(len(w_dup), 4)
        self.assertEqual(len(w_no_dup), 3)


# ---------------------------------------------------------------------------
# End-to-End Benchmark Suite Execution & Validation
# ---------------------------------------------------------------------------

class TestBenchmarkSuiteExecution(unittest.TestCase):
    """Test BenchmarkRunner execution, correctness, latency, and report generation."""

    def setUp(self) -> None:
        self.config = _test_config()
        self.runner = BenchmarkRunner(
            config=self.config,
            polling_intervals=[5.0, 15.0],
            trials_per_condition=5,
            base_seed=42,
            warmup_trials=2,
        )
        self.suite_result = self.runner.run_suite()

    def test_kpi1_trigger_correctness_is_100_percent(self) -> None:
        """KPI-1: Both approaches must agree 100% with the independent oracle."""
        self.assertEqual(
            self.suite_result.event_driven.kpi1_correctness.correctness_percentage,
            100.0,
        )
        for key, p_res in self.suite_result.polling_sweeps.items():
            self.assertEqual(
                p_res.kpi1_correctness.correctness_percentage,
                100.0,
            )

    def test_kpi2_duplicate_run_rate_is_zero(self) -> None:
        """KPI-2: Idempotent run creation ensures zero duplicate runs across all denominators."""
        ed_kpi2 = self.suite_result.event_driven.kpi2_duplicate_rate
        self.assertEqual(ed_kpi2.duplicate_rate_percentage, 0.0)
        self.assertEqual(ed_kpi2.duplicate_runs, 0)
        self.assertEqual(ed_kpi2.total_runs, 5)
        self.assertEqual(ed_kpi2.duplicate_events_ingested, 5)
        self.assertEqual(ed_kpi2.total_events_processed, 20)
        self.assertEqual(ed_kpi2.duplicate_rate_per_duplicate_event, 0.0)
        self.assertEqual(ed_kpi2.duplicate_rate_per_event, 0.0)
        self.assertEqual(ed_kpi2.compliance_status, "PASS_WITH_EXPLICIT_LIMITATIONS")
        self.assertTrue(len(ed_kpi2.compliance_rationale) > 0)

        for key, p_res in self.suite_result.polling_sweeps.items():
            p_kpi2 = p_res.kpi2_duplicate_rate
            self.assertEqual(p_kpi2.duplicate_rate_percentage, 0.0)
            self.assertEqual(p_kpi2.duplicate_runs, 0)
            self.assertEqual(p_kpi2.total_runs, 5)
            self.assertEqual(p_kpi2.duplicate_events_ingested, 5)
            self.assertEqual(p_kpi2.total_events_processed, 20)
            self.assertEqual(p_kpi2.duplicate_rate_per_duplicate_event, 0.0)
            self.assertEqual(p_kpi2.duplicate_rate_per_event, 0.0)
            self.assertEqual(p_kpi2.compliance_status, "NON_INFERIOR_BASELINE")

    def test_kpi3_event_driven_latency_is_zero(self) -> None:
        """KPI-3: Event-driven simulated latency is zero."""
        stats = self.suite_result.event_driven.kpi3_latency.simulated_latency_s
        self.assertEqual(stats["mean"], 0.0)
        self.assertEqual(stats["p50"], 0.0)
        self.assertEqual(stats["p95"], 0.0)

    def test_kpi3_polling_latency_is_positive_and_scales(self) -> None:
        """KPI-3: Polling simulated latency is positive and scales with interval."""
        p5 = self.suite_result.polling_sweeps["polling_5s"].kpi3_latency.simulated_latency_s
        p15 = self.suite_result.polling_sweeps["polling_15s"].kpi3_latency.simulated_latency_s

        self.assertGreater(p5["mean"], 0.0)
        self.assertGreater(p15["mean"], p5["mean"])
        self.assertLess(p5["p50"], 5.0)
        self.assertLess(p15["p50"], 15.0)

    def test_kpi4_blocked_diagnosis_measured_for_all_approaches(self) -> None:
        """KPI-4: Blocked-diagnosis time is measured and non-zero."""
        ed_b = self.suite_result.event_driven.kpi4_blocked_diagnosis
        self.assertGreater(ed_b.sample_count, 0)
        self.assertGreater(ed_b.diagnosis_time_ms["mean"], 0.0)

        for key, p_res in self.suite_result.polling_sweeps.items():
            p_b = p_res.kpi4_blocked_diagnosis
            self.assertGreater(p_b.sample_count, 0)
            self.assertGreater(p_b.diagnosis_time_ms["mean"], 0.0)

    def test_resource_profile_eval_counts_differ(self) -> None:
        """Polling wastes evaluations while event-driven only evaluates on events."""
        ed_evals = self.suite_result.event_driven.resource_profile.eval_count
        p5_evals = self.suite_result.polling_sweeps["polling_5s"].resource_profile.eval_count

        self.assertGreater(p5_evals, ed_evals)
        self.assertGreaterEqual(
            self.suite_result.event_driven.resource_profile.wall_clock_elapsed_ms, 0.0
        )
        self.assertGreaterEqual(
            self.suite_result.event_driven.resource_profile.process_cpu_time_ms, 0.0
        )
        self.assertIn(
            "GetProcessTimes",
            self.suite_result.event_driven.resource_profile.cpu_time_notes,
        )

    def test_json_and_markdown_serialization(self) -> None:
        """Verify machine-readable JSON and Markdown reports save and reload cleanly."""
        with tempfile.TemporaryDirectory() as tmp_dir:
            json_path = Path(tmp_dir) / "results.json"
            report_path = Path(tmp_dir) / "report.md"

            save_benchmark_json(self.suite_result, json_path)
            save_markdown_report(self.suite_result, report_path)

            self.assertTrue(json_path.exists())
            self.assertTrue(report_path.exists())

            # Verify JSON content
            with open(json_path, "r", encoding="utf-8") as f:
                loaded_data = json.load(f)
            self.assertEqual(loaded_data["pipeline_name"], self.config.pipeline_name)
            self.assertIn("polling_5s", loaded_data["polling_sweeps"])

            # Verify Markdown content contains KPI tables
            with open(report_path, "r", encoding="utf-8") as f:
                md_content = f.read()
            self.assertIn("KPI-1", md_content)
            self.assertIn("KPI-2", md_content)
            self.assertIn("KPI-3", md_content)
            self.assertIn("KPI-4", md_content)
            self.assertIn("Event-Driven", md_content)
            self.assertIn("Polling (5s)", md_content)


class TestSystemEnvironmentInspection(unittest.TestCase):
    """Test inspect_system_environment hardware and runtime discovery."""

    def test_inspect_system_environment_returns_valid_structure(self) -> None:
        env = inspect_system_environment()
        self.assertIsInstance(env, dict)
        self.assertIn("os", env)
        self.assertIn("python_version", env)
        self.assertIn("cpu_model", env)
        self.assertIn("logical_cpus", env)
        self.assertIn("total_ram_gb", env)
        self.assertIn("timer_notes", env)
        self.assertIn("perf_counter_resolution_ns", env)
        self.assertIn("process_time_resolution_ns", env)
        self.assertGreater(env["logical_cpus"], 0)
        self.assertGreater(env["perf_counter_resolution_ns"], 0.0)
        self.assertIn("GetProcessTimes", env["timer_notes"])


class TestResourceEnvelopeArtifacts(unittest.TestCase):
    """Test generating and saving resource-envelope artifacts (JSON and Markdown)."""

    def test_generate_and_save_resource_envelope(self) -> None:
        env = inspect_system_environment()
        report_text = generate_resource_envelope_report(env)
        self.assertIn("# DEAI-05 Host Resource Envelope Specification", report_text)
        self.assertIn("Host Compute Hardware", report_text)
        self.assertIn("High-Resolution Timing Subsystem", report_text)

        with tempfile.TemporaryDirectory() as tmp_dir:
            json_path = Path(tmp_dir) / "resource_envelope.json"
            md_path = Path(tmp_dir) / "resource_envelope.md"

            save_resource_envelope(env, json_path, md_path)

            self.assertTrue(json_path.exists())
            self.assertTrue(md_path.exists())

            with open(json_path, "r", encoding="utf-8") as f:
                loaded_env = json.load(f)
            self.assertEqual(loaded_env["os"], env["os"])
            self.assertEqual(loaded_env["cpu_model"], env["cpu_model"])


# ---------------------------------------------------------------------------
# Deterministic Scenarios & Oracle Verification Tests
# ---------------------------------------------------------------------------

class TestDeterministicScenarios(unittest.TestCase):
    """Test deterministic workload generation for all 6 benchmark scenarios."""

    def setUp(self) -> None:
        self.config = _test_config()

    def test_all_scenarios_generate_valid_workload(self) -> None:
        for sc in SCENARIOS_ALL:
            with self.subTest(scenario=sc):
                events, final_t, probe = generate_trial_workload(
                    self.config, trial_idx=0, base_seed=42, scenario=sc
                )
                self.assertGreater(len(events), 0)
                self.assertGreater(final_t, 0.0)
                self.assertIsNotNone(probe)
                for e in events:
                    self.assertIsNotNone(e.event.event_id)
                    self.assertIsNotNone(e.event.sequence)

    def test_scenario_seed_reproducibility(self) -> None:
        for sc in SCENARIOS_ALL:
            with self.subTest(scenario=sc):
                w1, t1, _ = generate_trial_workload(self.config, trial_idx=1, base_seed=123, scenario=sc)
                w2, t2, _ = generate_trial_workload(self.config, trial_idx=1, base_seed=123, scenario=sc)
                self.assertEqual(t1, t2)
                self.assertEqual(len(w1), len(w2))
                for e1, e2 in zip(w1, w2):
                    self.assertEqual(e1.time, e2.time)
                    self.assertEqual(e1.dataset_name, e2.dataset_name)
                    self.assertEqual(e1.version, e2.version)
                    self.assertEqual(e1.event.sequence, e2.event.sequence)

    def test_late_older_version_pattern(self) -> None:
        w, _, _ = generate_trial_workload(self.config, trial_idx=0, base_seed=42, scenario="late_older_version")
        first_ds = sorted(self.config.required_datasets)[0]
        ds_events = [e for e in w if e.dataset_name == first_ds]
        self.assertGreaterEqual(len(ds_events), 2)
        # First event is v2 with seq 2, second is v1 with seq 1
        self.assertEqual(ds_events[0].version, "v2")
        self.assertEqual(ds_events[0].event.sequence, 2)
        self.assertEqual(ds_events[1].version, "v1")
        self.assertEqual(ds_events[1].event.sequence, 1)

    def test_replay_after_trigger_pattern(self) -> None:
        w, _, _ = generate_trial_workload(self.config, trial_idx=0, base_seed=42, scenario="replay_after_trigger")
        req_count = len(self.config.required_datasets)
        # Should contain at least 2 full rounds of events
        self.assertEqual(len(w), req_count * 2)

    def test_crash_restart_pattern(self) -> None:
        w, _, _ = generate_trial_workload(self.config, trial_idx=0, base_seed=42, scenario="crash_restart")
        req_count = len(self.config.required_datasets)
        # Should contain req_count + 1 redelivery
        self.assertEqual(len(w), req_count + 1)


class TestBenchmarkRunnerScenarios(unittest.TestCase):
    """Test BenchmarkRunner scenario execution and reporting."""

    def setUp(self) -> None:
        self.config = _test_config()

    def test_benchmark_scenario_in_order(self) -> None:
        runner = BenchmarkRunner(
            config=self.config,
            polling_intervals=[5.0],
            trials_per_condition=2,
            base_seed=42,
            warmup_trials=0,
        )
        res = runner.benchmark_scenario("in_order")
        self.assertEqual(res["scenario_name"], "in_order")
        self.assertEqual(res["event_driven"]["kpi1_correctness_percentage"], 100.0)
        self.assertEqual(res["event_driven"]["kpi2_duplicate_rate_percentage"], 0.0)
        self.assertEqual(res["polling"]["polling_5s"]["status"], "MEASURED")
        self.assertEqual(res["polling"]["polling_5s"]["kpi1_correctness_percentage"], 100.0)

    def test_benchmark_scenario_crash_restart_polling_not_measured(self) -> None:
        runner = BenchmarkRunner(
            config=self.config,
            polling_intervals=[5.0],
            trials_per_condition=2,
            base_seed=42,
            warmup_trials=0,
        )
        res = runner.benchmark_scenario("crash_restart")
        self.assertEqual(res["scenario_name"], "crash_restart")
        self.assertEqual(res["event_driven"]["kpi1_correctness_percentage"], 100.0)
        self.assertEqual(res["event_driven"]["kpi2_duplicate_rate_percentage"], 0.0)
        self.assertEqual(res["polling"]["polling_5s"]["status"], "NOT_MEASURED")
        self.assertIn("no persistent state", res["polling"]["polling_5s"]["reason"])

    def test_markdown_report_includes_section_8(self) -> None:
        runner = BenchmarkRunner(
            config=self.config,
            polling_intervals=[5.0],
            trials_per_condition=1,
            base_seed=42,
            warmup_trials=0,
            scenario="in_order",
        )
        suite = runner.run_suite()
        report = generate_markdown_report(suite)
        self.assertIn("## 8. Hard-Case Benchmark Scenarios & Independent Oracle Verification", report)
        self.assertIn("in_order", report)
        self.assertIn("Polling Baseline Crash-Restart Limitation", report)
        self.assertIn("KPI-5", report)
        self.assertIn("KPI-6", report)

    def test_storage_ops_footprint_and_oracle_run_verification(self) -> None:
        from src.baselines.benchmark_runner import _count_exact_duplicate_events
        from src.baselines.polling_baseline import make_timed_event

        # New dataset versions must NOT be counted as duplicate events
        ver_upgrade = [
            make_timed_event(1.0, "users", "v1", sequence=1),
            make_timed_event(2.0, "users", "v2", sequence=2),
        ]
        self.assertEqual(_count_exact_duplicate_events(ver_upgrade), 0)
        dup_replay = [
            make_timed_event(1.0, "users", "v1", sequence=1),
            make_timed_event(2.0, "users", "v1", sequence=1),
        ]
        self.assertEqual(_count_exact_duplicate_events(dup_replay), 1)

        runner = BenchmarkRunner(
            config=self.config,
            polling_intervals=[5.0, 300.0],
            trials_per_condition=3,
            base_seed=42,
            warmup_trials=0,
        )
        suite = runner.run_suite()
        ed = suite.event_driven
        self.assertEqual(ed.run_verification["expected_runs"], 3)
        self.assertEqual(ed.run_verification["matched_runs"], 3)
        self.assertEqual(ed.run_verification["missing_runs"], 0)
        self.assertEqual(ed.run_verification["unexpected_runs"], 0)
        self.assertGreater(ed.resource_profile.state_bytes_avg, 0)
        self.assertGreater(ed.resource_profile.runs_bytes_avg, 0)
        p5_writes = suite.polling_sweeps["polling_5s"].resource_profile.storage_ops["totals"]["state_writes"]
        p300_writes = suite.polling_sweeps["polling_300s"].resource_profile.storage_ops["totals"]["state_writes"]
        self.assertLessEqual(p300_writes, p5_writes)

        late_sc = runner.benchmark_scenario("late_older_version", storage_mode="disk")
        self.assertEqual(late_sc["expected_runs"], 3)
        self.assertEqual(late_sc["event_driven"]["matched_runs"], 3)
        self.assertEqual(late_sc["event_driven"]["missing_runs"], 0)
        self.assertEqual(late_sc["event_driven"]["unexpected_runs"], 0)
        self.assertEqual(late_sc["event_driven"]["duplicate_events_ingested"], 0)
        self.assertEqual(late_sc["event_driven"]["stale_events_rejected"], 3)
        self.assertIsNone(late_sc["event_driven"]["duplicate_rate_per_duplicate_event"])
        self.assertEqual(late_sc["polling"]["polling_5s"]["matched_runs"], 3)

    def test_kpi2_zero_denominator_returns_none_not_zero_percent(self) -> None:
        from src.baselines.benchmark_runner import _compute_rate_pct, _fmt_pct

        self.assertIsNone(_compute_rate_pct(0, 0))
        self.assertEqual(_fmt_pct(None), "`N/A (0 denominator)`")
        self.assertEqual(_compute_rate_pct(0, 10), 0.0)
        self.assertEqual(_fmt_pct(0.0), "`0.00%`")


if __name__ == "__main__":
    unittest.main()
