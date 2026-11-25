"""
Tests for DEAI-05 storage abstraction, fairness, and backward compatibility.

Covers:
1. test_json_storage_round_trip: Save/load state and runs to disk with JsonFileStorage.
2. test_in_memory_storage_round_trip: Save/load state and runs in memory with InMemoryStorage.
3. test_independent_memory_storage_instances_do_not_leak_state: Isolation across instances and mutations.
4. test_legacy_constructor_compatibility: Orchestrator(config, state_dir) and RunRegistry(pipeline, state_dir).
5. test_existing_json_schema_compatibility: Exact JSON payload schema preservation for state and runs.
6. test_atomic_write_failure_preserves_old_file: Atomic NamedTempFile + os.fsync + os.replace failure safety.
7. test_both_approaches_produce_equivalent_logical_outcomes: compare_baselines parity across memory and disk.
8. test_benchmark_result_labels_accurately_identify_storage_mode: Storage mode metadata labeling.
9. test_crash_recovery_works_in_durable_storage_mode: Mid-workload crash recovery using JsonFileStorage.
10. test_unsupported_restart_combinations_not_misrepresented: crash_restart in memory marked NOT_MEASURED.
"""

import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from src.adapters.event_simulator import make_event
from src.baselines.benchmark_runner import (
    ApproachBenchmarkResult,
    BenchmarkRunner,
    BenchmarkSuiteResult,
)
from src.baselines.polling_baseline import (
    EventDrivenBaseline,
    PollingBaseline,
    compare_baselines,
    make_timed_event,
)
from src.engine.config_loader import load_pipeline_config
from src.engine.orchestrator import Orchestrator
from src.engine.run_registry import RunRegistry
from src.engine.state_store import initialize_state, load_state, save_state
from src.engine.storage import (
    InMemoryStorage,
    JsonFileStorage,
    RunRegistryError,
    StateStoreError,
    StorageError,
)
from src.models.dataset_event import DatasetEvent
from src.models.dataset_state import STATUS_MISSING, STATUS_READY, DatasetState
from src.models.logical_run import RUN_STATUS_PENDING, RUN_STATUS_TRIGGERED, LogicalRun
from src.models.pipeline_config import PipelineConfig
from src.models.process_result import OUTCOME_TRIGGERED


def _create_sample_config() -> PipelineConfig:
    return PipelineConfig(
        pipeline_name="storage_test_pipe",
        required_datasets=frozenset(["dataset_a", "dataset_b", "dataset_c"]),
        trigger_condition="ALL",
    )


class TestStorageAbstraction(unittest.TestCase):
    """Test suite for storage abstraction and execution fairness."""

    def setUp(self) -> None:
        self.config = _create_sample_config()

    def test_json_storage_round_trip(self) -> None:
        """1. Save and reload state and runs using JsonFileStorage across independent instances."""
        with tempfile.TemporaryDirectory() as tmp_dir:
            storage1 = JsonFileStorage(tmp_dir)

            # Initialize and save state
            states = storage1.initialize_state(self.config.pipeline_name, self.config.required_datasets)
            states["dataset_a"] = DatasetState(
                dataset_name="dataset_a",
                status=STATUS_READY,
                version="v100",
                accepted_sequence=1,
            )
            storage1.save_state(self.config.pipeline_name, states)

            # Save logical runs and trigger index
            run = LogicalRun(
                run_id="run_001",
                pipeline_name=self.config.pipeline_name,
                triggered_at="2026-11-08T12:00:00Z",
                trigger_versions={"dataset_a": "v100", "dataset_b": "v1", "dataset_c": "v1"},
                status=RUN_STATUS_TRIGGERED,
            )
            index = {"dataset_a=v100|dataset_b=v1|dataset_c=v1": "run_001"}
            storage1.save_runs(self.config.pipeline_name, [run], index)

            # Reload using a completely separate instance
            storage2 = JsonFileStorage(tmp_dir)
            loaded_states = storage2.load_state(self.config.pipeline_name, self.config.required_datasets)
            loaded_runs, loaded_index = storage2.load_runs(self.config.pipeline_name)

            self.assertEqual(loaded_states["dataset_a"].status, STATUS_READY)
            self.assertEqual(loaded_states["dataset_a"].version, "v100")
            self.assertEqual(loaded_states["dataset_a"].accepted_sequence, 1)
            self.assertEqual(loaded_states["dataset_b"].status, STATUS_MISSING)

            self.assertEqual(len(loaded_runs), 1)
            self.assertEqual(loaded_runs[0].run_id, "run_001")
            self.assertEqual(loaded_runs[0].status, RUN_STATUS_TRIGGERED)
            self.assertEqual(loaded_index, index)

            # Verify I/O stats tracking
            stats = storage2.stats
            self.assertGreaterEqual(stats["state_reads"], 1)
            self.assertGreaterEqual(stats["run_reads"], 1)

    def test_in_memory_storage_round_trip(self) -> None:
        """2. Save and reload state and runs using InMemoryStorage with deep copy isolation."""
        storage = InMemoryStorage()

        states = storage.initialize_state(self.config.pipeline_name, self.config.required_datasets)
        states["dataset_b"] = DatasetState(
            dataset_name="dataset_b",
            status=STATUS_READY,
            version="v200",
            accepted_sequence=2,
        )
        storage.save_state(self.config.pipeline_name, states)

        run = LogicalRun(
            run_id="mem_run_01",
            pipeline_name=self.config.pipeline_name,
            triggered_at="2026-11-08T12:05:00Z",
            trigger_versions={"dataset_a": "v1", "dataset_b": "v200", "dataset_c": "v1"},
            status=RUN_STATUS_PENDING,
        )
        index = {"key_b_200": "mem_run_01"}
        storage.save_runs(self.config.pipeline_name, [run], index)

        loaded_states = storage.load_state(self.config.pipeline_name, self.config.required_datasets)
        loaded_runs, loaded_index = storage.load_runs(self.config.pipeline_name)

        self.assertEqual(loaded_states["dataset_b"].status, STATUS_READY)
        self.assertEqual(loaded_states["dataset_b"].version, "v200")
        self.assertEqual(len(loaded_runs), 1)
        self.assertEqual(loaded_runs[0].run_id, "mem_run_01")
        self.assertEqual(loaded_runs[0].status, RUN_STATUS_PENDING)
        self.assertEqual(loaded_index, index)

        # Mutating the returned dictionary should NOT mutate internal storage
        loaded_states["dataset_b"].version = "MUTATED"
        fresh_states = storage.load_state(self.config.pipeline_name)
        self.assertEqual(fresh_states["dataset_b"].version, "v200")

    def test_independent_memory_storage_instances_do_not_leak_state(self) -> None:
        """3. Verify separate InMemoryStorage instances remain strictly isolated."""
        mem1 = InMemoryStorage()
        mem2 = InMemoryStorage()

        states1 = mem1.initialize_state(self.config.pipeline_name, self.config.required_datasets)
        states1["dataset_a"] = DatasetState(
            dataset_name="dataset_a",
            status=STATUS_READY,
            version="v1",
            accepted_sequence=1,
        )
        mem1.save_state(self.config.pipeline_name, states1)

        # mem2 has not been initialized for this pipeline
        states2 = mem2.load_state(self.config.pipeline_name, self.config.required_datasets)
        self.assertEqual(states2["dataset_a"].status, STATUS_MISSING)

        # Runs saved in mem1 do not exist in mem2
        run = LogicalRun(
            run_id="r1",
            pipeline_name=self.config.pipeline_name,
            triggered_at="2026-11-08T12:00:00Z",
            trigger_versions={"dataset_a": "v1"},
            status=RUN_STATUS_TRIGGERED,
        )
        mem1.save_runs(self.config.pipeline_name, [run], {"k1": "r1"})

        runs2, idx2 = mem2.load_runs(self.config.pipeline_name)
        self.assertEqual(runs2, [])
        self.assertEqual(idx2, {})

    def test_legacy_constructor_compatibility(self) -> None:
        """4. Verify legacy constructors Orchestrator(config, state_dir) and RunRegistry(pipeline, state_dir)."""
        with tempfile.TemporaryDirectory() as tmp_dir:
            orch = Orchestrator(self.config, state_dir=tmp_dir)
            self.assertIsInstance(orch.storage, JsonFileStorage)
            self.assertEqual(Path(orch.state_dir), Path(tmp_dir))

            reg = RunRegistry(self.config.pipeline_name, state_dir=tmp_dir)
            self.assertIsInstance(reg.storage, JsonFileStorage)
            self.assertEqual(Path(reg.state_dir), Path(tmp_dir))

            # Trigger an event and verify state file exists at expected path
            event_a = make_event("dataset_a", "v1", sequence=1)
            orch.process(event_a)

            state_file = Path(tmp_dir) / f"{self.config.pipeline_name}_state.json"
            self.assertTrue(state_file.exists())

    def test_existing_json_schema_compatibility(self) -> None:
        """5. Ensure JsonFileStorage generates exact JSON schema matching legacy format."""
        with tempfile.TemporaryDirectory() as tmp_dir:
            storage = JsonFileStorage(tmp_dir)

            states = storage.initialize_state(self.config.pipeline_name, self.config.required_datasets)
            states["dataset_a"] = DatasetState(
                dataset_name="dataset_a",
                status=STATUS_READY,
                version="v1",
                last_updated="2026-11-08T10:00:00Z",
                accepted_sequence=1,
            )
            storage.save_state(self.config.pipeline_name, states)

            state_file = Path(tmp_dir) / f"{self.config.pipeline_name}_state.json"
            with open(state_file, "r", encoding="utf-8") as f:
                state_doc = json.load(f)

            self.assertEqual(state_doc["pipeline_name"], self.config.pipeline_name)
            self.assertIn("saved_at", state_doc)
            self.assertIn("datasets", state_doc)
            self.assertIsInstance(state_doc["datasets"], list)
            ds_dict = {d["dataset_name"]: d for d in state_doc["datasets"]}
            self.assertEqual(ds_dict["dataset_a"]["status"], STATUS_READY)
            self.assertEqual(ds_dict["dataset_a"]["version"], "v1")
            self.assertEqual(ds_dict["dataset_a"]["accepted_sequence"], 1)

            run = LogicalRun(
                run_id="run_schema_test",
                pipeline_name=self.config.pipeline_name,
                triggered_at="2026-11-08T10:05:00Z",
                trigger_versions={"dataset_a": "v1"},
                status=RUN_STATUS_TRIGGERED,
            )
            storage.save_runs(self.config.pipeline_name, [run], {"k_schema": "run_schema_test"})

            runs_file = Path(tmp_dir) / f"{self.config.pipeline_name}_runs.json"
            with open(runs_file, "r", encoding="utf-8") as f:
                runs_doc = json.load(f)

            self.assertEqual(runs_doc["pipeline_name"], self.config.pipeline_name)
            self.assertIn("saved_at", runs_doc)
            self.assertIn("runs", runs_doc)
            self.assertEqual(len(runs_doc["runs"]), 1)
            self.assertEqual(runs_doc["runs"][0]["run_id"], "run_schema_test")
            self.assertEqual(runs_doc["runs"][0]["trigger_key"], "k_schema")

    def test_atomic_write_failure_preserves_old_file(self) -> None:
        """6. Failure during atomic replace preserves existing file and cleans up tempfile."""
        with tempfile.TemporaryDirectory() as tmp_dir:
            storage = JsonFileStorage(tmp_dir)
            states = storage.initialize_state(self.config.pipeline_name, self.config.required_datasets)
            states["dataset_a"] = DatasetState(
                dataset_name="dataset_a",
                status=STATUS_READY,
                version="v_original",
                accepted_sequence=1,
            )
            storage.save_state(self.config.pipeline_name, states)

            state_file = Path(tmp_dir) / f"{self.config.pipeline_name}_state.json"
            with open(state_file, "r", encoding="utf-8") as f:
                orig_content = f.read()

            # Attempt a save with injected replace failure
            updated_states = dict(states)
            updated_states["dataset_a"] = DatasetState(
                dataset_name="dataset_a",
                status=STATUS_READY,
                version="v_corrupted",
                accepted_sequence=2,
            )

            with patch("os.replace", side_effect=OSError("Disk full simulation")):
                with self.assertRaises(StateStoreError):
                    storage.save_state(self.config.pipeline_name, updated_states)

            # Original file MUST remain intact
            with open(state_file, "r", encoding="utf-8") as f:
                after_content = f.read()
            self.assertEqual(orig_content, after_content)

            # Verify no leaked .tmp files
            tmp_files = list(Path(tmp_dir).glob("*.tmp"))
            self.assertEqual(tmp_files, [])

    def test_both_approaches_produce_equivalent_logical_outcomes(self) -> None:
        """7. compare_baselines verifies semantic equivalence across both memory and disk storage modes."""
        workload = [
            make_timed_event(10.0, "dataset_a", "v1", sequence=1),
            make_timed_event(20.0, "dataset_b", "v1", sequence=1),
            make_timed_event(30.0, "dataset_c", "v1", sequence=1),
            make_timed_event(35.0, "dataset_a", "v1", sequence=1),  # duplicate
        ]

        # Memory mode comparison
        comp_mem = compare_baselines(
            config=self.config,
            workload=workload,
            polling_interval=5.0,
            storage_mode="memory",
        )
        self.assertTrue(comp_mem.semantics_equivalent)
        self.assertEqual(comp_mem.event_driven.trigger_count, 1)
        self.assertEqual(comp_mem.polling.trigger_count, 1)

        # Disk mode comparison
        comp_disk = compare_baselines(
            config=self.config,
            workload=workload,
            polling_interval=5.0,
            storage_mode="disk",
        )
        self.assertTrue(comp_disk.semantics_equivalent)
        self.assertEqual(comp_disk.event_driven.trigger_count, 1)
        self.assertEqual(comp_disk.polling.trigger_count, 1)

    def test_benchmark_result_labels_accurately_identify_storage_mode(self) -> None:
        """8. Benchmark suite and approach result records accurately document storage_mode."""
        runner = BenchmarkRunner(
            config=self.config,
            polling_intervals=[5.0],
            trials_per_condition=1,
            warmup_trials=0,
            storage_mode="both",
        )
        suite = runner.run_suite()

        self.assertEqual(suite.storage_mode, "both")
        self.assertEqual(suite.storage_modes, ["disk", "memory"])
        self.assertIn("disk", suite.results_by_storage_mode)
        self.assertIn("memory", suite.results_by_storage_mode)

        disk_ed = suite.results_by_storage_mode["disk"]["event_driven"]
        self.assertEqual(disk_ed.storage_mode, "disk")

        mem_ed = suite.results_by_storage_mode["memory"]["event_driven"]
        self.assertEqual(mem_ed.storage_mode, "memory")

    def test_crash_recovery_works_in_durable_storage_mode(self) -> None:
        """9. Verify durable process crash recovery when using JsonFileStorage."""
        with tempfile.TemporaryDirectory() as tmp_dir:
            storage1 = JsonFileStorage(tmp_dir)
            orch1 = Orchestrator(self.config, storage=storage1)

            # Ingest 2 of 3 datasets
            r1 = orch1.process(make_event("dataset_a", "v1", sequence=1))
            r2 = orch1.process(make_event("dataset_b", "v1", sequence=1))
            self.assertNotEqual(r1.outcome, OUTCOME_TRIGGERED)
            self.assertNotEqual(r2.outcome, OUTCOME_TRIGGERED)
            del orch1

            # Restart orchestrator from existing directory
            storage2 = JsonFileStorage(tmp_dir)
            orch2 = Orchestrator(self.config, storage=storage2)

            self.assertEqual(orch2.states["dataset_a"].status, STATUS_READY)
            self.assertEqual(orch2.states["dataset_b"].status, STATUS_READY)
            self.assertEqual(orch2.states["dataset_c"].status, STATUS_MISSING)

            # Ingest final dataset
            r3 = orch2.process(make_event("dataset_c", "v1", sequence=1))
            self.assertEqual(r3.outcome, OUTCOME_TRIGGERED)
            self.assertEqual(len(orch2.run_registry.all_runs), 1)

    def test_unsupported_restart_combinations_not_misrepresented(self) -> None:
        """10. Ephemeral in-memory restart is explicitly marked NOT_MEASURED for both baselines."""
        runner = BenchmarkRunner(
            config=self.config,
            polling_intervals=[5.0, 15.0],
            trials_per_condition=2,
            warmup_trials=0,
        )
        res = runner.benchmark_scenario("crash_restart", storage_mode="memory")

        self.assertEqual(res["scenario_name"], "crash_restart")
        self.assertEqual(res["storage_mode"], "memory")
        self.assertEqual(res["event_driven"]["status"], "NOT_MEASURED")
        self.assertIn("InMemoryStorage is ephemeral", res["event_driven"]["reason"])

        for key, p_data in res["polling"].items():
            self.assertEqual(p_data["status"], "NOT_MEASURED")
            self.assertIn("InMemoryStorage is ephemeral", p_data["reason"])

    def test_orchestrator_routes_saves_through_injected_storage_interface(self) -> None:
        """Orchestrator must call storage.save_state() directly instead of bypassing JsonFileStorage."""
        class SpyJsonStorage(JsonFileStorage):
            def __init__(self, state_dir) -> None:
                super().__init__(state_dir)
                self.save_state_calls = 0

            def save_state(self, pipeline_name, states) -> None:
                self.save_state_calls += 1
                super().save_state(pipeline_name, states)

        with tempfile.TemporaryDirectory() as tmp_dir:
            spy = SpyJsonStorage(tmp_dir)
            orch = Orchestrator(self.config, storage=spy)
            init_calls = spy.save_state_calls
            orch.process(make_event("dataset_a", "v1", sequence=1))
            self.assertEqual(spy.save_state_calls, init_calls + 1)
            self.assertEqual(spy.stats["state_writes"], init_calls + 1)

    def test_failed_save_does_not_increment_successful_write_stats_or_mutate_state(self) -> None:
        """Failed JsonFileStorage.save_state must not increment state_writes or corrupt orchestrator state."""
        with tempfile.TemporaryDirectory() as tmp_dir:
            storage = JsonFileStorage(tmp_dir)
            orch = Orchestrator(self.config, storage=storage)
            orch.process(make_event("dataset_a", "v1", sequence=1))
            writes_before = storage.stats["state_writes"]

            with patch("os.replace", side_effect=OSError("Simulated disk failure")):
                with self.assertRaises(StateStoreError):
                    orch.process(make_event("dataset_b", "v1", sequence=1))

            self.assertEqual(storage.stats["state_writes"], writes_before)
            self.assertEqual(orch.states["dataset_b"].status, STATUS_MISSING)


if __name__ == "__main__":
    unittest.main()
