"""
Unit tests for the run registry (src/engine/run_registry.py).

Covers trigger-key derivation, run creation, duplicate detection,
JSON persistence, and round-trip loading.
"""

import json
import tempfile
import unittest
from pathlib import Path

from src.engine.run_registry import RunRegistry, RunRegistryError, build_trigger_key
from src.models.dataset_state import DatasetState, STATUS_READY, STATUS_MISSING
from src.models.logical_run import RUN_STATUS_PENDING, RUN_STATUS_TRIGGERED
from src.models.pipeline_config import PipelineConfig


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _cfg(name: str = "test_pipeline", datasets=("ds_a", "ds_b")) -> PipelineConfig:
    return PipelineConfig(
        pipeline_name=name,
        required_datasets=frozenset(datasets),
        trigger_condition="ALL",
    )


def _ready(dataset_name: str, version: str) -> DatasetState:
    return DatasetState(
        dataset_name=dataset_name,
        status=STATUS_READY,
        version=version,
        last_updated="2026-01-01T00:00:00+00:00",
    )


def _missing(dataset_name: str) -> DatasetState:
    return DatasetState(dataset_name=dataset_name, status=STATUS_MISSING)


class _TmpDir:
    def __enter__(self) -> Path:
        self._tmp = tempfile.TemporaryDirectory()
        return Path(self._tmp.name)

    def __exit__(self, *_) -> None:
        self._tmp.cleanup()


# ---------------------------------------------------------------------------
# Trigger-key derivation
# ---------------------------------------------------------------------------

class TestBuildTriggerKey(unittest.TestCase):

    def test_key_is_64_char_hex(self) -> None:
        config = _cfg()
        states = {"ds_a": _ready("ds_a", "v1"), "ds_b": _ready("ds_b", "v1")}
        key = build_trigger_key(config, states)
        self.assertEqual(len(key), 64)
        int(key, 16)  # must be valid hex

    def test_same_input_same_key(self) -> None:
        config = _cfg()
        states = {"ds_a": _ready("ds_a", "v1"), "ds_b": _ready("ds_b", "v1")}
        self.assertEqual(build_trigger_key(config, states), build_trigger_key(config, states))

    def test_different_version_different_key(self) -> None:
        config = _cfg()
        states_v1 = {"ds_a": _ready("ds_a", "v1"), "ds_b": _ready("ds_b", "v1")}
        states_v2 = {"ds_a": _ready("ds_a", "v2"), "ds_b": _ready("ds_b", "v1")}
        self.assertNotEqual(build_trigger_key(config, states_v1), build_trigger_key(config, states_v2))

    def test_different_pipeline_name_different_key(self) -> None:
        states = {"ds_a": _ready("ds_a", "v1"), "ds_b": _ready("ds_b", "v1")}
        key1 = build_trigger_key(_cfg("pipeline_x"), states)
        key2 = build_trigger_key(_cfg("pipeline_y"), states)
        self.assertNotEqual(key1, key2)

    def test_key_is_order_independent(self) -> None:
        """Dataset insertion order in the states dict must not affect the key."""
        config = _cfg()
        states_ab = {"ds_a": _ready("ds_a", "v1"), "ds_b": _ready("ds_b", "v1")}
        states_ba = {"ds_b": _ready("ds_b", "v1"), "ds_a": _ready("ds_a", "v1")}
        self.assertEqual(build_trigger_key(config, states_ab), build_trigger_key(config, states_ba))

    def test_missing_dataset_version_treated_as_missing(self) -> None:
        """A dataset absent from states still produces a key (uses 'MISSING')."""
        config = _cfg()
        states = {"ds_a": _ready("ds_a", "v1")}  # ds_b absent
        key = build_trigger_key(config, states)
        self.assertIsInstance(key, str)
        self.assertEqual(len(key), 64)


# ---------------------------------------------------------------------------
# RunRegistry — creation and lookup
# ---------------------------------------------------------------------------

class TestRunRegistryCreateAndFind(unittest.TestCase):

    def test_find_run_returns_none_for_unknown_key(self) -> None:
        with _TmpDir() as state_dir:
            reg = RunRegistry("p", state_dir)
            self.assertIsNone(reg.find_run("nonexistent"))

    def test_create_run_returns_logical_run(self) -> None:
        config = _cfg()
        states = {"ds_a": _ready("ds_a", "v1"), "ds_b": _ready("ds_b", "v1")}
        with _TmpDir() as state_dir:
            reg = RunRegistry(config.pipeline_name, state_dir)
            key = build_trigger_key(config, states)
            run = reg.create_run(key, config, states)
            self.assertEqual(run.pipeline_name, config.pipeline_name)
            self.assertIn("ds_a", run.trigger_versions)
            self.assertEqual(run.trigger_versions["ds_a"], "v1")

    def test_find_run_after_create(self) -> None:
        config = _cfg()
        states = {"ds_a": _ready("ds_a", "v1"), "ds_b": _ready("ds_b", "v1")}
        with _TmpDir() as state_dir:
            reg = RunRegistry(config.pipeline_name, state_dir)
            key = build_trigger_key(config, states)
            created = reg.create_run(key, config, states)
            found = reg.find_run(key)
            self.assertIsNotNone(found)
            self.assertEqual(found.run_id, created.run_id)

    def test_all_runs_empty_initially(self) -> None:
        with _TmpDir() as state_dir:
            reg = RunRegistry("p", state_dir)
            self.assertEqual(reg.all_runs, [])

    def test_all_runs_contains_created_run(self) -> None:
        config = _cfg()
        states = {"ds_a": _ready("ds_a", "v1"), "ds_b": _ready("ds_b", "v1")}
        with _TmpDir() as state_dir:
            reg = RunRegistry(config.pipeline_name, state_dir)
            key = build_trigger_key(config, states)
            reg.create_run(key, config, states)
            self.assertEqual(len(reg.all_runs), 1)

    def test_two_different_keys_create_two_runs(self) -> None:
        config = _cfg()
        states_v1 = {"ds_a": _ready("ds_a", "v1"), "ds_b": _ready("ds_b", "v1")}
        states_v2 = {"ds_a": _ready("ds_a", "v2"), "ds_b": _ready("ds_b", "v1")}
        with _TmpDir() as state_dir:
            reg = RunRegistry(config.pipeline_name, state_dir)
            reg.create_run(build_trigger_key(config, states_v1), config, states_v1)
            reg.create_run(build_trigger_key(config, states_v2), config, states_v2)
            self.assertEqual(len(reg.all_runs), 2)

    def test_run_id_is_non_empty(self) -> None:
        config = _cfg()
        states = {"ds_a": _ready("ds_a", "v1"), "ds_b": _ready("ds_b", "v1")}
        with _TmpDir() as state_dir:
            reg = RunRegistry(config.pipeline_name, state_dir)
            key = build_trigger_key(config, states)
            run = reg.create_run(key, config, states)
            self.assertTrue(len(run.run_id) > 0)

    def test_run_triggered_at_is_non_empty(self) -> None:
        config = _cfg()
        states = {"ds_a": _ready("ds_a", "v1"), "ds_b": _ready("ds_b", "v1")}
        with _TmpDir() as state_dir:
            reg = RunRegistry(config.pipeline_name, state_dir)
            key = build_trigger_key(config, states)
            run = reg.create_run(key, config, states)
            self.assertTrue(len(run.triggered_at) > 0)


# ---------------------------------------------------------------------------
# RunRegistry — JSON persistence
# ---------------------------------------------------------------------------

class TestRunRegistryPersistence(unittest.TestCase):

    def test_registry_file_is_created_after_first_run(self) -> None:
        config = _cfg()
        states = {"ds_a": _ready("ds_a", "v1"), "ds_b": _ready("ds_b", "v1")}
        with _TmpDir() as state_dir:
            reg = RunRegistry(config.pipeline_name, state_dir)
            key = build_trigger_key(config, states)
            reg.create_run(key, config, states)
            self.assertTrue((state_dir / "test_pipeline_runs.json").exists())

    def test_registry_file_is_valid_json(self) -> None:
        config = _cfg()
        states = {"ds_a": _ready("ds_a", "v1"), "ds_b": _ready("ds_b", "v1")}
        with _TmpDir() as state_dir:
            reg = RunRegistry(config.pipeline_name, state_dir)
            key = build_trigger_key(config, states)
            reg.create_run(key, config, states)
            raw = (state_dir / "test_pipeline_runs.json").read_text()
            data = json.loads(raw)
            self.assertIn("runs", data)

    def test_fresh_registry_loads_existing_runs(self) -> None:
        config = _cfg()
        states = {"ds_a": _ready("ds_a", "v1"), "ds_b": _ready("ds_b", "v1")}
        with _TmpDir() as state_dir:
            reg1 = RunRegistry(config.pipeline_name, state_dir)
            key = build_trigger_key(config, states)
            created = reg1.create_run(key, config, states)

            reg2 = RunRegistry(config.pipeline_name, state_dir)
            self.assertEqual(len(reg2.all_runs), 1)
            self.assertEqual(reg2.all_runs[0].run_id, created.run_id)

    def test_fresh_registry_finds_existing_run_by_key(self) -> None:
        config = _cfg()
        states = {"ds_a": _ready("ds_a", "v1"), "ds_b": _ready("ds_b", "v1")}
        with _TmpDir() as state_dir:
            reg1 = RunRegistry(config.pipeline_name, state_dir)
            key = build_trigger_key(config, states)
            reg1.create_run(key, config, states)

            reg2 = RunRegistry(config.pipeline_name, state_dir)
            found = reg2.find_run(key)
            self.assertIsNotNone(found)

    def test_no_file_means_empty_registry(self) -> None:
        with _TmpDir() as state_dir:
            reg = RunRegistry("nonexistent_pipeline", state_dir)
            self.assertEqual(reg.all_runs, [])


class TestAtomicRunRegistryPersistence(unittest.TestCase):
    """Tests verifying atomic file replacement and cleanup in RunRegistry._save()."""

    def test_temporary_files_are_cleaned_up_on_successful_save(self) -> None:
        config = _cfg()
        states = {"ds_a": _ready("ds_a", "v1"), "ds_b": _ready("ds_b", "v1")}
        with _TmpDir() as state_dir:
            reg = RunRegistry(config.pipeline_name, state_dir)
            key = build_trigger_key(config, states)
            reg.create_run(key, config, states)

            registry_file = state_dir / f"{config.pipeline_name}_runs.json"
            self.assertTrue(registry_file.exists())

            tmp_files = list(state_dir.glob("*.tmp"))
            self.assertEqual(tmp_files, [])

    def test_existing_runs_preserved_when_replacement_fails(self) -> None:
        config = _cfg()
        states1 = {"ds_a": _ready("ds_a", "v1"), "ds_b": _ready("ds_b", "v1")}
        states2 = {"ds_a": _ready("ds_a", "v2"), "ds_b": _ready("ds_b", "v2")}

        with _TmpDir() as state_dir:
            reg = RunRegistry(config.pipeline_name, state_dir)
            key1 = build_trigger_key(config, states1)
            run1 = reg.create_run(key1, config, states1)

            key2 = build_trigger_key(config, states2)
            from unittest.mock import patch
            with patch("os.replace", side_effect=OSError("Disk failure on registry replace")):
                with self.assertRaises(RunRegistryError):
                    reg.create_run(key2, config, states2)

            # Reload fresh registry from disk: original run must be preserved
            fresh_reg = RunRegistry(config.pipeline_name, state_dir)
            self.assertEqual(len(fresh_reg.all_runs), 1)
            self.assertEqual(fresh_reg.all_runs[0].run_id, run1.run_id)

            # Confirm temporary files were cleaned up
            tmp_files = list(state_dir.glob("*.tmp"))
            self.assertEqual(tmp_files, [])


class TestRunRegistryUniqueness(unittest.TestCase):
    """Regression tests enforcing single-process logical run uniqueness and safe persistence."""

    def test_repeated_create_run_same_key_returns_existing_without_duplicate(self) -> None:
        config = _cfg()
        states = {"ds_a": _ready("ds_a", "v1"), "ds_b": _ready("ds_b", "v1")}
        key = build_trigger_key(config, states)

        with _TmpDir() as state_dir:
            reg = RunRegistry(config.pipeline_name, state_dir)
            r1 = reg.create_run(key, config, states, status=RUN_STATUS_TRIGGERED)
            r2 = reg.create_run(key, config, states, status=RUN_STATUS_TRIGGERED)

            self.assertEqual(r2.run_id, r1.run_id)
            self.assertEqual(len(reg.all_runs), 1)

    def test_repeated_create_run_preserves_pending_run_id_and_status(self) -> None:
        config = _cfg()
        states = {"ds_a": _ready("ds_a", "v1"), "ds_b": _ready("ds_b", "v1")}
        key = build_trigger_key(config, states)

        with _TmpDir() as state_dir:
            reg = RunRegistry(config.pipeline_name, state_dir)
            r1 = reg.create_run(key, config, states, status=RUN_STATUS_PENDING)
            r2 = reg.create_run(key, config, states, status=RUN_STATUS_PENDING)

            self.assertEqual(r2.run_id, r1.run_id)
            self.assertEqual(r2.status, RUN_STATUS_PENDING)
            self.assertEqual(r2.trigger_versions, r1.trigger_versions)
            self.assertEqual(len(reg.all_runs), 1)

    def test_repeated_create_run_does_not_reset_triggered_to_pending(self) -> None:
        config = _cfg()
        states = {"ds_a": _ready("ds_a", "v1"), "ds_b": _ready("ds_b", "v1")}
        key = build_trigger_key(config, states)

        with _TmpDir() as state_dir:
            reg = RunRegistry(config.pipeline_name, state_dir)
            r1 = reg.create_run(key, config, states, status=RUN_STATUS_TRIGGERED)
            r2 = reg.create_run(key, config, states, status=RUN_STATUS_PENDING)

            self.assertEqual(r2.run_id, r1.run_id)
            self.assertEqual(r2.status, RUN_STATUS_TRIGGERED)
            self.assertEqual(reg.all_runs[0].status, RUN_STATUS_TRIGGERED)

    def test_create_run_conflicting_metadata_raises_error(self) -> None:
        config = _cfg()
        states_v1 = {"ds_a": _ready("ds_a", "v1"), "ds_b": _ready("ds_b", "v1")}
        states_v2 = {"ds_a": _ready("ds_a", "v2"), "ds_b": _ready("ds_b", "v1")}
        key = build_trigger_key(config, states_v1)

        with _TmpDir() as state_dir:
            reg = RunRegistry(config.pipeline_name, state_dir)
            r1 = reg.create_run(key, config, states_v1, status=RUN_STATUS_TRIGGERED)

            # Supplying conflicting version metadata under the same trigger key must raise
            with self.assertRaises((RunRegistryError, ValueError)):
                reg.create_run(key, config, states_v2, status=RUN_STATUS_TRIGGERED)

            # Supplying a different pipeline_name under the same trigger key must raise
            other_cfg = _cfg(name="other_pipeline")
            with self.assertRaises((RunRegistryError, ValueError)):
                reg.create_run(key, other_cfg, states_v1, status=RUN_STATUS_TRIGGERED)

            # Existing run remains untouched
            self.assertEqual(len(reg.all_runs), 1)
            self.assertEqual(reg.all_runs[0].run_id, r1.run_id)
            self.assertEqual(reg.all_runs[0].trigger_versions, {"ds_a": "v1", "ds_b": "v1"})

    def test_duplicate_prevention_persists_across_reopen(self) -> None:
        config = _cfg()
        states = {"ds_a": _ready("ds_a", "v1"), "ds_b": _ready("ds_b", "v1")}
        key = build_trigger_key(config, states)

        with _TmpDir() as state_dir:
            reg1 = RunRegistry(config.pipeline_name, state_dir)
            r1 = reg1.create_run(key, config, states, status=RUN_STATUS_TRIGGERED)

            reg2 = RunRegistry(config.pipeline_name, state_dir)
            r2 = reg2.create_run(key, config, states, status=RUN_STATUS_PENDING)

            self.assertEqual(r2.run_id, r1.run_id)
            self.assertEqual(r2.status, RUN_STATUS_TRIGGERED)
            self.assertEqual(len(reg2.all_runs), 1)

    def test_failed_save_does_not_corrupt_in_memory_registry(self) -> None:
        config = _cfg()
        states1 = {"ds_a": _ready("ds_a", "v1"), "ds_b": _ready("ds_b", "v1")}
        states2 = {"ds_a": _ready("ds_a", "v2"), "ds_b": _ready("ds_b", "v1")}
        key1 = build_trigger_key(config, states1)
        key2 = build_trigger_key(config, states2)

        with _TmpDir() as state_dir:
            reg = RunRegistry(config.pipeline_name, state_dir)
            r1 = reg.create_run(key1, config, states1, status=RUN_STATUS_TRIGGERED)

            from unittest.mock import patch
            with patch("os.replace", side_effect=OSError("Simulated disk failure")):
                with self.assertRaises(RunRegistryError):
                    reg.create_run(key2, config, states2, status=RUN_STATUS_PENDING)

            # In-memory registry must remain consistent with disk
            self.assertEqual(len(reg.all_runs), 1)
            self.assertEqual(reg.all_runs[0].run_id, r1.run_id)
            self.assertIsNone(reg.find_run(key2))

            # Subsequent update failure must also preserve in-memory status
            with patch("os.replace", side_effect=OSError("Simulated disk failure")):
                with self.assertRaises(RunRegistryError):
                    reg.update_run_status(r1.run_id, RUN_STATUS_PENDING)
            self.assertEqual(reg.all_runs[0].status, RUN_STATUS_TRIGGERED)


if __name__ == "__main__":
    unittest.main()
