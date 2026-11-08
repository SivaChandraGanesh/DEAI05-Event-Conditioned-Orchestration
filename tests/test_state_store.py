"""
Tests for state persistence (src/engine/state_store.py).

All tests use the Python standard library (unittest + tempfile).
No external dependencies.
"""

import json
import tempfile
import unittest
from pathlib import Path

from src.engine.state_store import initialize_state, load_state, save_state, StateStoreError
from src.models.dataset_state import DatasetState, STATUS_MISSING, STATUS_READY
from src.models.pipeline_config import PipelineConfig


def _make_config(
    pipeline_name: str = "test_pipeline",
    required_datasets: tuple = ("ds_a", "ds_b"),
    trigger_condition: str = "ALL",
) -> PipelineConfig:
    return PipelineConfig(
        pipeline_name=pipeline_name,
        required_datasets=frozenset(required_datasets),
        trigger_condition=trigger_condition,
    )


class TestInitializeState(unittest.TestCase):
    """Tests for initialize_state()."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.state_dir = Path(self.tmp.name)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_returns_dict_of_dataset_states(self) -> None:
        config = _make_config()
        states = initialize_state(config, self.state_dir)
        self.assertIsInstance(states, dict)
        for value in states.values():
            self.assertIsInstance(value, DatasetState)

    def test_all_required_datasets_present(self) -> None:
        config = _make_config(required_datasets=("users", "ratings", "watch_history"))
        states = initialize_state(config, self.state_dir)
        self.assertEqual(set(states.keys()), {"users", "ratings", "watch_history"})

    def test_fresh_state_all_missing(self) -> None:
        config = _make_config()
        states = initialize_state(config, self.state_dir)
        for ds in states.values():
            self.assertEqual(ds.status, STATUS_MISSING)
            self.assertIsNone(ds.version)
            self.assertIsNone(ds.last_updated)

    def test_state_file_is_created_on_disk(self) -> None:
        config = _make_config()
        initialize_state(config, self.state_dir)
        state_file = self.state_dir / f"{config.pipeline_name}_state.json"
        self.assertTrue(state_file.exists())

    def test_existing_state_is_loaded_not_overwritten(self) -> None:
        config = _make_config(required_datasets=("ds_a",))
        # Prime the state file with a READY entry.
        existing_states = {
            "ds_a": DatasetState(
                dataset_name="ds_a",
                status=STATUS_READY,
                version="v1",
                last_updated="2025-01-01T00:00:00+00:00",
            )
        }
        save_state(config.pipeline_name, existing_states, self.state_dir)

        # initialize_state should load the existing file, not reset it.
        states = initialize_state(config, self.state_dir)
        self.assertEqual(states["ds_a"].status, STATUS_READY)
        self.assertEqual(states["ds_a"].version, "v1")

    def test_creates_state_dir_if_missing(self) -> None:
        nested = self.state_dir / "deep" / "state"
        config = _make_config()
        initialize_state(config, nested)
        self.assertTrue(nested.exists())


class TestSaveAndLoadState(unittest.TestCase):
    """Round-trip tests for save_state() and load_state()."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.state_dir = Path(self.tmp.name)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_round_trip_preserves_status(self) -> None:
        config = _make_config(required_datasets=("ds_a", "ds_b"))
        states = {
            "ds_a": DatasetState("ds_a", STATUS_READY, "v1", "2025-01-01T00:00:00+00:00"),
            "ds_b": DatasetState("ds_b", STATUS_MISSING),
        }
        save_state(config.pipeline_name, states, self.state_dir)
        loaded = load_state(config, self.state_dir)

        self.assertEqual(loaded["ds_a"].status, STATUS_READY)
        self.assertEqual(loaded["ds_a"].version, "v1")
        self.assertEqual(loaded["ds_b"].status, STATUS_MISSING)
        self.assertIsNone(loaded["ds_b"].version)

    def test_saved_file_is_valid_json(self) -> None:
        config = _make_config()
        states = {"ds_a": DatasetState("ds_a")}
        save_state(config.pipeline_name, states, self.state_dir)
        state_file = self.state_dir / f"{config.pipeline_name}_state.json"
        data = json.loads(state_file.read_text(encoding="utf-8"))
        self.assertIn("pipeline_name", data)
        self.assertIn("datasets", data)

    def test_save_creates_dir_if_missing(self) -> None:
        nested = self.state_dir / "new_subdir"
        config = _make_config()
        states = {"ds_a": DatasetState("ds_a")}
        save_state(config.pipeline_name, states, nested)
        self.assertTrue((nested / f"{config.pipeline_name}_state.json").exists())

    def test_load_without_file_returns_all_missing(self) -> None:
        config = _make_config(required_datasets=("x", "y"))
        states = load_state(config, self.state_dir)
        self.assertEqual(set(states.keys()), {"x", "y"})
        for ds in states.values():
            self.assertEqual(ds.status, STATUS_MISSING)

    def test_load_adds_new_required_datasets_as_missing(self) -> None:
        """If the config gains a new dataset, load_state must include it."""
        old_config = _make_config(required_datasets=("ds_a",))
        states = {"ds_a": DatasetState("ds_a", STATUS_READY, "v1", "2025-01-01T00:00:00+00:00")}
        save_state(old_config.pipeline_name, states, self.state_dir)

        # New config adds "ds_b".
        new_config = _make_config(required_datasets=("ds_a", "ds_b"))
        loaded = load_state(new_config, self.state_dir)

        self.assertEqual(loaded["ds_a"].status, STATUS_READY)
        self.assertIn("ds_b", loaded)
        self.assertEqual(loaded["ds_b"].status, STATUS_MISSING)

    def test_overwrite_on_subsequent_save(self) -> None:
        config = _make_config(required_datasets=("ds_a",))
        # First save: MISSING.
        save_state(config.pipeline_name, {"ds_a": DatasetState("ds_a")}, self.state_dir)
        # Second save: READY.
        save_state(
            config.pipeline_name,
            {"ds_a": DatasetState("ds_a", STATUS_READY, "v2", "2025-01-02T00:00:00+00:00")},
            self.state_dir,
        )
        loaded = load_state(config, self.state_dir)
        self.assertEqual(loaded["ds_a"].status, STATUS_READY)
        self.assertEqual(loaded["ds_a"].version, "v2")

    def test_movie_analytics_three_datasets(self) -> None:
        """Smoke test mirroring the real pipeline configuration."""
        config = PipelineConfig(
            pipeline_name="movie_analytics",
            required_datasets=frozenset(["users", "watch_history", "ratings"]),
            trigger_condition="ALL",
        )
        states = initialize_state(config, self.state_dir)
        self.assertEqual(set(states.keys()), {"users", "watch_history", "ratings"})
        for ds in states.values():
            self.assertEqual(ds.status, STATUS_MISSING)

        # Mark users READY and persist.
        states["users"] = DatasetState("users", STATUS_READY, "v1", "2025-01-01T00:00:00+00:00")
        save_state(config.pipeline_name, states, self.state_dir)

        reloaded = load_state(config, self.state_dir)
        self.assertEqual(reloaded["users"].status, STATUS_READY)
        self.assertEqual(reloaded["watch_history"].status, STATUS_MISSING)
        self.assertEqual(reloaded["ratings"].status, STATUS_MISSING)


class TestDatasetStateModel(unittest.TestCase):
    """Unit tests for DatasetState itself."""

    def test_default_status_is_missing(self) -> None:
        ds = DatasetState(dataset_name="ratings")
        self.assertEqual(ds.status, STATUS_MISSING)
        self.assertFalse(ds.is_ready())

    def test_ready_status(self) -> None:
        ds = DatasetState("ratings", STATUS_READY, "v1", "2025-01-01T00:00:00+00:00")
        self.assertTrue(ds.is_ready())

    def test_to_dict_keys(self) -> None:
        ds = DatasetState("ratings", STATUS_READY, "v1", "ts")
        d = ds.to_dict()
        self.assertEqual(set(d.keys()), {"dataset_name", "status", "version", "last_updated", "accepted_sequence", "last_event_id"})

    def test_from_dict_round_trip(self) -> None:
        ds = DatasetState("ratings", STATUS_READY, "v1", "2025-01-01T00:00:00+00:00")
        ds2 = DatasetState.from_dict(ds.to_dict())
        self.assertEqual(ds.dataset_name, ds2.dataset_name)
        self.assertEqual(ds.status, ds2.status)
        self.assertEqual(ds.version, ds2.version)
        self.assertEqual(ds.last_updated, ds2.last_updated)

    def test_from_dict_with_none_version(self) -> None:
        raw = {"dataset_name": "users", "status": STATUS_MISSING, "version": None, "last_updated": None}
        ds = DatasetState.from_dict(raw)
        self.assertIsNone(ds.version)
        self.assertIsNone(ds.last_updated)


class TestAtomicStatePersistence(unittest.TestCase):
    """Tests verifying atomic file replacement and error cleanup in save_state()."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.state_dir = Path(self.tmp.name)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_temporary_files_are_cleaned_up_on_successful_save(self) -> None:
        config = _make_config()
        states = {"ds_a": DatasetState("ds_a", STATUS_READY, "v1")}
        save_state(config.pipeline_name, states, self.state_dir)

        # Confirm target state file exists
        state_file = self.state_dir / f"{config.pipeline_name}_state.json"
        self.assertTrue(state_file.exists())

        # Confirm no leftover .tmp files exist in state directory
        tmp_files = list(self.state_dir.glob("*.tmp"))
        self.assertEqual(tmp_files, [])

    def test_existing_state_preserved_when_replacement_fails(self) -> None:
        config = _make_config()
        initial_states = {"ds_a": DatasetState("ds_a", STATUS_READY, "v1", "ts1")}
        save_state(config.pipeline_name, initial_states, self.state_dir)

        # Attempt to save corrupted new state where os.replace raises OSError
        corrupted_states = {"ds_a": DatasetState("ds_a", STATUS_READY, "v2", "ts2")}

        from unittest.mock import patch
        with patch("os.replace", side_effect=OSError("Disk write error during replacement")):
            with self.assertRaises(StateStoreError):
                save_state(config.pipeline_name, corrupted_states, self.state_dir)

        # Verify initial state on disk remains intact and loadable
        reloaded = load_state(config, self.state_dir)
        self.assertEqual(reloaded["ds_a"].version, "v1")
        self.assertEqual(reloaded["ds_a"].last_updated, "ts1")

        # Confirm temporary file was unlinked/cleaned up
        tmp_files = list(self.state_dir.glob("*.tmp"))
        self.assertEqual(tmp_files, [])


if __name__ == "__main__":
    unittest.main()
