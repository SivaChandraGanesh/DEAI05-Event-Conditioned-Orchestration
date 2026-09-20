"""
Tests for the configuration loader (src/engine/config_loader.py).

All tests use the Python standard library (unittest + tempfile).
No external dependencies.
"""

import json
import tempfile
import unittest
from pathlib import Path

from src.engine.config_loader import load_pipeline_config, ConfigurationError
from src.models.pipeline_config import PipelineConfig


def _write_config(directory: Path, filename: str, data: dict) -> Path:
    """Helper: write a JSON config file and return its path."""
    path = directory / filename
    path.write_text(json.dumps(data), encoding="utf-8")
    return path


class TestLoadPipelineConfigSuccess(unittest.TestCase):
    """Happy-path tests for load_pipeline_config."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self.tmp.name)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_returns_pipeline_config_instance(self) -> None:
        path = _write_config(
            self.tmp_dir,
            "test.json",
            {
                "pipeline_name": "movie_analytics",
                "required_datasets": ["users", "watch_history", "ratings"],
                "trigger_condition": "ALL",
            },
        )
        config = load_pipeline_config(path)
        self.assertIsInstance(config, PipelineConfig)

    def test_pipeline_name_is_loaded(self) -> None:
        path = _write_config(
            self.tmp_dir,
            "test.json",
            {
                "pipeline_name": "movie_analytics",
                "required_datasets": ["users"],
                "trigger_condition": "ALL",
            },
        )
        config = load_pipeline_config(path)
        self.assertEqual(config.pipeline_name, "movie_analytics")

    def test_required_datasets_becomes_frozenset(self) -> None:
        path = _write_config(
            self.tmp_dir,
            "test.json",
            {
                "pipeline_name": "movie_analytics",
                "required_datasets": ["users", "watch_history", "ratings"],
                "trigger_condition": "ALL",
            },
        )
        config = load_pipeline_config(path)
        self.assertIsInstance(config.required_datasets, frozenset)
        self.assertEqual(config.required_datasets, {"users", "watch_history", "ratings"})

    def test_trigger_condition_is_uppercased(self) -> None:
        path = _write_config(
            self.tmp_dir,
            "test.json",
            {
                "pipeline_name": "p",
                "required_datasets": ["ds"],
                "trigger_condition": "all",
            },
        )
        config = load_pipeline_config(path)
        self.assertEqual(config.trigger_condition, "ALL")

    def test_pipeline_name_is_stripped(self) -> None:
        path = _write_config(
            self.tmp_dir,
            "test.json",
            {
                "pipeline_name": "  movie_analytics  ",
                "required_datasets": ["ds"],
                "trigger_condition": "ALL",
            },
        )
        config = load_pipeline_config(path)
        self.assertEqual(config.pipeline_name, "movie_analytics")

    def test_dataset_names_are_stripped(self) -> None:
        path = _write_config(
            self.tmp_dir,
            "test.json",
            {
                "pipeline_name": "p",
                "required_datasets": [" users ", "ratings "],
                "trigger_condition": "ALL",
            },
        )
        config = load_pipeline_config(path)
        self.assertIn("users", config.required_datasets)
        self.assertIn("ratings", config.required_datasets)

    def test_accepts_string_path(self) -> None:
        path = _write_config(
            self.tmp_dir,
            "test.json",
            {
                "pipeline_name": "p",
                "required_datasets": ["ds"],
                "trigger_condition": "ALL",
            },
        )
        # Pass path as str, not Path object
        config = load_pipeline_config(str(path))
        self.assertEqual(config.pipeline_name, "p")


class TestLoadPipelineConfigErrors(unittest.TestCase):
    """Error-path tests for load_pipeline_config."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self.tmp.name)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_missing_file_raises_configuration_error(self) -> None:
        with self.assertRaises(ConfigurationError):
            load_pipeline_config(self.tmp_dir / "nonexistent.json")

    def test_invalid_json_raises_configuration_error(self) -> None:
        path = self.tmp_dir / "bad.json"
        path.write_text("{not valid json}", encoding="utf-8")
        with self.assertRaises(ConfigurationError):
            load_pipeline_config(path)

    def test_json_array_at_root_raises_configuration_error(self) -> None:
        path = self.tmp_dir / "array.json"
        path.write_text("[]", encoding="utf-8")
        with self.assertRaises(ConfigurationError):
            load_pipeline_config(path)

    def test_missing_pipeline_name_raises(self) -> None:
        path = _write_config(
            self.tmp_dir,
            "test.json",
            {"required_datasets": ["ds"], "trigger_condition": "ALL"},
        )
        with self.assertRaises(ConfigurationError) as ctx:
            load_pipeline_config(path)
        self.assertIn("pipeline_name", str(ctx.exception))

    def test_missing_required_datasets_raises(self) -> None:
        path = _write_config(
            self.tmp_dir,
            "test.json",
            {"pipeline_name": "p", "trigger_condition": "ALL"},
        )
        with self.assertRaises(ConfigurationError) as ctx:
            load_pipeline_config(path)
        self.assertIn("required_datasets", str(ctx.exception))

    def test_missing_trigger_condition_raises(self) -> None:
        path = _write_config(
            self.tmp_dir,
            "test.json",
            {"pipeline_name": "p", "required_datasets": ["ds"]},
        )
        with self.assertRaises(ConfigurationError) as ctx:
            load_pipeline_config(path)
        self.assertIn("trigger_condition", str(ctx.exception))

    def test_empty_pipeline_name_raises(self) -> None:
        path = _write_config(
            self.tmp_dir,
            "test.json",
            {"pipeline_name": "  ", "required_datasets": ["ds"], "trigger_condition": "ALL"},
        )
        with self.assertRaises(ConfigurationError):
            load_pipeline_config(path)

    def test_empty_required_datasets_list_raises(self) -> None:
        path = _write_config(
            self.tmp_dir,
            "test.json",
            {"pipeline_name": "p", "required_datasets": [], "trigger_condition": "ALL"},
        )
        with self.assertRaises(ConfigurationError):
            load_pipeline_config(path)

    def test_non_string_in_required_datasets_raises(self) -> None:
        path = _write_config(
            self.tmp_dir,
            "test.json",
            {"pipeline_name": "p", "required_datasets": [123], "trigger_condition": "ALL"},
        )
        with self.assertRaises(ConfigurationError):
            load_pipeline_config(path)

    def test_empty_string_in_required_datasets_raises(self) -> None:
        path = _write_config(
            self.tmp_dir,
            "test.json",
            {"pipeline_name": "p", "required_datasets": [""], "trigger_condition": "ALL"},
        )
        with self.assertRaises(ConfigurationError):
            load_pipeline_config(path)

    def test_empty_trigger_condition_raises(self) -> None:
        path = _write_config(
            self.tmp_dir,
            "test.json",
            {"pipeline_name": "p", "required_datasets": ["ds"], "trigger_condition": "  "},
        )
        with self.assertRaises(ConfigurationError):
            load_pipeline_config(path)


class TestMovieAnalyticsConfig(unittest.TestCase):
    """Integration test: load the actual project config file."""

    def test_loads_movie_analytics_json(self) -> None:
        # Resolve relative to this test file so it works from any cwd.
        project_root = Path(__file__).resolve().parents[1]
        config_path = project_root / "config" / "movie_analytics.json"

        self.assertTrue(config_path.exists(), f"Config file not found: {config_path}")

        config = load_pipeline_config(config_path)

        self.assertEqual(config.pipeline_name, "movie_analytics")
        self.assertEqual(
            config.required_datasets, {"users", "watch_history", "ratings"}
        )
        self.assertEqual(config.trigger_condition, "ALL")


if __name__ == "__main__":
    unittest.main()
