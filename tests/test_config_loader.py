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
from src.engine.grammar import AllNode, OrNode, TruthValue, evaluate_config_rule
from src.models.dataset_state import DatasetState, STATUS_MISSING, STATUS_READY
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
        self.assertIsNone(config.condition_rule)
        self.assertFalse(config.has_condition_rule)


class TestConditionRuleConfigIntegration(unittest.TestCase):
    """Tests for condition_rule parsing, validation, conflicts, and evaluator link."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self.tmp.name)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_loads_condition_rule_without_trigger_condition(self) -> None:
        path = _write_config(
            self.tmp_dir,
            "rule_only.json",
            {
                "pipeline_name": "movie_analytics",
                "required_datasets": ["ratings", "users", "watch_history"],
                "condition_rule": "(ratings AND users) OR watch_history",
            },
        )
        config = load_pipeline_config(path)
        self.assertEqual(config.trigger_condition, "RULE")
        self.assertEqual(config.condition_rule, "(ratings AND users) OR watch_history")
        self.assertTrue(config.has_condition_rule)
        self.assertIsInstance(config.parsed_rule, OrNode)

        # Connected evaluator path works end-to-end without touching storage
        res = evaluate_config_rule(
            config,
            {"watch_history": DatasetState("watch_history", STATUS_READY, version="v1")},
        )
        self.assertEqual(res.truth_value, TruthValue.TRUE)
        self.assertTrue(res.is_satisfied())

    def test_loads_condition_rule_with_explicit_rule_trigger_condition(self) -> None:
        path = _write_config(
            self.tmp_dir,
            "rule_explicit.json",
            {
                "pipeline_name": "movie_analytics",
                "required_datasets": ["ratings", "users"],
                "trigger_condition": "rule",
                "condition_rule": "ALL(ratings, users)",
            },
        )
        config = load_pipeline_config(path)
        self.assertEqual(config.trigger_condition, "RULE")
        self.assertIsInstance(config.parsed_rule, AllNode)

        blocked = evaluate_config_rule(
            config,
            {
                "ratings": DatasetState("ratings", STATUS_READY, version="v1"),
                "users": DatasetState("users", STATUS_MISSING),
            },
        )
        self.assertEqual(blocked.truth_value, TruthValue.UNKNOWN)

    def test_unknown_dataset_in_condition_rule_rejected(self) -> None:
        path = _write_config(
            self.tmp_dir,
            "bad_ds.json",
            {
                "pipeline_name": "movie_analytics",
                "required_datasets": ["ratings", "users"],
                "condition_rule": "ratings AND non_existent",
            },
        )
        with self.assertRaises(ConfigurationError) as ctx:
            load_pipeline_config(path)
        self.assertIn("ERR_GRAM_001", str(ctx.exception))

    def test_invalid_syntax_in_condition_rule_rejected(self) -> None:
        path = _write_config(
            self.tmp_dir,
            "bad_syntax.json",
            {
                "pipeline_name": "movie_analytics",
                "required_datasets": ["ratings", "users"],
                "condition_rule": "ratings AND",
            },
        )
        with self.assertRaises(ConfigurationError) as ctx:
            load_pipeline_config(path)
        self.assertIn("ERR_GRAM_008", str(ctx.exception))

    def test_empty_condition_rule_rejected(self) -> None:
        path = _write_config(
            self.tmp_dir,
            "empty_rule.json",
            {
                "pipeline_name": "p",
                "required_datasets": ["ratings"],
                "condition_rule": "   ",
            },
        )
        with self.assertRaises(ConfigurationError):
            load_pipeline_config(path)

    def test_conflicting_trigger_condition_and_condition_rule_rejected(self) -> None:
        path = _write_config(
            self.tmp_dir,
            "conflict.json",
            {
                "pipeline_name": "movie_analytics",
                "required_datasets": ["ratings", "users"],
                "trigger_condition": "ALL",
                "condition_rule": "ratings OR users",
            },
        )
        with self.assertRaises(ConfigurationError) as ctx:
            load_pipeline_config(path)
        self.assertIn("Conflicting", str(ctx.exception))

        with self.assertRaises(ValueError):
            PipelineConfig(
                pipeline_name="movie_analytics",
                required_datasets=frozenset(["ratings", "users"]),
                trigger_condition="ALL",
                condition_rule="ratings OR users",
            )

    def test_rule_trigger_condition_without_expression_rejected(self) -> None:
        path = _write_config(
            self.tmp_dir,
            "missing_expr.json",
            {
                "pipeline_name": "p",
                "required_datasets": ["ratings"],
                "trigger_condition": "RULE",
            },
        )
        with self.assertRaises(ConfigurationError):
            load_pipeline_config(path)

        with self.assertRaises(ValueError):
            PipelineConfig(
                pipeline_name="p",
                required_datasets=frozenset(["ratings"]),
                trigger_condition="RULE",
            )


if __name__ == "__main__":
    unittest.main()
