"""
Configuration loader for pipeline JSON files.

Responsibilities:
- Read a JSON file from disk.
- Validate that all required fields are present and non-empty.
- Return an immutable PipelineConfig.

This module must remain generic.  It must not reference specific dataset
names (users, watch_history, ratings) or specific condition names.
"""

import json
from pathlib import Path
from typing import Union

from src.models.pipeline_config import PipelineConfig


# Fields that every pipeline configuration must declare.
_REQUIRED_FIELDS: tuple = ("pipeline_name", "required_datasets", "trigger_condition")


class ConfigurationError(ValueError):
    """Raised when a configuration file is missing or contains invalid data."""


def load_pipeline_config(config_path: Union[str, Path]) -> PipelineConfig:
    """Load, validate, and return a PipelineConfig from a JSON file.

    Args:
        config_path: Path to the pipeline JSON configuration file.

    Returns:
        A validated, immutable PipelineConfig instance.

    Raises:
        ConfigurationError: If the file does not exist, is not valid JSON,
                            or is missing/has invalid required fields.
    """
    path = Path(config_path)

    if not path.exists():
        raise ConfigurationError(f"Configuration file not found: {path}")

    try:
        raw = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ConfigurationError(f"Cannot read configuration file '{path}': {exc}") from exc

    try:
        data = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ConfigurationError(
            f"Configuration file '{path}' is not valid JSON: {exc}"
        ) from exc

    if not isinstance(data, dict):
        raise ConfigurationError(
            f"Configuration file '{path}' must contain a JSON object at the top level."
        )

    _validate_fields(data, path)

    return _build_config(data)


def _validate_fields(data: dict, path: Path) -> None:
    """Raise ConfigurationError for any missing or semantically invalid field."""
    for field in _REQUIRED_FIELDS:
        if field not in data:
            raise ConfigurationError(
                f"Configuration file '{path}' is missing required field: '{field}'."
            )

    pipeline_name = data["pipeline_name"]
    if not isinstance(pipeline_name, str) or not pipeline_name.strip():
        raise ConfigurationError(
            f"'pipeline_name' must be a non-empty string in '{path}'."
        )

    required_datasets = data["required_datasets"]
    if not isinstance(required_datasets, list) or len(required_datasets) == 0:
        raise ConfigurationError(
            f"'required_datasets' must be a non-empty list in '{path}'."
        )
    for item in required_datasets:
        if not isinstance(item, str) or not item.strip():
            raise ConfigurationError(
                f"Each entry in 'required_datasets' must be a non-empty string in '{path}'."
            )

    trigger_condition = data["trigger_condition"]
    if not isinstance(trigger_condition, str) or not trigger_condition.strip():
        raise ConfigurationError(
            f"'trigger_condition' must be a non-empty string in '{path}'."
        )


def _build_config(data: dict) -> PipelineConfig:
    """Construct a PipelineConfig from a validated data dict."""
    return PipelineConfig(
        pipeline_name=data["pipeline_name"].strip(),
        required_datasets=frozenset(ds.strip() for ds in data["required_datasets"]),
        trigger_condition=data["trigger_condition"].strip().upper(),
    )
