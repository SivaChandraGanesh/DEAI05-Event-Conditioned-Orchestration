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

from src.engine.grammar.errors import RuleGrammarError
from src.models.pipeline_config import (
    PARTITION_MODE_UNPARTITIONED,
    PipelineConfig,
    VALID_PARTITION_MODES,
)


# Fields that every pipeline configuration must declare (trigger_condition may be
# omitted only when condition_rule is explicitly provided).
_BASE_REQUIRED_FIELDS: tuple = ("pipeline_name", "required_datasets")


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

    return _build_config(data, path)


def _validate_fields(data: dict, path: Path) -> None:
    """Raise ConfigurationError for any missing or semantically invalid field."""
    for field in _BASE_REQUIRED_FIELDS:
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

    raw_rule = data.get("condition_rule")
    has_rule = "condition_rule" in data and raw_rule is not None
    if has_rule:
        if not isinstance(raw_rule, str) or not raw_rule.strip():
            raise ConfigurationError(
                f"'condition_rule' must be a non-empty string in '{path}'."
            )

    has_tc = "trigger_condition" in data and data["trigger_condition"] is not None
    if not has_rule and "trigger_condition" not in data:
        raise ConfigurationError(
            f"Configuration file '{path}' is missing required field: 'trigger_condition'."
        )
    if "trigger_condition" in data:
        tc = data["trigger_condition"]
        if tc is None:
            if not has_rule:
                raise ConfigurationError(
                    f"'trigger_condition' must be a non-empty string in '{path}'."
                )
        elif not isinstance(tc, str) or not tc.strip():
            raise ConfigurationError(
                f"'trigger_condition' must be a non-empty string in '{path}'."
            )
        elif has_rule and tc.strip().upper() != "RULE":
            raise ConfigurationError(
                f"Conflicting configuration in '{path}': legacy 'trigger_condition' "
                f"({tc!r}) cannot be combined with 'condition_rule'. Omit "
                f"'trigger_condition' or set it to 'RULE'."
            )
        elif not has_rule and tc.strip().upper() == "RULE":
            raise ConfigurationError(
                f"Configuration file '{path}' specifies trigger_condition='RULE' "
                f"without a 'condition_rule' expression."
            )

    if not has_rule and not has_tc:
        raise ConfigurationError(
            f"Configuration file '{path}' must specify 'trigger_condition' or 'condition_rule'."
        )

    if "freshness_windows_seconds" in data and data["freshness_windows_seconds"] is not None:
        fresh_raw = data["freshness_windows_seconds"]
        if not isinstance(fresh_raw, dict):
            raise ConfigurationError(
                f"'freshness_windows_seconds' must be a JSON object in '{path}'."
            )
        from src.engine.freshness import validate_freshness_windows

        try:
            validate_freshness_windows(
                fresh_raw, [ds.strip() for ds in required_datasets]
            )
        except ValueError as exc:
            raise ConfigurationError(
                f"Invalid 'freshness_windows_seconds' in '{path}': {exc}"
            ) from exc

    if "partition_mode" in data and data["partition_mode"] is not None:
        raw_pm = data["partition_mode"]
        if not isinstance(raw_pm, str) or not raw_pm.strip():
            raise ConfigurationError(
                f"'partition_mode' must be a non-empty string in '{path}'."
            )
        if raw_pm.strip().upper() not in VALID_PARTITION_MODES:
            raise ConfigurationError(
                f"Unsupported 'partition_mode' {raw_pm!r} in '{path}'. "
                f"Expected one of {sorted(VALID_PARTITION_MODES)}."
            )


def _build_config(data: dict, path: Path = Path("<config>")) -> PipelineConfig:
    """Construct a PipelineConfig from a validated data dict."""
    raw_tc = data.get("trigger_condition")
    normalized_tc = raw_tc.strip().upper() if isinstance(raw_tc, str) else None
    raw_rule = data.get("condition_rule")
    normalized_rule = raw_rule.strip() if isinstance(raw_rule, str) else None
    raw_freshness = data.get("freshness_windows_seconds")
    raw_pm = data.get("partition_mode")
    normalized_pm = (
        raw_pm.strip().upper()
        if isinstance(raw_pm, str)
        else PARTITION_MODE_UNPARTITIONED
    )
    try:
        return PipelineConfig(
            pipeline_name=data["pipeline_name"].strip(),
            required_datasets=frozenset(ds.strip() for ds in data["required_datasets"]),
            trigger_condition=normalized_tc,
            condition_rule=normalized_rule,
            freshness_windows_seconds=raw_freshness,
            partition_mode=normalized_pm,
        )
    except (RuleGrammarError, ValueError) as exc:
        raise ConfigurationError(
            f"Invalid configuration in '{path}': {exc}"
        ) from exc
