"""
JSON-file state persistence for dataset states.

Responsibilities:
- Initialize state for a pipeline's required datasets (all MISSING) when
  no persisted state exists yet.
- Load the current dataset states from a JSON file on disk.
- Save (overwrite) dataset states to a JSON file on disk.

The state directory is the existing `state/` folder at the project root.
Each pipeline gets its own state file: state/<pipeline_name>_state.json

This module preserves complete backward compatibility by delegating to JsonFileStorage.
"""

from pathlib import Path
from typing import Dict

from src.models.dataset_state import DatasetState
from src.models.pipeline_config import PipelineConfig
from src.engine.storage import JsonFileStorage, StateStoreError


def _state_file_path(state_dir: Path, pipeline_name: str) -> Path:
    """Return the path to the JSON state file for a given pipeline."""
    return state_dir / f"{pipeline_name}_state.json"


def initialize_state(
    config: PipelineConfig,
    state_dir: Path,
) -> Dict[str, DatasetState]:
    """Return the dataset states for a pipeline, initializing if absent.

    If a persisted state file already exists for this pipeline, it is loaded
    and returned. If no file exists yet, all required datasets are initialized
    as MISSING and the fresh state is persisted immediately.

    Args:
        config:    The pipeline configuration declaring required datasets.
        state_dir: Directory where JSON state files are stored.

    Returns:
        A dict mapping dataset_name → DatasetState for every required dataset.

    Raises:
        StateStoreError: If reading or writing the state file fails.
    """
    storage = JsonFileStorage(state_dir)
    return storage.initialize_state(config.pipeline_name, config.required_datasets)


def load_state(
    config: PipelineConfig,
    state_dir: Path,
) -> Dict[str, DatasetState]:
    """Load persisted dataset states from disk.

    Datasets declared in config but absent from the file are added as MISSING
    so that the returned dict always contains every required dataset.

    Args:
        config:    Pipeline configuration (used for pipeline_name and
                   required_datasets).
        state_dir: Directory where JSON state files are stored.

    Returns:
        A dict mapping dataset_name → DatasetState.

    Raises:
        StateStoreError: If the file cannot be read or parsed.
    """
    storage = JsonFileStorage(state_dir)
    return storage.load_state(config.pipeline_name, config.required_datasets)


def save_state(
    pipeline_name: str,
    states: Dict[str, DatasetState],
    state_dir: Path,
) -> None:
    """Persist the current dataset states to disk atomically.

    Data is serialized and written to a temporary file in the same
    directory, flushed and synced to storage, and then replaced atomically
    via os.replace().

    Args:
        pipeline_name: Used to derive the state file name.
        states:        Current dataset states to persist.
        state_dir:     Directory where JSON state files are stored.

    Raises:
        StateStoreError: If the file cannot be written or replaced.
    """
    storage = JsonFileStorage(state_dir)
    storage.save_state(pipeline_name, states)
