"""
JSON-file state persistence for dataset states.

Responsibilities:
- Initialize state for a pipeline's required datasets (all MISSING) when
  no persisted state exists yet.
- Load the current dataset states from a JSON file on disk.
- Save (overwrite) dataset states to a JSON file on disk.

The state directory is the existing `state/` folder at the project root.
Each pipeline gets its own state file: state/<pipeline_name>_state.json

This module must remain generic.  It must not reference specific dataset
names or assume any particular set of datasets.
"""

import json
import os
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Optional

from src.models.dataset_state import DatasetState, STATUS_MISSING
from src.models.pipeline_config import PipelineConfig


class StateStoreError(IOError):
    """Raised when state cannot be read from or written to disk."""


def _state_file_path(state_dir: Path, pipeline_name: str) -> Path:
    """Return the path to the JSON state file for a given pipeline."""
    return state_dir / f"{pipeline_name}_state.json"


def initialize_state(
    config: PipelineConfig,
    state_dir: Path,
) -> Dict[str, DatasetState]:
    """Return the dataset states for a pipeline, initializing if absent.

    If a persisted state file already exists for this pipeline, it is loaded
    and returned.  If no file exists yet, all required datasets are initialized
    as MISSING and the fresh state is persisted immediately.

    Args:
        config:    The pipeline configuration declaring required datasets.
        state_dir: Directory where JSON state files are stored.

    Returns:
        A dict mapping dataset_name → DatasetState for every required dataset.

    Raises:
        StateStoreError: If reading or writing the state file fails.
    """
    state_dir.mkdir(parents=True, exist_ok=True)
    state_file = _state_file_path(state_dir, config.pipeline_name)

    if state_file.exists():
        return load_state(config, state_dir)

    # No existing state — create fresh MISSING entries for every required dataset.
    states: Dict[str, DatasetState] = {
        name: DatasetState(dataset_name=name, status=STATUS_MISSING)
        for name in config.required_datasets
    }
    save_state(config.pipeline_name, states, state_dir)
    return states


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
    state_file = _state_file_path(state_dir, config.pipeline_name)

    if not state_file.exists():
        # Treat a missing file the same as a fresh empty state.
        return {
            name: DatasetState(dataset_name=name, status=STATUS_MISSING)
            for name in config.required_datasets
        }

    try:
        raw = state_file.read_text(encoding="utf-8")
    except OSError as exc:
        raise StateStoreError(
            f"Cannot read state file '{state_file}': {exc}"
        ) from exc

    try:
        data = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise StateStoreError(
            f"State file '{state_file}' is not valid JSON: {exc}"
        ) from exc

    states: Dict[str, DatasetState] = {}
    for entry in data.get("datasets", []):
        ds = DatasetState.from_dict(entry)
        states[ds.dataset_name] = ds

    # Ensure every required dataset has an entry (handles config additions).
    for name in config.required_datasets:
        if name not in states:
            states[name] = DatasetState(dataset_name=name, status=STATUS_MISSING)

    return states


def save_state(
    pipeline_name: str,
    states: Dict[str, DatasetState],
    state_dir: Path,
) -> None:
    """Persist the current dataset states to disk atomically.

    To prevent partial writes or file corruption if a process crashes
    mid-write, data is serialized and written to a temporary file in the same
    directory, flushed and synced to storage, and then replaced atomically
    via os.replace().

    Args:
        pipeline_name: Used to derive the state file name.
        states:        Current dataset states to persist.
        state_dir:     Directory where JSON state files are stored.

    Raises:
        StateStoreError: If the file cannot be written or replaced.
    """
    state_dir.mkdir(parents=True, exist_ok=True)
    state_file = _state_file_path(state_dir, pipeline_name)

    payload = {
        "pipeline_name": pipeline_name,
        "saved_at": _utc_now(),
        "datasets": [ds.to_dict() for ds in states.values()],
    }

    serialized = json.dumps(payload, indent=2, ensure_ascii=False)
    tmp_path: Optional[Path] = None

    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=state_dir,
            prefix=f".{pipeline_name}_state_",
            suffix=".tmp",
            delete=False,
        ) as tmp_file:
            tmp_path = Path(tmp_file.name)
            tmp_file.write(serialized)
            tmp_file.flush()
            os.fsync(tmp_file.fileno())

        os.replace(tmp_path, state_file)
    except OSError as exc:
        if tmp_path is not None and tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass
        raise StateStoreError(
            f"Cannot write state file '{state_file}': {exc}"
        ) from exc


def _utc_now() -> str:
    """Return the current UTC time as an ISO-8601 string."""
    return datetime.now(tz=timezone.utc).isoformat()
