"""
Run registry — persistent idempotency store for logical pipeline runs.

Responsibilities
----------------
- Derive a deterministic ``trigger_key`` from a pipeline's name and the
  exact dataset-version snapshot that caused a trigger.
- Look up whether a logical run already exists for that trigger key.
- Create and persist a new ``LogicalRun`` when the trigger key is genuinely new.
- Load all runs from disk on demand.

Storage
-------
One JSON file per pipeline: ``state/<pipeline_name>_runs.json``

The file holds a list of run records and a lookup index (trigger_key → run_id)
so both a human can read the history and code can do O(1) duplicate checks.

What the run registry does NOT do
----------------------------------
- No CSV-content inspection.
- No SHA-256 of file contents.
- No row-level deduplication.
- Duplicate detection is based entirely on event/version metadata.
"""

import hashlib
import json
import os
import tempfile
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional

from src.models.logical_run import LogicalRun, RUN_STATUS_PENDING, RUN_STATUS_TRIGGERED
from src.models.pipeline_config import PipelineConfig
from src.models.dataset_state import DatasetState
from src.engine.storage import StorageBackend, JsonFileStorage, RunRegistryError


class DuplicateRunConflictError(RunRegistryError, ValueError):
    """Raised when create_run is called for an existing trigger_key with conflicting metadata."""


# ---------------------------------------------------------------------------
# Trigger-key derivation
# ---------------------------------------------------------------------------

def build_trigger_key(
    config: PipelineConfig,
    states: Dict[str, DatasetState],
) -> str:
    """Derive a deterministic trigger key from the pipeline and dataset versions.

    The key is a stable SHA-256 hex digest computed from:
      pipeline_name | dataset1=version1 | dataset2=version2 | ...

    Dataset names are sorted so the key is order-independent.

    The key does NOT depend on timestamps, run IDs, or file contents.
    The same pipeline + same dataset versions always yield the same key.

    Args:
        config: Pipeline configuration (supplies pipeline name and the
                set of required datasets).
        states: Current dataset states.  Only required datasets are included
                in the key; extra datasets are ignored.

    Returns:
        A hex string (64 characters, SHA-256).
    """
    parts = [config.pipeline_name]
    for name in sorted(config.required_datasets):
        ds = states.get(name)
        version = ds.version if (ds and ds.version) else "MISSING"
        parts.append(f"{name}={version}")
    raw = "|".join(parts)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


# ---------------------------------------------------------------------------
# RunRegistry class
# ---------------------------------------------------------------------------

class RunRegistry:
    """Persistent store of logical pipeline runs for one pipeline.

    Loads the run list from storage on construction and keeps an in-memory
    index (trigger_key → run_id) for fast duplicate detection.

    Args:
        pipeline_name: Used to derive the registry identifier.
        state_dir:     Directory where the JSON registry file is stored (used when
                       storage is not injected).
        storage:       Optional StorageBackend instance (e.g. JsonFileStorage or
                       InMemoryStorage). If omitted, defaults to JsonFileStorage(state_dir).
    """

    def __init__(
        self,
        pipeline_name: str,
        state_dir: Optional[Path] = None,
        storage: Optional[StorageBackend] = None,
    ) -> None:
        self._pipeline_name = pipeline_name
        if storage is not None:
            self._storage = storage
            raw_dir = getattr(storage, "state_dir", state_dir or Path("state"))
            self._state_dir = Path(raw_dir)
        else:
            self._state_dir = Path(state_dir) if state_dir is not None else Path("state")
            self._storage = JsonFileStorage(self._state_dir)

        self._registry_file = self._state_dir / f"{pipeline_name}_runs.json"
        # trigger_key -> run_id
        self._index: Dict[str, str] = {}
        # ordered run list (for persistence and human inspection)
        self._runs: List[LogicalRun] = []
        self._load()

    @property
    def storage(self) -> StorageBackend:
        """The storage backend used by this registry."""
        return self._storage

    @property
    def state_dir(self) -> Path:
        """The state directory, if disk-backed."""
        return self._state_dir

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def find_run(self, trigger_key: str) -> Optional[LogicalRun]:
        """Return the existing LogicalRun for this trigger key, or None."""
        run_id = self._index.get(trigger_key)
        if run_id is None:
            return None
        # Linear scan is fine for prototype scale.
        for run in self._runs:
            if run.run_id == run_id:
                return run
        return None

    def create_run(
        self,
        trigger_key: str,
        config: PipelineConfig,
        states: Dict[str, DatasetState],
        status: str = RUN_STATUS_TRIGGERED,
    ) -> LogicalRun:
        """Create, persist, and return a LogicalRun for this trigger key.

        Enforces single-process uniqueness per ``trigger_key``:
        - If a run already exists with identical pipeline_name and
          trigger_versions, returns the existing run unchanged (preserving its
          original run_id, status, and snapshot without resetting TRIGGERED
          to PENDING).
        - If a run exists with conflicting metadata, raises
          ``DuplicateRunConflictError``.
        - Otherwise stages the new run, persists to storage, and commits
          in-memory state only after persistence succeeds.

        Args:
            trigger_key: The deterministic key derived by ``build_trigger_key``.
            config:      Pipeline configuration.
            states:      Current dataset states (versions are captured here).
            status:      Status of the created run (RUN_STATUS_PENDING or
                         RUN_STATUS_TRIGGERED). Defaults to RUN_STATUS_TRIGGERED.

        Returns:
            The existing or newly created ``LogicalRun``.
        """
        trigger_versions = {
            name: (states[name].version or "MISSING")
            for name in sorted(config.required_datasets)
            if name in states
        }
        existing = self.find_run(trigger_key)
        if existing is not None:
            if (
                existing.pipeline_name != config.pipeline_name
                or existing.trigger_versions != trigger_versions
            ):
                raise DuplicateRunConflictError(
                    f"Conflicting metadata for existing trigger_key '{trigger_key}': "
                    f"existing=({existing.pipeline_name}, {existing.trigger_versions}), "
                    f"requested=({config.pipeline_name}, {trigger_versions})."
                )
            return existing

        run = LogicalRun(
            run_id=uuid.uuid4().hex[:12],   # short, readable, unique
            pipeline_name=config.pipeline_name,
            triggered_at=_utc_now(),
            trigger_versions=trigger_versions,
            status=status,
        )
        new_runs = [*self._runs, run]
        new_index = {**self._index, trigger_key: run.run_id}
        self._storage.save_runs(self._pipeline_name, new_runs, new_index)
        self._runs = new_runs
        self._index = new_index
        return run

    def update_run_status(self, run_id: str, status: str) -> Optional[LogicalRun]:
        """Update the status of an existing run and persist changes safely.

        In-memory state is updated only after storage persistence succeeds.
        Returns the updated LogicalRun, or None if the run_id is not found.
        """
        for i, run in enumerate(self._runs):
            if run.run_id == run_id:
                updated_run = LogicalRun(
                    run_id=run.run_id,
                    pipeline_name=run.pipeline_name,
                    triggered_at=run.triggered_at,
                    trigger_versions=run.trigger_versions,
                    status=status,
                )
                new_runs = list(self._runs)
                new_runs[i] = updated_run
                self._storage.save_runs(self._pipeline_name, new_runs, self._index)
                self._runs = new_runs
                return updated_run
        return None

    def get_trigger_key_for_run(self, run_id: str) -> Optional[str]:
        """Return the trigger_key associated with the given run_id, or None."""
        for k, v in self._index.items():
            if v == run_id:
                return k
        return None

    @property
    def all_runs(self) -> List[LogicalRun]:
        """Ordered list of all registered runs (oldest first)."""
        return list(self._runs)

    # ------------------------------------------------------------------
    # Persistence helpers
    # ------------------------------------------------------------------

    def _load(self) -> None:
        """Load runs from storage."""
        runs, index = self._storage.load_runs(self._pipeline_name)
        self._runs = runs
        self._index = index

    def _save(self) -> None:
        """Persist all runs to storage, including the trigger key index."""
        self._storage.save_runs(self._pipeline_name, self._runs, self._index)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _utc_now() -> str:
    return datetime.now(tz=timezone.utc).isoformat()
