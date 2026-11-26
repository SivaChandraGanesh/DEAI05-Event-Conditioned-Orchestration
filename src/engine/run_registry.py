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
from src.models.dataset_state import DatasetState, validate_partition_key
from src.engine.storage import (
    DuplicateRunConflictError,
    RunRegistryError,
    StorageBackend,
    JsonFileStorage,
)


# ---------------------------------------------------------------------------
# Trigger-key derivation
# ---------------------------------------------------------------------------

def build_trigger_key(
    config: PipelineConfig,
    states: Dict[str, DatasetState],
    *,
    partition_key: Optional[str] = None,
) -> str:
    """Derive a deterministic trigger key from the pipeline, partition, and versions.

    - Unpartitioned configs keep the canonical ``pipeline|ds1=v1|ds2=v2`` SHA-256.
    - Partitioned configs (``SAME_PARTITION``) require an explicit ``partition_key``
      and encode ``(pipeline_name, partition_key, versions)`` via canonical JSON
      so distinct partitions never collide with each other or unpartitioned keys.
    """
    validated_pk = validate_partition_key(partition_key)
    if config.is_partitioned:
        if validated_pk is None:
            raise ValueError(
                f"partition_key is required when deriving trigger key for "
                f"partition-aware pipeline '{config.pipeline_name}'."
            )
    elif validated_pk is not None:
        raise ValueError(
            f"partition_key={validated_pk!r} is not valid for unpartitioned "
            f"pipeline '{config.pipeline_name}'."
        )

    for name in config.required_datasets:
        ds = states.get(name)
        if ds is not None and ds.partition_key is not None and ds.partition_key != validated_pk:
            raise ValueError(
                f"Cross-partition state contamination for dataset '{name}': "
                f"expected partition {validated_pk!r}, got {ds.partition_key!r}."
            )

    if validated_pk is None:
        parts = [config.pipeline_name]
        for name in sorted(config.required_datasets):
            ds = states.get(name)
            version = ds.version if (ds and ds.version) else "MISSING"
            parts.append(f"{name}={version}")
        raw = "|".join(parts)
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()

    version_pairs = [
        [
            name,
            (
                states[name].version
                if (name in states and states[name].version)
                else "MISSING"
            ),
        ]
        for name in sorted(config.required_datasets)
    ]
    canonical = json.dumps(
        {
            "pipeline_name": config.pipeline_name,
            "partition_key": validated_pk,
            "versions": version_pairs,
        },
        separators=(",", ":"),
        ensure_ascii=True,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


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
        *,
        partition_key: Optional[str] = None,
    ) -> LogicalRun:
        """Create, persist, and return a LogicalRun for this trigger key."""
        validated_pk = validate_partition_key(partition_key)
        if config.is_partitioned and validated_pk is None:
            raise ValueError(
                f"partition_key is required when creating a run for partitioned "
                f"pipeline '{config.pipeline_name}'."
            )
        if not config.is_partitioned and validated_pk is not None:
            raise ValueError(
                f"partition_key={validated_pk!r} cannot be set for unpartitioned "
                f"pipeline '{config.pipeline_name}'."
            )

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
                or existing.partition_key != validated_pk
            ):
                raise DuplicateRunConflictError(
                    f"Conflicting metadata for existing trigger_key '{trigger_key}': "
                    f"existing=({existing.pipeline_name}, {existing.partition_key}, {existing.trigger_versions}), "
                    f"requested=({config.pipeline_name}, {validated_pk}, {trigger_versions})."
                )
            return existing

        run = LogicalRun(
            run_id=uuid.uuid4().hex[:12],   # short, readable, unique
            pipeline_name=config.pipeline_name,
            triggered_at=_utc_now(),
            trigger_versions=trigger_versions,
            status=status,
            partition_key=validated_pk,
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
                    partition_key=run.partition_key,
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

    def reload(self) -> None:
        """Refresh in-memory runs and trigger index from the backing storage."""
        self._load()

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
