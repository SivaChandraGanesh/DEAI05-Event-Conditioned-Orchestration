"""
Storage Abstraction Layer for DEAI-05 Orchestration Engine.

Provides an abstract interface (StorageBackend) and two concrete implementations:
1. JsonFileStorage: Durable persistence using local JSON files with atomic
   temporary file + fsync + os.replace replacement semantics.
2. InMemoryStorage: Ephemeral, in-memory persistence with deep-copy isolation
   for fair, zero-I/O benchmarking against polling.

Design Principles:
- Backward-compatible: JsonFileStorage matches the exact schema and file
  locations of legacy state_store.py and run_registry.py.
- Isolated: InMemoryStorage creates defensive copies on reads and writes to
  prevent reference aliasing or cross-trial state leakage.
- Instrumented: Both backends record exact read and write operation counts
  (state_reads, state_writes, run_reads, run_writes).
"""

from abc import ABC, abstractmethod
from contextlib import AbstractContextManager
from copy import deepcopy
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import tempfile
import time
from typing import Any, ContextManager, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple, Type, Union

from src.models.dataset_state import DatasetState, STATUS_MISSING
from src.models.logical_run import LogicalRun

PartitionStateKey = Tuple[str, Optional[str]]


# ---------------------------------------------------------------------------
# Exceptions
# ---------------------------------------------------------------------------

class StorageError(IOError):
    """Base exception for storage backend operations."""


class StateStoreError(StorageError):
    """Raised when dataset states cannot be read from or written to storage."""


class RunRegistryError(StorageError):
    """Raised when run registry data cannot be read from or written to storage."""


class DuplicateRunConflictError(RunRegistryError, ValueError):
    """Raised when create/insert is attempted for an existing trigger_key with conflicting metadata."""


class StorageTransaction(ABC):
    """Transactional unit of work spanning dataset-state and logical-run persistence."""

    @abstractmethod
    def load_partitioned_state(
        self,
        pipeline_name: str,
        required_datasets: Optional[Iterable[str]] = None,
    ) -> Dict[PartitionStateKey, DatasetState]:
        """Read authoritative dataset states inside the open transaction."""
        ...

    @abstractmethod
    def upsert_dataset_state(
        self,
        pipeline_name: str,
        state: DatasetState,
    ) -> None:
        """Persist a single accepted dataset-partition state inside the transaction."""
        ...

    @abstractmethod
    def find_run_by_trigger_key(
        self,
        pipeline_name: str,
        trigger_key: str,
    ) -> Optional[LogicalRun]:
        """Lookup an existing logical run inside the transaction."""
        ...

    @abstractmethod
    def find_pending_runs(
        self,
        pipeline_name: str,
    ) -> List[LogicalRun]:
        """Return ordered PENDING runs for ``pipeline_name`` inside the transaction."""
        ...

    @abstractmethod
    def insert_logical_run(
        self,
        pipeline_name: str,
        trigger_key: str,
        run: LogicalRun,
    ) -> LogicalRun:
        """Insert a new logical run or return identical existing run idempotently."""
        ...

    @abstractmethod
    def update_run_status(
        self,
        pipeline_name: str,
        run_id: str,
        status: str,
    ) -> Optional[LogicalRun]:
        """Transition a persisted logical run status inside the transaction."""
        ...


# ---------------------------------------------------------------------------
# Storage Interface
# ---------------------------------------------------------------------------

class StorageBackend(ABC):
    """Abstract interface for pipeline state and run persistence."""

    @property
    @abstractmethod
    def mode(self) -> str:
        """Return storage mode name: 'disk' or 'memory'."""
        ...

    @property
    @abstractmethod
    def is_durable(self) -> bool:
        """Return True if storage survives process termination, False for ephemeral."""
        ...

    @property
    def supports_transactions(self) -> bool:
        """Return True when this backend provides atomic multi-record DB transactions."""
        return False

    def transaction(self, pipeline_name: str) -> ContextManager[StorageTransaction]:
        """Open a scoped transactional context for backends supporting ACID guarantees."""
        raise NotImplementedError(
            f"{type(self).__name__} does not implement atomic DB transactions."
        )

    # --- Dataset State Operations ---

    @abstractmethod
    def initialize_state(
        self,
        pipeline_name: str,
        required_datasets: Iterable[str],
    ) -> Dict[str, DatasetState]:
        """Load existing states or initialize fresh MISSING states for required datasets."""
        ...

    @abstractmethod
    def load_state(
        self,
        pipeline_name: str,
        required_datasets: Optional[Iterable[str]] = None,
    ) -> Dict[str, DatasetState]:
        """Load dataset states for a pipeline."""
        ...

    @abstractmethod
    def save_state(
        self,
        pipeline_name: str,
        states: Dict[str, DatasetState],
    ) -> None:
        """Persist current dataset states for a pipeline."""
        ...

    def load_partitioned_state(
        self,
        pipeline_name: str,
    ) -> Dict[PartitionStateKey, DatasetState]:
        """Load dataset states keyed unambiguously by ``(dataset_name, partition_key)``."""
        legacy = self.load_state(pipeline_name)
        return {(name, ds.partition_key): ds for name, ds in legacy.items()}

    def save_partitioned_state(
        self,
        pipeline_name: str,
        states: Mapping[PartitionStateKey, DatasetState],
    ) -> None:
        """Persist dataset states keyed by ``(dataset_name, partition_key)``."""
        if any(pk is not None for (_, pk) in states.keys()):
            raise StateStoreError(
                f"{type(self).__name__} does not support partitioned states."
            )
        self.save_state(
            pipeline_name, {ds_name: st for (ds_name, _), st in states.items()}
        )

    # --- Logical Run Operations ---

    @abstractmethod
    def load_runs(
        self,
        pipeline_name: str,
    ) -> Tuple[List[LogicalRun], Dict[str, str]]:
        """Load registered runs and index (trigger_key -> run_id) for a pipeline."""
        ...

    @abstractmethod
    def save_runs(
        self,
        pipeline_name: str,
        runs: List[LogicalRun],
        index: Dict[str, str],
    ) -> None:
        """Persist registered runs and trigger_key index for a pipeline."""
        ...

    # --- I/O Metrics & Diagnostics ---

    @property
    @abstractmethod
    def stats(self) -> Dict[str, int]:
        """Return operation counts: state_reads, state_writes, run_reads, run_writes."""
        ...

    @abstractmethod
    def reset_stats(self) -> None:
        """Reset operation counters."""
        ...


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

_TRANSIENT_WINDOWS_ERRNOS = frozenset({5, 32})  # ERROR_ACCESS_DENIED, ERROR_SHARING_VIOLATION
_DEFAULT_REPLACE_RETRY_DELAYS_S: Tuple[float, ...] = (
    0.002,
    0.005,
    0.01,
    0.02,
    0.04,
    0.06,
    0.08,
    0.1,
)


def _utc_now() -> str:
    """Return the current UTC time as an ISO-8601 string."""
    return datetime.now(tz=timezone.utc).isoformat()


def _is_transient_replace_error(exc: OSError) -> bool:
    """Return True for transient Windows file-lock errors during atomic replace."""
    winerror = getattr(exc, "winerror", None)
    if winerror in _TRANSIENT_WINDOWS_ERRNOS:
        return True
    return os.name == "nt" and isinstance(exc, PermissionError) and winerror is None


def atomic_replace_with_retry(
    src_path: Union[str, Path],
    dst_path: Union[str, Path],
    *,
    retry_delays: Sequence[float] = _DEFAULT_REPLACE_RETRY_DELAYS_S,
) -> None:
    """Atomically replace ``dst_path`` with ``src_path``, retrying transient Windows locks."""
    for delay in (*retry_delays, None):
        try:
            os.replace(src_path, dst_path)
            return
        except OSError as exc:
            if delay is None or not _is_transient_replace_error(exc):
                raise
            time.sleep(delay)


# ---------------------------------------------------------------------------
# JsonFileStorage Implementation
# ---------------------------------------------------------------------------

class JsonFileStorage(StorageBackend):
    """Durable file-based persistence using atomic JSON file replacement.

    Preserves exact schema, file paths, and crash-resilient temporary file +
    fsync + os.replace() behavior from the original state_store and run_registry.

    Args:
        state_dir: Root directory for JSON state files (e.g. 'state/').
    """

    def __init__(self, state_dir: Union[Path, str]) -> None:
        self._state_dir = Path(state_dir)
        self._stats = {
            "state_reads": 0,
            "state_writes": 0,
            "run_reads": 0,
            "run_writes": 0,
        }

    @property
    def mode(self) -> str:
        return "disk"

    @property
    def is_durable(self) -> bool:
        return True

    @property
    def state_dir(self) -> Path:
        """The directory containing state and run files."""
        return self._state_dir

    @property
    def stats(self) -> Dict[str, int]:
        d = dict(self._stats)
        d["total_reads"] = d["state_reads"] + d["run_reads"]
        d["total_writes"] = d["state_writes"] + d["run_writes"]
        return d

    def reset_stats(self) -> None:
        for k in self._stats:
            self._stats[k] = 0

    def _state_file_path(self, pipeline_name: str) -> Path:
        return self._state_dir / f"{pipeline_name}_state.json"

    def _runs_file_path(self, pipeline_name: str) -> Path:
        return self._state_dir / f"{pipeline_name}_runs.json"

    def initialize_state(
        self,
        pipeline_name: str,
        required_datasets: Iterable[str],
    ) -> Dict[str, DatasetState]:
        self._state_dir.mkdir(parents=True, exist_ok=True)
        state_file = self._state_file_path(pipeline_name)

        if state_file.exists():
            return self.load_state(pipeline_name, required_datasets)

        states: Dict[str, DatasetState] = {
            name: DatasetState(dataset_name=name, status=STATUS_MISSING)
            for name in required_datasets
        }
        self.save_state(pipeline_name, states)
        return states

    def load_state(
        self,
        pipeline_name: str,
        required_datasets: Optional[Iterable[str]] = None,
    ) -> Dict[str, DatasetState]:
        state_file = self._state_file_path(pipeline_name)
        req = set(required_datasets) if required_datasets is not None else set()

        if not state_file.exists():
            self._stats["state_reads"] += 1
            return {
                name: DatasetState(dataset_name=name, status=STATUS_MISSING)
                for name in req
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
            if ds.partition_key is not None:
                raise StateStoreError(
                    f"State file '{state_file}' contains partitioned records; "
                    f"use load_partitioned_state() instead of unpartitioned load_state()."
                )
            states[ds.dataset_name] = ds

        for name in req:
            if name not in states:
                states[name] = DatasetState(dataset_name=name, status=STATUS_MISSING)

        self._stats["state_reads"] += 1
        return states

    def load_partitioned_state(
        self,
        pipeline_name: str,
    ) -> Dict[PartitionStateKey, DatasetState]:
        state_file = self._state_file_path(pipeline_name)
        if not state_file.exists():
            self._stats["state_reads"] += 1
            return {}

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

        states: Dict[PartitionStateKey, DatasetState] = {}
        for entry in data.get("datasets", []):
            ds = DatasetState.from_dict(entry)
            states[(ds.dataset_name, ds.partition_key)] = ds

        self._stats["state_reads"] += 1
        return states

    def save_partitioned_state(
        self,
        pipeline_name: str,
        states: Mapping[PartitionStateKey, DatasetState],
    ) -> None:
        for (ds_name, pk), ds in states.items():
            if ds.dataset_name != ds_name or ds.partition_key != pk:
                raise StateStoreError(
                    f"Partition state key {(ds_name, pk)!r} does not match "
                    f"DatasetState ({ds.dataset_name!r}, {ds.partition_key!r})."
                )
        self._write_state_records(pipeline_name, list(states.values()))

    def _atomic_write_json(
        self,
        target_path: Path,
        payload: Dict[str, Any],
        *,
        temp_prefix: str,
        error_cls: Type[StorageError],
        error_label: str,
    ) -> None:
        """Serialize JSON and atomically replace ``target_path`` via fsynced temp file."""
        self._state_dir.mkdir(parents=True, exist_ok=True)
        serialized = json.dumps(payload, indent=2, ensure_ascii=False)
        tmp_path: Optional[Path] = None

        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=self._state_dir,
                prefix=temp_prefix,
                suffix=".tmp",
                delete=False,
            ) as tmp_file:
                tmp_path = Path(tmp_file.name)
                tmp_file.write(serialized)
                tmp_file.flush()
                os.fsync(tmp_file.fileno())

            atomic_replace_with_retry(tmp_path, target_path)
        except OSError as exc:
            if tmp_path is not None and tmp_path.exists():
                try:
                    tmp_path.unlink()
                except OSError:
                    pass
            raise error_cls(
                f"Cannot write {error_label} '{target_path}': {exc}"
            ) from exc

    def _write_state_records(
        self,
        pipeline_name: str,
        records: List[DatasetState],
    ) -> None:
        state_file = self._state_file_path(pipeline_name)
        payload = {
            "pipeline_name": pipeline_name,
            "saved_at": _utc_now(),
            "datasets": [ds.to_dict() for ds in records],
        }
        self._atomic_write_json(
            state_file,
            payload,
            temp_prefix=f".{pipeline_name}_state_",
            error_cls=StateStoreError,
            error_label="state file",
        )
        self._stats["state_writes"] += 1

    def save_state(
        self,
        pipeline_name: str,
        states: Dict[str, DatasetState],
    ) -> None:
        self._write_state_records(pipeline_name, list(states.values()))

    def load_runs(
        self,
        pipeline_name: str,
    ) -> Tuple[List[LogicalRun], Dict[str, str]]:
        self._state_dir.mkdir(parents=True, exist_ok=True)
        runs_file = self._runs_file_path(pipeline_name)

        if not runs_file.exists():
            self._stats["run_reads"] += 1
            return [], {}

        try:
            raw = runs_file.read_text(encoding="utf-8")
        except OSError as exc:
            raise RunRegistryError(
                f"Cannot read run registry '{runs_file}': {exc}"
            ) from exc

        try:
            data = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise RunRegistryError(
                f"Run registry '{runs_file}' is not valid JSON: {exc}"
            ) from exc

        runs: List[LogicalRun] = []
        index: Dict[str, str] = {}
        for entry in data.get("runs", []):
            run = LogicalRun.from_dict(entry)
            trigger_key = entry.get("trigger_key", "")
            runs.append(run)
            if trigger_key:
                index[trigger_key] = run.run_id

        self._stats["run_reads"] += 1
        return runs, index

    def save_runs(
        self,
        pipeline_name: str,
        runs: List[LogicalRun],
        index: Dict[str, str],
    ) -> None:
        runs_file = self._runs_file_path(pipeline_name)
        key_for_run: Dict[str, str] = {v: k for k, v in index.items()}
        payload = {
            "pipeline_name": pipeline_name,
            "saved_at": _utc_now(),
            "runs": [
                {**run.to_dict(), "trigger_key": key_for_run.get(run.run_id, "")}
                for run in runs
            ],
        }
        self._atomic_write_json(
            runs_file,
            payload,
            temp_prefix=f".{pipeline_name}_runs_",
            error_cls=RunRegistryError,
            error_label="run registry",
        )
        self._stats["run_writes"] += 1


# ---------------------------------------------------------------------------
# InMemoryStorage Implementation
# ---------------------------------------------------------------------------

class InMemoryStorage(StorageBackend):
    """Ephemeral, purely in-memory persistence layer.

    Performs defensive deep-copies on every save and load to prevent accidental
    shared mutable state between trials or external caller mutation.

    Does NOT persist to the filesystem. Useful for zero-I/O benchmarking
    against polling baselines.
    """

    def __init__(self) -> None:
        self._states: Dict[str, Dict[PartitionStateKey, DatasetState]] = {}
        self._runs: Dict[str, List[LogicalRun]] = {}
        self._indices: Dict[str, Dict[str, str]] = {}
        self._stats = {
            "state_reads": 0,
            "state_writes": 0,
            "run_reads": 0,
            "run_writes": 0,
        }

    @property
    def mode(self) -> str:
        return "memory"

    @property
    def is_durable(self) -> bool:
        return False

    @property
    def stats(self) -> Dict[str, int]:
        d = dict(self._stats)
        d["total_reads"] = d["state_reads"] + d["run_reads"]
        d["total_writes"] = d["state_writes"] + d["run_writes"]
        return d

    def reset_stats(self) -> None:
        for k in self._stats:
            self._stats[k] = 0

    def reset(self) -> None:
        """Clear all stored state, runs, and operation counters."""
        self._states.clear()
        self._runs.clear()
        self._indices.clear()
        self.reset_stats()

    def initialize_state(
        self,
        pipeline_name: str,
        required_datasets: Iterable[str],
    ) -> Dict[str, DatasetState]:
        if pipeline_name in self._states:
            return self.load_state(pipeline_name, required_datasets)

        states: Dict[str, DatasetState] = {
            name: DatasetState(dataset_name=name, status=STATUS_MISSING)
            for name in required_datasets
        }
        self.save_state(pipeline_name, states)
        return self.load_state(pipeline_name, required_datasets)

    def load_state(
        self,
        pipeline_name: str,
        required_datasets: Optional[Iterable[str]] = None,
    ) -> Dict[str, DatasetState]:
        self._stats["state_reads"] += 1
        req = set(required_datasets) if required_datasets is not None else set()

        raw_states = self._states.get(pipeline_name, {})
        if any(pk is not None for (_, pk) in raw_states.keys()):
            raise StateStoreError(
                f"InMemoryStorage contains partitioned records for '{pipeline_name}'; "
                f"use load_partitioned_state() instead of unpartitioned load_state()."
            )
        # Return deep-copied state objects
        result: Dict[str, DatasetState] = {
            ds_name: DatasetState.from_dict(v.to_dict())
            for (ds_name, _), v in raw_states.items()
        }

        for name in req:
            if name not in result:
                result[name] = DatasetState(dataset_name=name, status=STATUS_MISSING)

        return result

    def save_state(
        self,
        pipeline_name: str,
        states: Dict[str, DatasetState],
    ) -> None:
        self._stats["state_writes"] += 1
        # Store deep-copied state objects to prevent external mutation
        self._states[pipeline_name] = {
            (k, v.partition_key): DatasetState.from_dict(v.to_dict())
            for k, v in states.items()
        }

    def load_partitioned_state(
        self,
        pipeline_name: str,
    ) -> Dict[PartitionStateKey, DatasetState]:
        self._stats["state_reads"] += 1
        raw_states = self._states.get(pipeline_name, {})
        return {
            (ds_name, pk): DatasetState.from_dict(v.to_dict())
            for (ds_name, pk), v in raw_states.items()
        }

    def save_partitioned_state(
        self,
        pipeline_name: str,
        states: Mapping[PartitionStateKey, DatasetState],
    ) -> None:
        copied: Dict[PartitionStateKey, DatasetState] = {}
        for (ds_name, pk), ds in states.items():
            if ds.dataset_name != ds_name or ds.partition_key != pk:
                raise StateStoreError(
                    f"Partition state key {(ds_name, pk)!r} does not match "
                    f"DatasetState ({ds.dataset_name!r}, {ds.partition_key!r})."
                )
            copied[(ds_name, pk)] = DatasetState.from_dict(ds.to_dict())
        self._stats["state_writes"] += 1
        self._states[pipeline_name] = copied

    def load_runs(
        self,
        pipeline_name: str,
    ) -> Tuple[List[LogicalRun], Dict[str, str]]:
        self._stats["run_reads"] += 1
        raw_runs = self._runs.get(pipeline_name, [])
        runs = [LogicalRun.from_dict(r.to_dict()) for r in raw_runs]
        index = dict(self._indices.get(pipeline_name, {}))
        return runs, index

    def save_runs(
        self,
        pipeline_name: str,
        runs: List[LogicalRun],
        index: Dict[str, str],
    ) -> None:
        self._stats["run_writes"] += 1
        self._runs[pipeline_name] = [LogicalRun.from_dict(r.to_dict()) for r in runs]
        self._indices[pipeline_name] = dict(index)

