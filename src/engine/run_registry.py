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

from src.models.logical_run import LogicalRun
from src.models.pipeline_config import PipelineConfig
from src.models.dataset_state import DatasetState


class RunRegistryError(IOError):
    """Raised when the run registry file cannot be read or written."""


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

    Loads the run list from disk on construction and keeps an in-memory
    index (trigger_key → run_id) for fast duplicate detection.

    Args:
        pipeline_name: Used to derive the registry file name.
        state_dir:     Directory where the JSON registry file is stored.
    """

    def __init__(self, pipeline_name: str, state_dir: Path) -> None:
        self._pipeline_name = pipeline_name
        self._state_dir = state_dir
        self._registry_file = state_dir / f"{pipeline_name}_runs.json"
        # trigger_key -> run_id
        self._index: Dict[str, str] = {}
        # ordered run list (for the JSON file and human inspection)
        self._runs: List[LogicalRun] = []
        self._load()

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
    ) -> LogicalRun:
        """Create, persist, and return a new LogicalRun for this trigger key.

        Callers MUST check ``find_run`` first.  This method does not enforce
        uniqueness itself — it trusts the caller to do the idempotency check.

        Args:
            trigger_key: The deterministic key derived by ``build_trigger_key``.
            config:      Pipeline configuration.
            states:      Current dataset states (versions are captured here).

        Returns:
            The newly created and persisted ``LogicalRun``.
        """
        trigger_versions = {
            name: (states[name].version or "MISSING")
            for name in sorted(config.required_datasets)
            if name in states
        }
        run = LogicalRun(
            run_id=uuid.uuid4().hex[:12],   # short, readable, unique
            pipeline_name=config.pipeline_name,
            triggered_at=_utc_now(),
            trigger_versions=trigger_versions,
        )
        self._runs.append(run)
        self._index[trigger_key] = run.run_id
        self._save()
        return run

    @property
    def all_runs(self) -> List[LogicalRun]:
        """Ordered list of all registered runs (oldest first)."""
        return list(self._runs)

    # ------------------------------------------------------------------
    # Persistence helpers
    # ------------------------------------------------------------------

    def _load(self) -> None:
        """Load runs from disk.  No-op if the file does not exist yet."""
        self._state_dir.mkdir(parents=True, exist_ok=True)
        if not self._registry_file.exists():
            return
        try:
            raw = self._registry_file.read_text(encoding="utf-8")
        except OSError as exc:
            raise RunRegistryError(
                f"Cannot read run registry '{self._registry_file}': {exc}"
            ) from exc
        try:
            data = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise RunRegistryError(
                f"Run registry '{self._registry_file}' is not valid JSON: {exc}"
            ) from exc

        for entry in data.get("runs", []):
            run = LogicalRun.from_dict(entry)
            trigger_key = entry.get("trigger_key", "")
            self._runs.append(run)
            if trigger_key:
                self._index[trigger_key] = run.run_id

    def _save(self) -> None:
        """Persist all runs to disk atomically, including the trigger key index."""
        self._state_dir.mkdir(parents=True, exist_ok=True)
        # Reconstruct the inverted index for serialisation.
        key_for_run: Dict[str, str] = {v: k for k, v in self._index.items()}
        payload = {
            "pipeline_name": self._pipeline_name,
            "saved_at": _utc_now(),
            "runs": [
                {**run.to_dict(), "trigger_key": key_for_run.get(run.run_id, "")}
                for run in self._runs
            ],
        }
        serialized = json.dumps(payload, indent=2, ensure_ascii=False)
        tmp_path: Optional[Path] = None

        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=self._state_dir,
                prefix=f".{self._pipeline_name}_runs_",
                suffix=".tmp",
                delete=False,
            ) as tmp_file:
                tmp_path = Path(tmp_file.name)
                tmp_file.write(serialized)
                tmp_file.flush()
                os.fsync(tmp_file.fileno())

            os.replace(tmp_path, self._registry_file)
        except OSError as exc:
            if tmp_path is not None and tmp_path.exists():
                try:
                    tmp_path.unlink()
                except OSError:
                    pass
            raise RunRegistryError(
                f"Cannot write run registry '{self._registry_file}': {exc}"
            ) from exc


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _utc_now() -> str:
    return datetime.now(tz=timezone.utc).isoformat()
