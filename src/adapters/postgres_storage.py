"""Optional PostgreSQL StorageBackend adapter with ACID transactions and row locks.

Core DEAI-05 models and engine modules remain Python standard-library only;
optional ``psycopg`` (v3) is imported strictly within this adapter when used.
"""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
import json
import os
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, Iterator, List, Mapping, Optional, Tuple

from src.engine.storage import (
    DuplicateRunConflictError,
    PartitionStateKey,
    RunRegistryError,
    StateStoreError,
    StorageBackend,
    StorageError,
    StorageTransaction,
)
from src.models.dataset_state import DatasetState, STATUS_MISSING, validate_partition_key
from src.models.logical_run import LogicalRun, RUN_STATUS_PENDING


DEFAULT_SCHEMA_PATH = Path(__file__).resolve().parent / "sql" / "postgres_schema.sql"
ENV_POSTGRES_DSN = "DEAI05_POSTGRES_DSN"


class PostgresStorageError(StorageError):
    """Base error raised by the PostgreSQL storage adapter."""


class PostgresDependencyError(PostgresStorageError):
    """Raised when the optional ``psycopg`` driver is not installed."""


class PostgresConfigurationError(PostgresStorageError):
    """Raised when no PostgreSQL DSN or connection factory is provided."""


def _load_psycopg() -> Any:
    """Import ``psycopg`` lazily so core engine modules stay stdlib-only."""
    try:
        import psycopg  # type: ignore[import-not-found]
    except ImportError as exc:
        raise PostgresDependencyError(
            "Optional package 'psycopg' is required for PostgresStorage. "
            "Install it via: pip install -r requirements-postgres.txt"
        ) from exc
    return psycopg


def _load_schema_statements(schema_path: Optional[Path] = None) -> List[str]:
    """Read SQL statements from the non-destructive PostgreSQL schema file."""
    path = schema_path or DEFAULT_SCHEMA_PATH
    raw_sql = path.read_text(encoding="utf-8")
    statements: List[str] = []
    current_lines: List[str] = []
    for line in raw_sql.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("--"):
            continue
        current_lines.append(line)
        if stripped.endswith(";"):
            stmt = "\n".join(current_lines).strip()
            if stmt:
                statements.append(stmt)
            current_lines = []
    tail = "\n".join(current_lines).strip()
    if tail:
        statements.append(tail)
    return statements


def _decode_trigger_versions(raw_versions: Any) -> Dict[str, str]:
    if isinstance(raw_versions, dict):
        return {str(k): str(v) for k, v in raw_versions.items()}
    if isinstance(raw_versions, str):
        loaded = json.loads(raw_versions)
        return {str(k): str(v) for k, v in loaded.items()}
    raise RunRegistryError(
        f"Unexpected trigger_versions_json value from PostgreSQL: {type(raw_versions).__name__}."
    )


def _split_partition_fields(partition_key: Optional[str]) -> Tuple[bool, str]:
    validated = validate_partition_key(partition_key)
    if validated is None:
        return False, ""
    return True, validated


def _combine_partition_fields(is_partitioned: Any, partition_key: Any) -> Optional[str]:
    if bool(is_partitioned):
        if not partition_key:
            raise StateStoreError(
                "Corrupt database record: is_partitioned=TRUE with empty partition_key."
            )
        return str(partition_key)
    return None


@contextmanager
def _managed_db_transaction(conn: Any) -> Iterator[None]:
    """Open an explicit DB transaction across psycopg v3 or PEP-249 connections."""
    if hasattr(conn, "transaction") and callable(conn.transaction):
        with conn.transaction():
            yield
    else:
        cursor = conn.cursor()
        try:
            cursor.execute("BEGIN")
        except Exception:
            cursor.close()
            raise
        cursor.close()
        try:
            yield
        except Exception:
            conn.rollback()
            raise
        else:
            conn.commit()


class PostgresTransaction(StorageTransaction):
    """Scoped PostgreSQL transaction bound to a locked pipeline scope row."""

    def __init__(self, conn: Any, stats: Dict[str, int]) -> None:
        self._conn = conn
        self._stats = stats

    def load_partitioned_state(
        self,
        pipeline_name: str,
        required_datasets: Optional[Iterable[str]] = None,
    ) -> Dict[PartitionStateKey, DatasetState]:
        with self._conn.cursor() as cur:
            cur.execute(
                """
                SELECT dataset_name, is_partitioned, partition_key, status,
                       version, last_updated, accepted_sequence, last_event_id
                FROM deai_dataset_states
                WHERE pipeline_name = %s
                ORDER BY dataset_name ASC, is_partitioned ASC, partition_key ASC
                """,
                (pipeline_name,),
            )
            rows = cur.fetchall()

        states: Dict[PartitionStateKey, DatasetState] = {}
        has_partitioned = False
        for row in rows:
            (
                ds_name,
                is_part,
                pk_val,
                status,
                version,
                last_updated,
                accepted_seq,
                last_event_id,
            ) = row
            pk = _combine_partition_fields(is_part, pk_val)
            if pk is not None:
                has_partitioned = True
            states[(ds_name, pk)] = DatasetState(
                dataset_name=ds_name,
                status=status,
                version=version,
                last_updated=last_updated,
                accepted_sequence=accepted_seq,
                last_event_id=last_event_id,
                partition_key=pk,
            )

        if required_datasets is not None and not has_partitioned:
            for req_name in required_datasets:
                if (req_name, None) not in states:
                    states[(req_name, None)] = DatasetState(
                        dataset_name=req_name,
                        status=STATUS_MISSING,
                    )

        self._stats["state_reads"] += 1
        return states

    def upsert_dataset_state(
        self,
        pipeline_name: str,
        state: DatasetState,
    ) -> None:
        is_part, pk_val = _split_partition_fields(state.partition_key)
        with self._conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO deai_dataset_states (
                    pipeline_name, dataset_name, is_partitioned, partition_key,
                    status, version, last_updated, accepted_sequence, last_event_id,
                    updated_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (pipeline_name, dataset_name, is_partitioned, partition_key)
                DO UPDATE SET
                    status = EXCLUDED.status,
                    version = EXCLUDED.version,
                    last_updated = EXCLUDED.last_updated,
                    accepted_sequence = EXCLUDED.accepted_sequence,
                    last_event_id = EXCLUDED.last_event_id,
                    updated_at = EXCLUDED.updated_at
                """,
                (
                    pipeline_name,
                    state.dataset_name,
                    is_part,
                    pk_val,
                    state.status,
                    state.version,
                    state.last_updated,
                    state.accepted_sequence,
                    state.last_event_id,
                    datetime.now(tz=timezone.utc),
                ),
            )
        self._stats["state_writes"] += 1

    def find_run_by_trigger_key(
        self,
        pipeline_name: str,
        trigger_key: str,
    ) -> Optional[LogicalRun]:
        with self._conn.cursor() as cur:
            cur.execute(
                """
                SELECT run_id, pipeline_name, triggered_at, trigger_versions_json,
                       status, is_partitioned, partition_key
                FROM deai_logical_runs
                WHERE pipeline_name = %s AND trigger_key = %s
                """,
                (pipeline_name, trigger_key),
            )
            row = cur.fetchone()
        self._stats["run_reads"] += 1
        if row is None:
            return None
        return self._row_to_logical_run(row)

    def find_pending_runs(self, pipeline_name: str) -> List[LogicalRun]:
        with self._conn.cursor() as cur:
            cur.execute(
                """
                SELECT run_id, pipeline_name, triggered_at, trigger_versions_json,
                       status, is_partitioned, partition_key
                FROM deai_logical_runs
                WHERE pipeline_name = %s AND status = %s
                ORDER BY created_seq ASC
                """,
                (pipeline_name, RUN_STATUS_PENDING),
            )
            rows = cur.fetchall()
        self._stats["run_reads"] += 1
        return [self._row_to_logical_run(r) for r in rows]

    def load_all_runs_with_index(
        self, pipeline_name: str
    ) -> Tuple[List[LogicalRun], Dict[str, str]]:
        with self._conn.cursor() as cur:
            cur.execute(
                """
                SELECT trigger_key, run_id, pipeline_name, triggered_at,
                       trigger_versions_json, status, is_partitioned, partition_key
                FROM deai_logical_runs
                WHERE pipeline_name = %s
                ORDER BY created_seq ASC
                """,
                (pipeline_name,),
            )
            rows = cur.fetchall()
        self._stats["run_reads"] += 1
        runs: List[LogicalRun] = []
        index: Dict[str, str] = {}
        for row in rows:
            t_key = row[0]
            run = self._row_to_logical_run(row[1:])
            runs.append(run)
            index[t_key] = run.run_id
        return runs, index

    def insert_logical_run(
        self,
        pipeline_name: str,
        trigger_key: str,
        run: LogicalRun,
    ) -> LogicalRun:
        existing = self.find_run_by_trigger_key(pipeline_name, trigger_key)
        if existing is not None:
            if (
                existing.pipeline_name != run.pipeline_name
                or existing.trigger_versions != run.trigger_versions
                or existing.partition_key != run.partition_key
            ):
                raise DuplicateRunConflictError(
                    f"Conflicting metadata for existing trigger_key '{trigger_key}': "
                    f"existing=({existing.pipeline_name}, {existing.partition_key}, {existing.trigger_versions}), "
                    f"requested=({run.pipeline_name}, {run.partition_key}, {run.trigger_versions})."
                )
            return existing

        is_part, pk_val = _split_partition_fields(run.partition_key)
        versions_json = json.dumps(dict(sorted(run.trigger_versions.items())))
        now_utc = datetime.now(tz=timezone.utc)
        with self._conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO deai_logical_runs (
                    pipeline_name, trigger_key, run_id, is_partitioned, partition_key,
                    triggered_at, trigger_versions_json, status, updated_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s)
                """,
                (
                    pipeline_name,
                    trigger_key,
                    run.run_id,
                    is_part,
                    pk_val,
                    run.triggered_at,
                    versions_json,
                    run.status,
                    now_utc,
                ),
            )
        self._stats["run_writes"] += 1
        return run

    def update_run_status(
        self,
        pipeline_name: str,
        run_id: str,
        status: str,
    ) -> Optional[LogicalRun]:
        with self._conn.cursor() as cur:
            cur.execute(
                """
                UPDATE deai_logical_runs
                SET status = CASE
                        WHEN status = 'TRIGGERED' AND %s = 'PENDING' THEN status
                        ELSE %s
                    END,
                    updated_at = %s
                WHERE pipeline_name = %s AND run_id = %s
                RETURNING run_id, pipeline_name, triggered_at, trigger_versions_json,
                          status, is_partitioned, partition_key
                """,
                (status, status, datetime.now(tz=timezone.utc), pipeline_name, run_id),
            )
            row = cur.fetchone()
        if row is None:
            return None
        self._stats["run_writes"] += 1
        return self._row_to_logical_run(row)

    @staticmethod
    def _row_to_logical_run(row: Tuple[Any, ...]) -> LogicalRun:
        run_id, p_name, triggered_at, versions_raw, status, is_part, pk_val = row
        pk = _combine_partition_fields(is_part, pk_val)
        return LogicalRun(
            run_id=run_id,
            pipeline_name=p_name,
            triggered_at=triggered_at,
            trigger_versions=_decode_trigger_versions(versions_raw),
            status=status,
            partition_key=pk,
        )


class PostgresStorage(StorageBackend):
    """Durable, ACID-transactional PostgreSQL backend for DEAI-05.

    Uses per-pipeline scope row locking (``SELECT ... FROM deai_pipeline_scopes
    FOR UPDATE``) inside an explicit database transaction so authoritative reads,
    dataset-state writes, and ``PENDING`` run-intent insertions execute atomically
    without cross-connection stale overwrites, missed triggers, or duplicate runs.
    """

    def __init__(
        self,
        dsn: Optional[str] = None,
        *,
        connect_factory: Optional[Callable[[], Any]] = None,
        auto_initialize_schema: bool = True,
        schema_path: Optional[Path] = None,
    ) -> None:
        resolved_dsn = dsn if dsn is not None else os.environ.get(ENV_POSTGRES_DSN)
        if connect_factory is None and (not resolved_dsn or not resolved_dsn.strip()):
            raise PostgresConfigurationError(
                f"PostgreSQL DSN is required. Pass dsn=... or set {ENV_POSTGRES_DSN}."
            )
        self._dsn = resolved_dsn
        self._connect_factory = connect_factory
        self._schema_path = schema_path
        self._stats: Dict[str, int] = {
            "state_reads": 0,
            "state_writes": 0,
            "run_reads": 0,
            "run_writes": 0,
            "transactions_started": 0,
            "transactions_committed": 0,
            "transactions_rolled_back": 0,
        }
        if auto_initialize_schema:
            self.initialize_schema()

    @property
    def mode(self) -> str:
        return "postgres"

    @property
    def is_durable(self) -> bool:
        return True

    @property
    def supports_transactions(self) -> bool:
        return True

    @property
    def stats(self) -> Dict[str, int]:
        d = dict(self._stats)
        d["total_reads"] = d["state_reads"] + d["run_reads"]
        d["total_writes"] = d["state_writes"] + d["run_writes"]
        return d

    def reset_stats(self) -> None:
        for k in self._stats:
            self._stats[k] = 0

    def _open_connection(self) -> Any:
        if self._connect_factory is not None:
            return self._connect_factory()
        psycopg = _load_psycopg()
        assert self._dsn is not None
        return psycopg.connect(self._dsn, autocommit=True)

    def initialize_schema(self) -> None:
        """Apply idempotent schema DDL non-destructively (CREATE IF NOT EXISTS)."""
        statements = _load_schema_statements(self._schema_path)
        conn = self._open_connection()
        try:
            with _managed_db_transaction(conn):
                with conn.cursor() as cur:
                    for stmt in statements:
                        cur.execute(stmt)
        finally:
            conn.close()

    @contextmanager
    def transaction(self, pipeline_name: str) -> Iterator[PostgresTransaction]:
        """Acquire the per-pipeline scope row lock and yield an atomic transaction."""
        conn = self._open_connection()
        self._stats["transactions_started"] += 1
        try:
            with _managed_db_transaction(conn):
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO deai_pipeline_scopes (pipeline_name, updated_at)
                        VALUES (%s, %s)
                        ON CONFLICT (pipeline_name) DO NOTHING
                        """,
                        (pipeline_name, datetime.now(tz=timezone.utc)),
                    )
                    cur.execute(
                        """
                        SELECT pipeline_name
                        FROM deai_pipeline_scopes
                        WHERE pipeline_name = %s
                        FOR UPDATE
                        """,
                        (pipeline_name,),
                    )
                tx = PostgresTransaction(conn, self._stats)
                yield tx
            self._stats["transactions_committed"] += 1
        except Exception:
            self._stats["transactions_rolled_back"] += 1
            raise
        finally:
            conn.close()

    # --- StorageBackend contract implementations ---

    def initialize_state(
        self,
        pipeline_name: str,
        required_datasets: Iterable[str],
    ) -> Dict[str, DatasetState]:
        with self.transaction(pipeline_name) as tx:
            existing = tx.load_partitioned_state(pipeline_name)
            if any(pk is not None for (_, pk) in existing.keys()):
                raise StateStoreError(
                    f"Pipeline '{pipeline_name}' contains partitioned records in PostgreSQL; "
                    f"use load_partitioned_state() instead of unpartitioned initialize_state()."
                )
            for name in required_datasets:
                if (name, None) not in existing:
                    tx.upsert_dataset_state(
                        pipeline_name,
                        DatasetState(dataset_name=name, status=STATUS_MISSING),
                    )
            final = tx.load_partitioned_state(pipeline_name, required_datasets)
            return {ds_name: st for (ds_name, _), st in final.items()}

    def load_state(
        self,
        pipeline_name: str,
        required_datasets: Optional[Iterable[str]] = None,
    ) -> Dict[str, DatasetState]:
        with self.transaction(pipeline_name) as tx:
            raw = tx.load_partitioned_state(pipeline_name, required_datasets)
            if any(pk is not None for (_, pk) in raw.keys()):
                raise StateStoreError(
                    f"Pipeline '{pipeline_name}' contains partitioned records in PostgreSQL; "
                    f"use load_partitioned_state() instead of unpartitioned load_state()."
                )
            return {ds_name: st for (ds_name, _), st in raw.items()}

    def save_state(
        self,
        pipeline_name: str,
        states: Dict[str, DatasetState],
    ) -> None:
        with self.transaction(pipeline_name) as tx:
            for ds_name, st in states.items():
                if st.partition_key is not None or st.dataset_name != ds_name:
                    raise StateStoreError(
                        f"Unpartitioned save_state key mismatch: {ds_name!r} -> "
                        f"({st.dataset_name!r}, {st.partition_key!r})."
                    )
                tx.upsert_dataset_state(pipeline_name, st)

    def load_partitioned_state(
        self,
        pipeline_name: str,
    ) -> Dict[PartitionStateKey, DatasetState]:
        with self.transaction(pipeline_name) as tx:
            return tx.load_partitioned_state(pipeline_name)

    def save_partitioned_state(
        self,
        pipeline_name: str,
        states: Mapping[PartitionStateKey, DatasetState],
    ) -> None:
        with self.transaction(pipeline_name) as tx:
            for (ds_name, pk), ds in states.items():
                if ds.dataset_name != ds_name or ds.partition_key != pk:
                    raise StateStoreError(
                        f"Partition state key {(ds_name, pk)!r} does not match "
                        f"DatasetState ({ds.dataset_name!r}, {ds.partition_key!r})."
                    )
                tx.upsert_dataset_state(pipeline_name, ds)

    def load_runs(
        self,
        pipeline_name: str,
    ) -> Tuple[List[LogicalRun], Dict[str, str]]:
        with self.transaction(pipeline_name) as tx:
            return tx.load_all_runs_with_index(pipeline_name)

    def save_runs(
        self,
        pipeline_name: str,
        runs: List[LogicalRun],
        index: Dict[str, str],
    ) -> None:
        key_for_run: Dict[str, str] = {v: k for k, v in index.items()}
        with self.transaction(pipeline_name) as tx:
            for run in runs:
                t_key = key_for_run.get(run.run_id)
                if not t_key:
                    raise RunRegistryError(
                        f"Cannot persist LogicalRun run_id={run.run_id!r} without trigger_key."
                    )
                existing = tx.find_run_by_trigger_key(pipeline_name, t_key)
                if existing is None:
                    tx.insert_logical_run(pipeline_name, t_key, run)
                elif existing.status != run.status and existing.status == RUN_STATUS_PENDING:
                    tx.update_run_status(pipeline_name, existing.run_id, run.status)


__all__ = [
    "DEFAULT_SCHEMA_PATH",
    "ENV_POSTGRES_DSN",
    "PostgresConfigurationError",
    "PostgresDependencyError",
    "PostgresStorage",
    "PostgresStorageError",
    "PostgresTransaction",
]

