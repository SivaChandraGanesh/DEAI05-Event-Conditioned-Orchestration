# DEAI-05: PostgreSQL Persistence & Transactional Concurrency Contract

**Status:** Live-Verified Against `PostgreSQL 16.16` (`PostgresStorage`, SQL Schema, Transactional `Orchestrator` Path, Mocked Unit Tests, and All 5 Live PG Integration & Concurrency Tests Passing)  
**Optional Dependency:** `psycopg[binary]>=3.2,<4.0` ([requirements-postgres.txt](../requirements-postgres.txt)) — verified in local `.venv` with `psycopg 3.3.9` (`psycopg-binary 3.3.9`) on Python `3.11.9` against `PostgreSQL 16.16 on x86_64-pc-linux-musl`; core models, engine, baselines, JSON storage, and memory storage remain 100% Python stdlib-only.

---

## 1. Schema & Uniqueness Constraints ([postgres_schema.sql](../src/adapters/sql/postgres_schema.sql))
Non-destructive, idempotent initialization (`CREATE TABLE IF NOT EXISTS ...`):
1. **`deai_pipeline_scopes`**: `pipeline_name TEXT PRIMARY KEY` anchor row locked per pipeline during write/evaluation transactions.
2. **`deai_dataset_states`**: `PRIMARY KEY (pipeline_name, dataset_name, is_partitioned, partition_key)`.
   - Prevents nullable-key uniqueness loopholes via `CHECK ((is_partitioned = FALSE AND partition_key = '') OR (is_partitioned = TRUE AND partition_key <> ''))`.
   - Enforces valid statuses (`MISSING`, `READY`, `CORRUPTED`, `FAILED`) and stores `version`, `last_updated`, `accepted_sequence`, and `last_event_id`.
3. **`deai_logical_runs`**: `PRIMARY KEY (pipeline_name, trigger_key)` and `UNIQUE (pipeline_name, run_id)`.
   - Stores `is_partitioned`, `partition_key`, `triggered_at`, `trigger_versions_json JSONB`, and `status` (`PENDING`, `TRIGGERED`) ordered monotonically by `created_seq`.

---

## 2. Transaction Boundary & Concurrency Control
Under `PostgresStorage.transaction(pipeline_name)`:
1. Ensures `deai_pipeline_scopes` row exists (`ON CONFLICT DO NOTHING`) and acquires `SELECT ... FROM deai_pipeline_scopes WHERE pipeline_name = %s FOR UPDATE`.
2. Concurrent writers to the same pipeline serialize cleanly before reading `deai_dataset_states`, eliminating PostgreSQL `READ COMMITTED` phantom/missed-trigger races and stale-sequence overwrites.
3. Within **one atomic database transaction**, `Orchestrator`:
   - Reads authoritative persisted states,
   - Classifies incoming events (`STALE_EVENT` / `DUPLICATE_EVENT` / `ACCEPT`),
   - Upserts the accepted `(dataset_name, partition_key)` state row,
   - Evaluates the `ALL` / `ALL`-equivalent condition,
   - Inserts any newly eligible `LogicalRun` with `status = 'PENDING'`.
4. **Rollback & Commit Discipline:** Any failure inside the transaction rolls back **both** dataset state and `PENDING` run intent atomically. When ready to trigger, PostgreSQL commits `PENDING` **before** calling `trigger_pipeline(...)` outside the database transaction (never holding DB locks during external I/O), then transitions `PENDING -> TRIGGERED` in a dedicated confirmation transaction.
5. **External Dispatch & Concurrent `PENDING` Recovery Boundary (Task 10 Airflow Requirement):**
   - PostgreSQL guarantees **at most one `LogicalRun` row and one stable `run_id`** in `deai_logical_runs` (`pk_deai_logical_runs`, `uq_deai_logical_runs_pipeline_run_id`).
   - However, because Transaction 1 commits `PENDING` and releases DB locks **before** `trigger_pipeline()` executes, two workers racing between `PENDING` commit and `TRIGGERED` confirmation (e.g., concurrent `reconcile_pending_runs()` startup workers or concurrent duplicate replay while dispatch is in flight) can both observe `status = 'PENDING'` and invoke `trigger_pipeline()` with the same `run_id`. Both status updates converge idempotently to `TRIGGERED`, **without** guaranteeing single external invocation.
   - Therefore, the real Apache Airflow adapter (Task 10) **must** pass `run_id` as Airflow's idempotent `dag_run_id` (and treat HTTP `409 Conflict` / existing identical `dag_run_id` cleanly) to achieve end-to-end idempotent external execution.

---

## 3. Setup, Docker Test Container & Verification Commands
1. Create a virtual environment and install the optional dependency:
   ```powershell
   python -m venv .venv
   .\.venv\Scripts\pip install -r requirements-postgres.txt pytest
   ```
2. Start an isolated disposable PostgreSQL 16 container bound to localhost only (`127.0.0.1:5433`, leaving host port `5432` untouched):
   ```powershell
   docker run -d --name deai05-pg-test -e POSTGRES_USER=deai05_test -e POSTGRES_PASSWORD=<temp_pw> -e POSTGRES_DB=deai05_test -p 127.0.0.1:5433:5432 postgres:16-alpine
   ```
3. Set the session-only DSN (never hardcode or commit credentials) and run live PostgreSQL + full suites:
   ```powershell
   $env:DEAI05_POSTGRES_DSN = "postgresql://deai05_test:<temp_pw>@127.0.0.1:5433/deai05_test"
   .\.venv\Scripts\python -m pytest tests/test_postgres_integration.py -v
   .\.venv\Scripts\python -m pytest -q
   ```

## 4. Verified Results (November 26, 2026)
- **Live PostgreSQL integration & multi-connection concurrency (`tests/test_postgres_integration.py`):** 5 passed (`5/5`, including `deai_pipeline_scopes ... FOR UPDATE` concurrent triggers, stale-sequence contention, transaction rollback, CHECK constraints, and concurrent `PENDING` recovery).
- **Offline mocked DBAPI unit tests (`tests/test_postgres_storage.py`):** 6 passed.

