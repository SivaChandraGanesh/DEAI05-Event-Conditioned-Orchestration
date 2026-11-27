# DEAI-05: Apache Airflow Trigger Integration Contract

**Selected Version:** Apache Airflow `2.10.5` (`apache/airflow:2.10.5-python3.11`)  
**REST API Version:** Stable v1 (`/api/v1/...`, Basic Auth + Session Auth via FAB auth manager)  
**Adapter Module:** [airflow_trigger.py](../src/adapters/airflow_trigger.py) (100% Python stdlib `urllib.request`)

---

## 1. Version Rationale & Endpoints
Apache Airflow `2.10.5` is pinned because it provides the mature, non-breaking `/api/v1` REST API (`GET /dags/{dag_id}`, `POST /dags/{dag_id}/dagRuns`, `GET /dags/{dag_id}/dagRuns/{dag_run_id}`, `GET /health`) supporting deterministic caller-supplied `dag_run_id` strings without Airflow 3.0 `/api/v2` breaking JWT/schema changes, and matches the host CPython `3.11` runtime.

---

## 2. Configuration & Credential Hygiene
Configured explicitly via `AirflowTriggerConfig` or environment variables:
- `DEAI05_AIRFLOW_URL` (e.g., `http://127.0.0.1:8081`)
- `DEAI05_AIRFLOW_USER`, `DEAI05_AIRFLOW_PASSWORD` (marked `repr=False`; embedded URL credentials rejected; error messages redact sensitive fields)
- `DEAI05_AIRFLOW_DAG_ID` or JSON `DEAI05_AIRFLOW_DAG_MAP` (`{"movie_analytics": "deai05_movie_analytics_demo"}`)
- `DEAI05_AIRFLOW_TIMEOUT_SECONDS` (bounded finite positive float, default `10.0s`)

The default `pipeline_trigger.py` simulated adapter stays untouched for zero-infrastructure prototype tests; `Orchestrator(..., pipeline_trigger=adapter)` opts cleanly into live Airflow dispatch.

---

## 3. Idempotent `dag_run_id` Mapping, Reconciliation & Recovery Lifecycle
1. PostgreSQL (or JSON/in-memory storage) commits accepted dataset state + `LogicalRun(status='PENDING', run_id=...)` atomically, **then releases all DB locks**.
2. `AirflowTriggerAdapter` checks `GET /api/v1/dags/{dag_id}` (rejecting `404` and `is_paused=true` explicitly) and calls `POST /api/v1/dags/{dag_id}/dagRuns` with `"dag_run_id": run_id` and `conf = {"pipeline_name", "logical_run_id", "dataset_versions", "partition_key", "trigger_key"}`.
3. **Never blindly accept HTTP 409:** On HTTP `409 Conflict`, HTTP `5xx`, or request timeout, the adapter calls `GET /api/v1/dags/{dag_id}/dagRuns/{run_id}` and confirms `dag_id`, `dag_run_id`, `pipeline_name`, `logical_run_id`, `dataset_versions`, `partition_key`, and `trigger_key`. Matching metadata reconciles cleanly (`AIRFLOW_DAG_RUN_RECONCILED`); any mismatch raises `AirflowMetadataConflictError`.
4. If acceptance cannot be confirmed (auth `401`/`403`, missing/paused DAG, network failure, unverified timeout, metadata conflict), `Orchestrator` leaves `LogicalRun` as `PENDING` with its stable `run_id` for recovery retries.
5. **Acceptance vs. Execution Guarantee:** Confirming a `200`/`201` or reconciled `409` transitions `LogicalRun` from `PENDING` to `TRIGGERED`, proving **Airflow DAG-run creation/acceptance**—NOT downstream task completion (`running -> success/failed`) or exactly-once external side effects inside downstream operators.

---

## 4. Reproducible Docker Stack & Measured Resource Envelope ([docker-compose.yml](../docker/airflow/docker-compose.yml))
- **Services & Isolation:**
  - `airflow-postgres` (`postgres:16-alpine`, private bridge network only) holds **only** Apache Airflow's metadata DB, kept strictly isolated from DEAI-05's transactional orchestration PostgreSQL DB (`deai05-pg-test` on `127.0.0.1:5433`).
  - `airflow-init` runs one-shot DB migration + demo user bootstrap (`airflow`/`airflow`).
  - `airflow-webserver` binds strictly to `127.0.0.1:8081:8080` (configurable via `AIRFLOW_PORT`).
  - `airflow-scheduler` executes DAGs with `LocalExecutor` (`parallelism=4`) and loads [deai05_demo_dag.py](../docker/airflow/dags/deai05_demo_dag.py).
- **Measured Docker Footprint (`docker stats --no-stream` against 7.58 GiB Docker RAM limit):**
  - `airflow-airflow-webserver-1`: `902.8 MiB` (`0.19%` CPU)
  - `airflow-airflow-scheduler-1`: `354.8 MiB` (`4.17%` CPU)
  - `airflow-airflow-postgres-1`: `56.62 MiB` (`9.31%` CPU)
  - Combined Airflow Compose stack RAM: `~1.31 GiB` (alongside `deai05-pg-test`: `34.94 MiB`); Docker `Images` total across workspace host cache: `10.95 GB`, `Local Volumes`: `312.3 MB` (`deai05_airflow_pgdata`, `deai05_airflow_logs`, plus existing volumes).
- **Startup:**
  ```powershell
  docker compose -f docker/airflow/docker-compose.yml up -d
  ```

---

## 5. Live Verification & Execution Evidence
- **Health & DAG Registration (`GET /api/v1/health`, `GET /api/v1/dags/deai05_movie_analytics_demo`):**
  - `metadatabase`: `"healthy"`, `scheduler`: `"healthy"`, `dag_id`: `"deai05_movie_analytics_demo"`, `is_paused`: `false`, `is_active`: `true`, `has_import_errors`: `false`.
- **Mocked HTTP Unit Suite ([test_airflow_trigger.py](../tests/test_airflow_trigger.py)):**
  - 7 unit test methods covering secret redaction, URL-credential rejection, stable `dag_run_id = run_id` dispatch, `409` matching-metadata reconciliation, `409` mismatched-metadata `AirflowMetadataConflictError`, read-back reconciliation after request timeout, auth/unknown/paused DAG failure redaction, concurrent `PENDING` startup reconciliation, and zero-breakage compatibility with legacy `pipeline_trigger=None`.
- **Live Apache Airflow + Combined PostgreSQL Suite ([test_airflow_integration.py](../tests/test_airflow_integration.py)):**
  - **Test 1:** Orchestrator dispatches live Airflow DAG run, concurrent `Barrier(2)` duplicate triggers reconcile (`AIRFLOW_DAG_RUN_RECONCILED`) leaving **1 Airflow DAG run**, mismatched payload raises `AirflowMetadataConflictError`, and scheduler executes both tasks to `"success"`.
  - **Test 2:** Simulated dispatch outage leaves `LogicalRun` `PENDING`; new `Orchestrator` instance reconciles the original `run_id` into live Airflow and confirms scheduler `"success"`.
  - **Test 3 (Combined Live PostgreSQL + Live Airflow):** Backed by real `PostgresStorage` (`PostgreSQL 16` on `127.0.0.1:5433`), simulated Airflow outage persists `PENDING` row atomically, fresh `Orchestrator` recovers and dispatches to live Airflow `2.10.5`, duplicate event replay does not trigger a second run, PostgreSQL `deai_logical_runs` contains **1 `TRIGGERED` row**, and Airflow executes both tasks to `"success"`.
- **Sample Live Run Inspection (`dag_run_id=a89dfde445d7`, `327b3e74ed63`):**
  - Both DAG runs reached `"state": "success"` with tasks `validate_trigger_payload` (`"success"`) and `materialize_execution_evidence` (`"success"`).
  - Observed task log lines:
    - `DEAI-05 validated trigger payload: {..., "dataset_versions": {"ratings": "v1", "users": "v1"}, "logical_run_id": "a89dfde445d7", "partition_key": null, "pipeline_name": "movie_analytics", ...}`
    - `[DEAI-05 AIRFLOW EXECUTED] dag_run_id=a89dfde445d7 pipeline=movie_analytics partition=None digest=1b0c8f1c131aaf7e versions={'ratings': 'v1', 'users': 'v1'}`

---

## 6. Remaining Scope Boundaries
- Downstream Airflow operators handle application-level idempotency (DEAI-05 guarantees at-least-once dispatch reconciled to one `dag_run_id` per `logical_run_id`).
- Apache Kafka ingestion consumer groups, FastAPI monitoring API, React dashboard, and generalized `ANY`/`OR`/`NOT` runtime dispatch remain outside this milestone slice.

