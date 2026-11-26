# DEAI-05 Semester VII Vertical Slice Verification Report

- **Namespace:** `vs_20261126T142851Z_f2a88b`
- **Executed (UTC):** `2026-11-26T14:28:54.413755+00:00` → `2026-11-26T14:29:27.062654+00:00`
- **PostgreSQL:** `PostgreSQL 16.16 on x86_64-pc-linux-musl, compiled by gcc (Alpine 15.2.0) 15.2.0, 64-bit` (`postgresql://<redacted>@127.0.0.1:5433/deai05_test`)
- **Apache Airflow:** `2.10.5` REST API `v1` (`http://127.0.0.1:8081`, DAG `deai05_movie_analytics_demo`)

## Architecture & Scope Boundary

- **Event Ingestion (Simulated):** Events are generated in-process via [event_simulator.py](../src/adapters/event_simulator.py) (`make_event`). **Apache Kafka is not integrated in this vertical slice** and remains an explicit remaining Semester VII / capstone evidence item.
- **Orchestration Core & Rules:** `Orchestrator` evaluates `ALL`-equivalent `condition_rule` expressions, Strong Kleene diagnostics (`evaluate_config_rule`), monotonic sequences, partition scopes, and freshness windows.
- **Transactional Persistence (Real PostgreSQL):** `PostgresStorage` persists dataset state and `PENDING`/`TRIGGERED` `LogicalRun` records atomically under `deai_pipeline_scopes ... FOR UPDATE` row locks.
- **Downstream Execution (Real Apache Airflow 2.10.5):** `AirflowTriggerAdapter` dispatches `POST /api/v1/dags/{dag_id}/dagRuns` with deterministic `dag_run_id = run_id`. `TRIGGERED` signifies verified Airflow REST acceptance (at-least-once reconciled); downstream DAG completion (`state = success` across tasks) is verified asynchronously via bounded polling.

## Reproducible Execution Command

```powershell
# Start PostgreSQL (127.0.0.1:5433) + Docker Compose Airflow stack (127.0.0.1:8081), then run in .venv:
$env:DEAI05_POSTGRES_DSN = "postgresql://<user>:<password>@127.0.0.1:5433/deai05_test"
$env:DEAI05_AIRFLOW_URL = "http://127.0.0.1:8081"
$env:DEAI05_AIRFLOW_USER = "<airflow_user>"
$env:DEAI05_AIRFLOW_PASSWORD = "<airflow_password>"
$env:DEAI05_AIRFLOW_DAG_ID = "deai05_movie_analytics_demo"
.\.venv\Scripts\python vertical_slice_demo.py
```

## Scenario Summary & Real Service Evidence

| Scenario | Condition / Mode | Outcomes Observed | Logical Run ID | Postgres Runs | Airflow DAG Run State & Tasks |
| :--- | :--- | :--- | :--- | :---: | :--- |
| A — Dependency Control | `ALL(ratings, users, watch_history)` | BLOCKED → BLOCKED → TRIGGERED | `41383ac9e988` | 1 | `success` (materialize_execution_evidence=success, validate_trigger_payload=success) |
| B — Replay & Stale Protection | `ratings AND users` | BLOCKED → TRIGGERED → DUPLICATE_EVENT → STALE_EVENT → STALE_EVENT | `c352a64ecce8` | 1 | `success` (materialize_execution_evidence=success, validate_trigger_payload=success) |
| C — Partition Isolation (`2026-11-26` vs `2026-11-25`) | `ALL(ratings, users)` | BLOCKED → BLOCKED → TRIGGERED | `7153c735db33` | 1 | `success` (materialize_execution_evidence=success, validate_trigger_payload=success) |
| D — Freshness (`60s` window) | `ratings AND users` | BLOCKED → BLOCKED → TRIGGERED | `a638cc852b49` | 1 | `success` (materialize_execution_evidence=success, validate_trigger_payload=success) |
| E — Dispatch Crash Recovery | `ALL(ratings, users)` | BLOCKED → Outage (`PENDING`) → Recovered (`TRIGGERED`) → DUPLICATE_EVENT | `fbbb806d8070` | 1 | `success` (materialize_execution_evidence=success, validate_trigger_payload=success) |

## Measured Container Resource Usage

| Container | CPU | Memory Usage / Limit |
| :--- | :---: | :--- |
| `airflow-airflow-webserver-1` | `8.08%` | `929MiB / 7.58GiB` |
| `airflow-airflow-scheduler-1` | `11.39%` | `360.4MiB / 7.58GiB` |
| `airflow-airflow-postgres-1` | `13.77%` | `58.33MiB / 7.58GiB` |
| `deai05-pg-test` | `0.00%` | `34.96MiB / 7.58GiB` |

## Remaining Limitations & Explicit Non-Claims

- **No Kafka Broker Integration:** Ingestion uses deterministic `make_event()` simulation; distributed Kafka offsets/consumer rebalancing remain unimplemented.
- **No Production Exactly-Once Downstream Tasks:** Airflow DAG dispatch is at-least-once reconciled per `dag_run_id`; downstream operators must remain idempotent.
- **Semester VII Scope Boundaries:** Generalized `ANY`/`AT_LEAST`/`OR`/`NOT` runtime dispatch, cross-partition joins, FastAPI monitoring API, React UI, and non-code O1 artifacts remain pending.

Machine-readable telemetry: [vs_20261126T142851Z_f2a88b evidence JSON](vertical_slice_evidence.json)
