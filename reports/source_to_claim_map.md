# DEAI-05 Source-to-Claim Mapping and Upstream Reproduction Report

- **Document Status:** Engineering Verification Record (Task 13)
- **Access / Verification Date:** `2026-11-26` (UTC)
- **Repository Branch / Base:** `feature/vertical-slice` (`953e7ed`)
- **Automated Verification Evidence:** [tests/test_source_reproduction.py](../tests/test_source_reproduction.py)

---

## 1. Purpose and Epistemic Separation Rules

The KL University DEAI-05 Semester VII specification requires explicit traceability from primary upstream sources to problem-statement claims, together with reproduction evidence distinguishing historical behavior from currently pinned runtime behavior. This document strictly separates:

1. **Historical Documentation & Issue Records (`Apache Airflow 2.4 – 2.8`):** Primary GitHub issue, pull request, and release records verified via REST/web retrieval on `2026-11-26`.
2. **Pinned Local Live Runtime Behavior (`Apache Airflow 2.10.5`):** Read-only checks executed directly inside the running `airflow-airflow-webserver-1` Docker container on `2026-11-26`.
3. **Offline DEAI-05 Engine & Grammar Comparison:** Deterministic comparison executed locally against `src/engine/rule_parser.py`, `src/engine/evaluator.py`, and `src/engine/orchestrator.py`.

---

## 2. Primary Source Registry (Retrieved 2026-11-26)

| Source ID | Title / Artifacts | Exact URL | Retrieved Metadata & Facts |
|---|---|---|---|
| **SRC-01** | Apache Airflow GitHub Issue `#34534` — *"Datasets - trigger DAG run when any dataset is updated"* | https://github.com/apache/airflow/issues/34534 | Opened: `2023-09-21T21:45:16Z`; Closed: `2024-07-25T21:08:18Z`; State: `closed`; Reporter: `westonplatter`; Labels: `area:scheduler`, `kind:feature`, `area:data-aware-scheduling`. Issue quoted Airflow `2.4` official docs ("Scheduling on multiple datasets": waiting for **ALL** datasets before triggering was the only option in Airflow `2.4`) and requested `ANY` dataset triggering. |
| **SRC-02** | Apache Airflow GitHub PR `#37101` — *"Introducing Logical Operators for dataset conditional logic"* (AIP-60) | https://github.com/apache/airflow/pull/37101 | Opened: `2024-01-30T16:35:10Z`; Merged/Closed: `2024-02-26T08:13:02Z`; Milestone: `Airflow 2.9.0` (released April 8, 2024). Introduced `&` (`DatasetAll`) and `|` (`DatasetAny`) dataset conditional expressions. |
| **SRC-03** | Local Docker Apache Airflow Runtime (`airflow-airflow-webserver-1`, `docker/airflow/docker-compose.yml`) | `http://127.0.0.1:8081` (local service) | Inspected version: `2.10.5`. Module `airflow.datasets` exports `Dataset`, `DatasetAll`, `DatasetAny`, `DatasetAlias`, `DatasetAliasEvent`, `BaseDataset`, `expand_alias_to_datasets`. Read-only container evaluation confirmed `DatasetAll` (`a & b`), `DatasetAny` (`a | b`), and `(a | b) & c` nested composition work in `2.10.5`. |
| **SRC-04** | DEAI-05 Official University Specification (25 November 2026) | Workspace / University Charter (external PDF specification) | Defines CP1 Objectives O1–O2, KPI-1..KPI-6, negative tests `NT-1..NT-5`, Gate 1 & Gate 2 checks, and mandatory pre-O2 KPI-5 rubric freeze requirement. |

---

## 3. Source-to-Claim Mapping Matrix

| Claim ID | Project Claim (in Problem Statement / Charter / Architecture) | Authoritative Source(s) | Exact Historical Scope vs. Pinned `2.10.5` Reality | Remaining Distinct DEAI-05 Engineering Value |
|---|---|---|---|---|
| **CLM-01** | Native Apache Airflow dataset-aware scheduling (`2.4–2.8`) supported only conjunctive **ALL** triggers across multiple datasets, motivating `ANY` / Boolean dataset dependencies. | **SRC-01** (`#34534`), **SRC-02** (`#37101`) | **HISTORICAL (`2.4–2.8`, accurate as historical gap):** Closed by PR `#37101` in **Airflow `2.9.0`** (Apr 2024). Pinned **`2.10.5`** natively supports `DatasetAll` (`&`) and `DatasetAny` (`|`). | Historical motivation applies to `2.4–2.8`; project documentation must NOT claim modern Airflow `2.9+`/`2.10.5` lacks basic `ANY` (`|`) operators. |
| **CLM-02** | Native Apache Airflow (`2.10.5`) does not provide **quorum (`AT_LEAST(k, ...)`), Kleene three-valued (`UNKNOWN` vs `FALSE`), freshness TTL, partition-isolated sequence monotonicity, or pre-trigger transactional DB `PENDING` intents**. | **SRC-03** (`airflow 2.10.5` inspection), `src/engine/evaluator.py`, `src/engine/freshness.py`, `src/adapters/postgres_storage.py` | **CURRENT (`2.10.5`, observed):** `airflow.datasets` exposes binary `DatasetAll`/`DatasetAny` Boolean flags (`evaluate(statuses)` returning `bool`), with no native `AT_LEAST(k, ...)`, no `UNKNOWN`-vs-`FALSE` failure propagation, no event-time freshness expiration checks, and no `accepted_sequence` staleness guard. | DEAI-05 retains concrete systems value beyond Airflow `2.10.5` AIP-60 in O1 semantics (`AT_LEAST`, $K_3$, freshness, same-partition state, sequence monotonicity) and transactional `PENDING` dispatch. *(Note: `Orchestrator` runtime currently enforces `ALL`-equivalent rules while `AT_LEAST`/`ANY`/`NOT` dispatch remains guarded for CP2.)* |
| **CLM-03** | Polling-based Airflow sensors (`FileSensor`, `ExternalTaskSensor`, fixed-interval cron DAGs) trade latency `[0, Delta_t)` against repeated idle evaluation checks. | **SRC-04**, `reports/o2_tradeoff_report.md`, `src/baselines/polling_baseline.py` | **EMPIRICALLY REPRODUCED IN LOCAL HARNESS (`N=30`):** Event-driven `0.00s` simulated latency and `120` evals vs `5s` polling `p50=2.65s` and `361` evals (`66.8%` fewer evals in event-driven mode). | Demonstrates reactive evaluation reduction in simulated O2 harness; live Kafka broker end-to-end latency vs live sensor pool saturation remains deferred to CP2. |
| **CLM-04** | Decoupled PostgreSQL `FOR UPDATE` run registration + deterministic Airflow `dag_run_id = run_id` prevents duplicate runs under concurrent/retry/crash delivery. | `src/adapters/postgres_storage.py`, `src/adapters/airflow_trigger.py`, `tests/test_airflow_integration.py` | **LIVE VERIFIED (`PostgreSQL 16.16` + `Airflow 2.10.5`):** Concurrent transaction uniqueness, `409 Conflict` payload-verified reconciliation, and crash recovery of `PENDING` runs verified live. | Complements Airflow scheduling when heterogeneous non-Airflow producers emit out-of-order or replayed dataset metadata. |

---

## 4. Upstream Reproduction Evidence (`Airflow 2.10.5` vs DEAI-05 vs Historical `2.4–2.8`)

### 4.1 Live Verified Checks on Pinned `Apache Airflow 2.10.5`

Executed directly inside `airflow-airflow-webserver-1` on `2026-11-26` (automated test target: `tests/test_source_reproduction.py::TestLiveAirflow2105DatasetExpressions`, enabled when container `airflow-airflow-webserver-1` is running and `DEAI05_AIRFLOW_URL` is configured):

1. Expression `Dataset("deai05://ratings") & Dataset("deai05://users")`:
   - Class: `DatasetAll`
   - `{ratings: True, users: False}` -> `evaluate(...) == False`
   - `{ratings: True, users: True}` -> `evaluate(...) == True`
2. Expression `Dataset("deai05://ratings") | Dataset("deai05://users")`:
   - Class: `DatasetAny`
   - `{ratings: True, users: False}` -> `evaluate(...) == True`
   - `{ratings: True, users: True}` -> `evaluate(...) == True`
3. Nested expression `(Dataset("deai05://ratings") | Dataset("deai05://users")) & Dataset("deai05://watch_history")`:
   - Outer class `DatasetAll` wrapping inner `DatasetAny` and `Dataset`.
4. Module inspection (`dir(airflow.datasets)`):
   - Exposes `Dataset`, `DatasetAll`, `DatasetAny`, `DatasetAlias`, `DatasetAliasEvent`, `BaseDataset`, `expand_alias_to_datasets`.
   - No built-in quorum (`AT_LEAST`), Kleene `UNKNOWN`/`FALSE` distinction, or per-partition event sequence rejection constructs exist in `airflow.datasets`.

### 4.2 Local DEAI-05 Reproduction Evidence (Offline Suite)

Executed via `tests/test_source_reproduction.py::TestDEAI05RuleSemanticsContrast`:

- **Condition A (`ALL(ratings, users)`):** With `{ratings: READY}`, returns `TruthValue.UNKNOWN` and blocks missing `users`.
- **Condition B (`ANY(ratings, users)`):** Standalone `evaluate_config_rule()` returns `TruthValue.TRUE` (`satisfied=True`) on `{ratings: READY}` alone, while `Orchestrator` raises `UnsupportedConditionError` until generalized runtime dispatch is unlocked in CP2.
- **Condition C (`AT_LEAST(2, ratings, users, watch_history)`):** Returns `UNKNOWN` with 1 dataset ready and `TRUE` when 2 of 3 are ready — demonstrating quorum semantics absent from Airflow `2.10.5` `DatasetAll`/`DatasetAny`.

### 4.3 Historical `Apache Airflow 2.4–2.8` Reproduction Protocol (Manual / Non-Destructive)

The currently running Compose stack (`docker/airflow/docker-compose.yml`, Airflow `2.10.5`) was **not** downgraded in place so live integration tests and run history remain intact. If an external reviewer wishes to reproduce the pre-PR-`#37101` (`2.4–2.8`) `ALL`-only limitation in an isolated ephemeral environment:

```powershell
# Optional ephemeral reproduction (do NOT run against active port 8081 / 5432-5433 containers):
docker run --rm apache/airflow:2.7.3-python3.11 python -c "
import airflow.datasets as ds
a, b = ds.Dataset('s3://b/a'), ds.Dataset('s3://b/b')
print('version:', __import__('airflow').__version__)
print('has_DatasetAny:', hasattr(ds, 'DatasetAny'))
try:
    print(a | b)
except TypeError as exc:
    print('TypeError (pre-2.9 binary | unsupported):', exc)
"
```

Expected historical outcome (`Airflow < 2.9.0`): `has_DatasetAny: False` and `TypeError` on `a | b` because `DatasetAny` and bitwise `__or__`/`__and__` landed in Airflow `2.9.0` (PR `#37101`).

