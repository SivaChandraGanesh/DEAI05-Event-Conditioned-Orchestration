# DEAI-05 Objective O2: Benchmark Measurement & Trade-off Report

- **Generated:** `2026-11-26T15:15:57.602618+00:00`
- **Pipeline:** `movie_analytics`
- **Required Datasets:** `ratings, users, watch_history`
- **Trials per Condition:** `30` (Warmup: `5`, Base Seed: `42`)
- **Storage Modes Evaluated:** `disk, memory`

---

## 1. Executive Summary & Trade-off Analysis

This benchmark provides empirical, quantitative evaluation comparing the **Event-Conditioned Orchestrator** against the **Periodic Polling Reference Baseline** across five swept polling intervals ($5\text{s}, 15\text{s}, 30\text{s}, 60\text{s}, 300\text{s}$) under identical deterministic event traces. Evaluations are conducted across both **durable atomic disk persistence** (`JsonFileStorage` via `tempfile` + `os.fsync` + `os.replace`) and **ephemeral zero-I/O memory storage** (`InMemoryStorage`).

### Key Findings:
- **Correctness (KPI-1):** Both event-driven and polling baselines achieved **100.0% semantic correctness** against the independent workload oracle ([src/baselines/oracle.py](../src/baselines/oracle.py)), with exact trigger-key parity and zero missing/unexpected runs.
- **Duplicate Suppression (KPI-2):** Both approaches achieved `0.0%` duplicate-run rate (`0` duplicate runs and `0` unexpected runs across `30` trials with `30` duplicate events injected).
- **Detection Latency (KPI-3):**
  - **Event-Driven:** Exhibits **0.00s simulated latency** ($p50=0.00\text{s}, p95=0.00\text{s}, p99=0.00\text{s}$), triggering instantaneously when the final dependency is satisfied.
  - **Polling:** Suffers simulated latency bounded by $[0, \Delta t)$, scaling linearly with the polling interval.
- **Computational Efficiency & Idle Waste:**
  - Event-driven required exactly **120 condition evaluations** (only when events arrived).
  - In contrast, 5s polling executed **361 evaluations** across 361 poll ticks: event-driven performed **66.8% fewer evaluations** (`1 - 120/361`), while 5s polling performed **200.8% more evaluations** (`361/120 - 1`).
- **Measured Storage Parity & Interval Batching:**
  - In disk mode (`JsonFileStorage`), event-driven averaged `4.00` state writes and `2.00` run writes per trial (`1315` bytes combined JSON state + run registry).
  - Larger polling intervals batch multiple arrivals arriving before the same tick into fewer `save_state` calls (measured below rather than assumed constant).
  - In memory mode (`InMemoryStorage`), both approaches execute with `0` disk I/O.

---

## 2. KPI Summary Table (Disk Mode: Full Storage Parity)

| Approach / Condition | Correctness (KPI-1) | Duplicate Rate (KPI-2) | Sim. Latency p50 (KPI-3) | Proc. Latency p50 (KPI-3b) | Proc. Latency p95 (KPI-3b) | Blocked Diag p50 (KPI-4) |
|---|:---:|:---:|:---:|:---:|:---:|:---:|
| **Event-Driven** | `100.0%` | `0.0%` (`0/30`) | `0.00s` | `13.710 ms` | `16.868 ms` | `6.381 ms` |
| **Polling (5s)** | `100.0%` | `0.0%` (`0/30`) | `2.65s` | `14.535 ms` | `19.899 ms` | `6.449 ms` |
| **Polling (15s)** | `100.0%` | `0.0%` (`0/30`) | `7.86s` | `13.604 ms` | `20.370 ms` | `6.075 ms` |
| **Polling (30s)** | `100.0%` | `0.0%` (`0/30`) | `10.52s` | `14.012 ms` | `19.119 ms` | `6.145 ms` |
| **Polling (60s)** | `100.0%` | `0.0%` (`0/30`) | `19.22s` | `14.131 ms` | `16.774 ms` | `6.337 ms` |
| **Polling (300s)** | `100.0%` | `0.0%` (`0/30`) | `249.36s` | `13.700 ms` | `15.976 ms` | `6.327 ms` |

### 2b. KPI Summary Table (Memory Mode: Zero-I/O Algorithmic Latency)

| Approach / Condition | Correctness (KPI-1) | Duplicate Rate (KPI-2) | Sim. Latency p50 (KPI-3) | Proc. Latency p50 (KPI-3b) | Proc. Latency p95 (KPI-3b) | Blocked Diag p50 (KPI-4) |
|---|:---:|:---:|:---:|:---:|:---:|:---:|
| **Event-Driven (Memory)** | `100.0%` | `0.0%` | `0.00s` | `0.558 ms` | `0.746 ms` | `0.285 ms` |
| **Polling (5s, Memory)** | `100.0%` | `0.0%` | `2.65s` | `0.478 ms` | `0.652 ms` | `0.153 ms` |
| **Polling (15s, Memory)** | `100.0%` | `0.0%` | `7.86s` | `0.504 ms` | `0.589 ms` | `0.161 ms` |
| **Polling (30s, Memory)** | `100.0%` | `0.0%` | `10.52s` | `0.477 ms` | `0.576 ms` | `0.153 ms` |
| **Polling (60s, Memory)** | `100.0%` | `0.0%` | `19.22s` | `0.483 ms` | `0.540 ms` | `0.149 ms` |
| **Polling (300s, Memory)** | `100.0%` | `0.0%` | `249.36s` | `0.498 ms` | `0.590 ms` | `0.149 ms` |

---

## 3. KPI-2: Duplicate-Run Rate & Compliance Evaluation

- **Target / Pass Rule:** Demonstrate $\ge 5\%$ relative improvement, or non-inferiority within tolerance with a $\ge 20\%$ gain on the paired resource/performance KPI.
- **Explicit Numerator:** Count of duplicate pipeline runs created beyond the initial run ($0$); unexpected runs matching no oracle trigger key are tracked separately (`unexpected_runs`).
- **Denominators Evaluated:**
  1. **Total Runs Created:** `30` runs $\rightarrow$ Rate = `0.00%`
  2. **Duplicate Events Ingested:** `30` duplicate events $\rightarrow$ Rate = `0.00%`
  3. **Total Events Processed:** `120` total events $\rightarrow$ Rate = `0.00%`
- **Compliance Verdict:** `PASS_WITH_EXPLICIT_LIMITATIONS`
- **Methodological Rationale:** Both baseline polling and event-driven achieve a 0.0% duplicate-run rate on identical workloads (0 duplicate runs across 30 trials with 30 duplicate events injected). Non-inferiority is verified with >20% reduction in simulated scheduling latency.

---

## 4. KPI-3: Detailed Latency Distribution (Simulated vs Wall-Clock)

The measurement separates **simulated event-to-run latency** (system responsiveness to dependency readiness) from **actual wall-clock processing time** (runtime computation overhead).

### Simulated Event-to-Run Latency (seconds):
| Approach | Mean (s) | Std Dev (s) | Min (s) | Max (s) | p50 (s) | p95 (s) | p99 (s) |
|---|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| **Event-Driven** | `0.00` | `0.00` | `0.00` | `0.00` | `0.00` | `0.00` | `0.00` |
| **Polling (5s)** | `2.60` | `1.36` | `0.13` | `4.60` | `2.65` | `4.28` | `4.52` |
| **Polling (15s)** | `7.60` | `4.40` | `0.42` | `14.60` | `7.86` | `14.28` | `14.52` |
| **Polling (30s)** | `13.10` | `9.70` | `0.42` | `29.60` | `10.52` | `29.21` | `29.49` |
| **Polling (60s)** | `23.10` | `18.95` | `0.42` | `59.60` | `19.22` | `57.50` | `59.49` |
| **Polling (300s)** | `253.10` | `14.03` | `232.02` | `280.90` | `249.36` | `276.83` | `280.35` |

### Wall-Clock Processing Duration per Trial (milliseconds):
| Approach | Mean (ms) | Min (ms) | Max (ms) | p50 (ms) | p95 (ms) | p99 (ms) |
|---|:---:|:---:|:---:|:---:|:---:|:---:|
| **Event-Driven** | `35.972` | `31.628` | `52.908` | `35.140` | `43.136` | `51.055` |
| **Polling (5s)** | `30.533` | `26.006` | `46.446` | `28.815` | `40.666` | `44.946` |
| **Polling (15s)** | `26.195` | `18.756` | `39.852` | `25.864` | `36.486` | `39.538` |
| **Polling (30s)** | `21.108` | `13.230` | `37.151` | `20.459` | `28.221` | `34.730` |
| **Polling (60s)** | `15.824` | `13.141` | `20.802` | `14.934` | `20.542` | `20.747` |
| **Polling (300s)** | `14.423` | `12.943` | `18.937` | `13.974` | `16.289` | `18.208` |

---

## 4b. KPI-3b: Measured Processing Latency (Event-to-Trigger Execution Duration)

> [!IMPORTANT]
> **Latency Metric Disambiguation:**
> - **KPI-3 (Simulated Latency):** Logical wait time from final dependency arrival until detection ($t_{\text{detect}} - t_{\text{ready}}$). Bounded by $[0, \Delta t)$ for periodic polling; $0.0\text{s}$ for event-driven.
> - **KPI-3b (Processing Latency):** Monotonic wall-clock/CPU execution duration in milliseconds ($t_{\text{trigger}} - t_{\text{start}}$) measured via `time.perf_counter()`. Isolates internal orchestrator state persistence, condition evaluation, and `PENDING` run creation immediately before external adapter invocation.
> - **Full-Trial Wall-Clock Runtime:** Entire trial duration across all batch events and harness assertions.

### Exact Measurement Boundaries & Operational Non-Identity:
- **Event-Driven:** Start on entry to `Orchestrator.process()`, end immediately before first invocation of `trigger_pipeline()` in `_create_and_trigger_run()`.
- **Polling:** Start on entry to `PollingBaseline.poll()` tick, end upon condition satisfaction and `TriggerRecord` creation.
- **Exclusions:** Stale events, duplicate events, and crash-recovery reconciliations (`reconcile_pending_runs()`) are explicitly excluded from the normal trigger latency sample population.
- **Operational Asymmetry Note:** The event-driven and polling processing intervals are **not operationally identical**. In disk mode, event-driven orchestration persists incoming dataset state, atomically persists a `PENDING` run before calling the trigger adapter (`2` atomic file replacements on the triggering arrival when counting initial + update transitions cleanly in `run_writes`), whereas `PollingBaseline.poll()` persists its changed state (if any) plus a single `TRIGGERED` run write at the poll tick before stopping `perf_counter()`. Direct speed comparisons must account for this architectural asymmetry; the core advantage of event-driven orchestration is the **elimination of simulated scheduling lag (KPI-3)**, saving seconds to minutes of wait time rather than microsecond CPU time.

### Measured Processing Latency Distribution (milliseconds, Disk Mode):
| Approach | Storage Mode | Sample Count | Mean (ms) | Min (ms) | Max (ms) | p50 (ms) | p95 (ms) | p99 (ms) |
|---|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| **Event-Driven** | `disk` | `30` | `14.004` | `12.037` | `20.380` | `13.710` | `16.868` | `19.615` |
| **Polling (5s)** | `disk` | `30` | `15.576` | `13.015` | `28.252` | `14.535` | `19.899` | `26.221` |
| **Polling (15s)** | `disk` | `30` | `14.561` | `12.799` | `21.175` | `13.604` | `20.370` | `20.982` |
| **Polling (30s)** | `disk` | `30` | `14.722` | `12.773` | `24.901` | `14.012` | `19.119` | `23.406` |
| **Polling (60s)** | `disk` | `30` | `14.445` | `12.894` | `18.099` | `14.131` | `16.774` | `17.925` |
| **Polling (300s)** | `disk` | `30` | `14.133` | `12.633` | `18.614` | `13.700` | `15.976` | `17.888` |

### Measured Processing Latency Distribution (milliseconds, Memory Mode):
| Approach | Storage Mode | Sample Count | Mean (ms) | Min (ms) | Max (ms) | p50 (ms) | p95 (ms) | p99 (ms) |
|---|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| **Event-Driven** | `memory` | `30` | `0.585` | `0.499` | `0.825` | `0.558` | `0.746` | `0.804` |
| **Polling (5s)** | `memory` | `30` | `0.504` | `0.437` | `0.730` | `0.478` | `0.652` | `0.713` |
| **Polling (15s)** | `memory` | `30` | `0.507` | `0.437` | `0.712` | `0.504` | `0.589` | `0.678` |
| **Polling (30s)** | `memory` | `30` | `0.496` | `0.443` | `0.844` | `0.477` | `0.576` | `0.767` |
| **Polling (60s)** | `memory` | `30` | `0.491` | `0.442` | `0.625` | `0.483` | `0.540` | `0.600` |
| **Polling (300s)** | `memory` | `30` | `0.511` | `0.460` | `0.726` | `0.498` | `0.590` | `0.696` |

---

## 5. KPI-4: Blocked-Diagnosis Time

- **Measurement Method:** Monotonic perf_counter measuring elapsed wall-clock duration to process an incomplete dataset arrival and produce a BLOCKED PipelineDecision with missing datasets, verified against independent oracle.
- **Sample Size:** 30 measured diagnostic evaluations.

| Approach | Mean (ms) | Min (ms) | Max (ms) | p50 (ms) | p95 (ms) | p99 (ms) |
|---|:---:|:---:|:---:|:---:|:---:|:---:|
| **Event-Driven** | `6.593` | `5.532` | `11.343` | `6.381` | `7.656` | `10.321` |
| **Polling (5s)** | `6.842` | `5.571` | `9.499` | `6.449` | `9.084` | `9.498` |
| **Polling (15s)** | `6.302` | `5.350` | `8.984` | `6.075` | `8.507` | `8.937` |
| **Polling (30s)** | `6.443` | `5.558` | `8.553` | `6.145` | `8.012` | `8.471` |
| **Polling (60s)** | `6.673` | `5.541` | `9.729` | `6.337` | `8.976` | `9.546` |
| **Polling (300s)** | `6.519` | `5.489` | `8.552` | `6.327` | `8.064` | `8.412` |

---

## 6. Resource Profile & Precision Notes

> [!NOTE]
> **Timer Resolution & Quantum Note:**
> perf_counter uses QueryPerformanceCounter (~100ns resolution) providing monotonic sub-microsecond precision. process_time uses GetProcessTimes; on Windows, thread times are updated at kernel scheduling tick intervals (typically ~15.625 ms). Sub-quantum execution durations will register as 0.0s; this reflects timer quantum granularity, not zero resource consumption.

| Approach | Wall Time (ms) | Process CPU (ms) | Peak Memory (KB) | Total Poll Ticks | Condition Evals |
|---|:---:|:---:|:---:|:---:|:---:|
| **Event-Driven** | `2044.08` | `1796.88` | `109.3` | `0` | `120` |
| **Polling (5s)** | `1902.94` | `1656.25` | `92.4` | `361` | `361` |
| **Polling (15s)** | `1697.75` | `1359.38` | `92.5` | `149` | `149` |
| **Polling (30s)** | `1560.39` | `1359.38` | `91.6` | `97` | `97` |
| **Polling (60s)** | `1414.74` | `1250.00` | `90.6` | `70` | `70` |
| **Polling (300s)** | `1364.00` | `1187.50` | `95.6` | `60` | `60` |

### Measured Storage I/O Operations & State Size (Per-Trial Averages)

| Approach | Mode | State Reads | State Writes | Run Reads | Run Writes | Total Writes | State Bytes | Runs Bytes | Combined Bytes |
|---|---|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| **Event-Driven** | `disk` | `0.00` | `4.00` | `1.00` | `2.00` | `6.00` | `815` | `500` | `1315` |
| **Polling (5s)** | `disk` | `0.00` | `4.00` | `2.00` | `1.00` | `5.00` | `815` | `500` | `1315` |
| **Polling (15s)** | `disk` | `0.00` | `3.77` | `2.00` | `1.00` | `4.77` | `815` | `500` | `1315` |
| **Polling (30s)** | `disk` | `0.00` | `2.97` | `2.00` | `1.00` | `3.97` | `815` | `500` | `1315` |
| **Polling (60s)** | `disk` | `0.00` | `2.17` | `2.00` | `1.00` | `3.17` | `815` | `500` | `1315` |
| **Polling (300s)** | `disk` | `0.00` | `2.00` | `2.00` | `1.00` | `3.00` | `815` | `500` | `1315` |
| **Event-Driven** | `memory` | `1.00` | `4.00` | `1.00` | `2.00` | `6.00` | `736` | `433` | `1169` |
| **Polling (5s)** | `memory` | `1.00` | `4.00` | `2.00` | `1.00` | `5.00` | `736` | `433` | `1169` |
| **Polling (15s)** | `memory` | `1.00` | `3.77` | `2.00` | `1.00` | `4.77` | `736` | `433` | `1169` |
| **Polling (30s)** | `memory` | `1.00` | `2.97` | `2.00` | `1.00` | `3.97` | `736` | `433` | `1169` |
| **Polling (60s)** | `memory` | `1.00` | `2.17` | `2.00` | `1.00` | `3.17` | `736` | `433` | `1169` |
| **Polling (300s)** | `memory` | `1.00` | `2.00` | `2.00` | `1.00` | `3.00` | `736` | `433` | `1169` |

---

## 7. Execution Environment & Limitations

### Test Environment (Runtime Inspected):
- **CPU Model:** `13th Gen Intel(R) Core(TM) i7-1360P` (2611 MHz nominal)
- **Logical CPUs:** `16`
- **Physical RAM:** `15.65 GB` (Total) / `2.44 GB` (Available)
- **OS:** `Windows 10 (Build 10.0.26300)`
- **Python Version:** `3.11.9` (CPython)
- **Timer Implementation:** `QueryPerformanceCounter()` (100.0 ns resolution)

### Limitations & Methodological Guardrails:
- In-process simulation: Network transmission, Kafka consumer rebalance, and Airflow DAG scheduling delays are not included.
- Heap memory tracking: tracemalloc measures Python object allocations; OS-level page faults and shared library footprints are excluded.
- Process CPU timer resolution: On Windows, time.process_time() updates at kernel scheduling ticks (~15.625 ms); sub-quantum CPU usage reads as 0.000s. High-resolution wall-clock duration (QueryPerformanceCounter at 100ns) should be used for sub-millisecond execution time comparison.
- Single-threaded execution: Concurrency contention and multi-process file locking will be benchmarked under O5.
- Synthetic arrival distribution: Workloads use deterministic pseudorandom arrival times rather than live production traces.
- Storage comparison: Evaluates both durable atomic disk persistence (JsonFileStorage) and zero-I/O in-memory storage (InMemoryStorage). Disk mode models crash-resilient storage parity; memory mode isolates core evaluation and scheduling latency.
- Crash-restart recovery: Durable crash recovery is supported only in disk mode (JsonFileStorage). In memory mode, volatile memory is destroyed on process crash; crash-restart is marked NOT MEASURED.

---

## 8. Hard-Case Benchmark Scenarios & Independent Oracle Verification

The framework was evaluated across 6 deterministic event-delivery and recovery scenarios, verified against an independent oracle (`src/baselines/oracle.py`):

| Scenario | Expected Runs | ED Runs (Miss/Unexp) | ED KPI-1 | ED KPI-2 (Per Run) | ED Dup/Stale Events | ED KPI-2 (Per Dup Event) | Polling (5s) Runs (Miss/Unexp) | Polling (5s) KPI-1 | Polling (30s) KPI-1 | Oracle Match | Notes |
|---|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|---|
| `in_order` | `30` | `30` (`0/0`) | `100.0%` | `0.0%` | `30/0` | `0.0%` | `30` (`0/0`) | `100.0%` | `100.0%` | Yes | Standard sequential delivery; all datasets arrive once in natural order. |
| `duplicate` | `30` | `30` (`0/0`) | `100.0%` | `0.0%` | `30/0` | `0.0%` | `30` (`0/0`) | `100.0%` | `100.0%` | Yes | Duplicate delivery of already-ready dataset; deduplication verified. |
| `out_of_order` | `30` | `30` (`0/0`) | `100.0%` | `0.0%` | `30/0` | `0.0%` | `30` (`0/0`) | `100.0%` | `100.0%` | Yes | Non-sequential arrival order; trigger fires only when all dependencies ready. |
| `late_older_version` | `30` | `30` (`0/0`) | `100.0%` | `0.0%` | `0/30` | `N/A (0 denominator)` | `30` (`0/0`) | `100.0%` | `100.0%` | Yes | Older version arrives after newer accepted; stale version rejected (0 duplicate events -> per-dup denominator is N/A). |
| `replay_after_trigger` | `30` | `30` (`0/0`) | `100.0%` | `0.0%` | `90/0` | `0.0%` | `30` (`0/0`) | `100.0%` | `100.0%` | Yes | Workload replayed after successful trigger; replay protection verified. |
| `crash_restart` | `30` | `30` (`0/0`) | `100.0%` | `0.0%` | `30/0` | `0.0%` | `30` (`0/0`) | `100.0%` | `100.0%` | Yes | Mid-workload process crash; state and runs recovered from disk via JsonFileStorage. |

### 8b. Six-Scenario Resource, Evaluation & Latency Detail (Disk Mode)

| Scenario | ED Evals | Poll(5s) Evals / Ticks | ED Sim p50 (s) | Poll(5s) Sim p50 (s) | ED KPI-3b p50 (ms) | Poll(5s) KPI-3b p50 (ms) | ED Writes / Trial | Poll(5s) Writes / Trial |
|---|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| `in_order` | `120` | `361 / 361` | `0.000` | `2.654` | `10.975 ms` | `11.605 ms` | `6.00` | `5.00` |
| `duplicate` | `120` | `361 / 361` | `0.000` | `2.654` | `10.433 ms` | `10.535 ms` | `6.00` | `5.00` |
| `out_of_order` | `120` | `367 / 367` | `0.000` | `1.908` | `9.922 ms` | `10.552 ms` | `6.00` | `5.00` |
| `late_older_version` | `120` | `361 / 361` | `0.000` | `2.654` | `9.939 ms` | `11.246 ms` | `6.00` | `5.00` |
| `replay_after_trigger` | `180` | `373 / 373` | `0.000` | `2.654` | `10.473 ms` | `11.230 ms` | `6.00` | `5.00` |
| `crash_restart` | `120` | `348 / 348` | `0.000` | `2.654` | `10.441 ms` | `10.915 ms` | `6.00` | `5.00` |

> [!NOTE]
> `*` **Polling Baseline Crash-Restart Limitation:** The reference `PollingBaseline` operates purely in memory with no persistent state storage when `storage=None`. In memory mode or unbacked mode, process crash destroys all state; in disk mode (`JsonFileStorage`), both `EventDrivenBaseline` (`Orchestrator`) and `PollingBaseline` recover persisted JSON state.

> [!NOTE]
> **Memory Mode Crash-Restart Limitation:** `InMemoryStorage` is ephemeral and does not survive process termination. In memory mode, `crash_restart` is marked `NOT MEASURED` for both event-driven and polling baselines, with the reason: *'InMemoryStorage is ephemeral and does not survive process crash/restart; durable process recovery requires disk storage.'* Durable process recovery is fully evaluated and measured in `disk` mode above.

---

## 9. Reproducibility, Negative-Test Evidence & KPI-1..KPI-6 Matrix

### Reproducible Benchmark Command & Experiment Parameters
```powershell
.\.venv\Scripts\python -m src.baselines.benchmark_runner --config config/movie_analytics.json --trials 30 --warmup 5 --seed 42 --storage-mode both
```
- **Percentile Method:** Linear interpolation ($R_i = \frac{P}{100}(N - 1)$, matching `numpy.percentile(..., method='linear')`) preserving $p50 \le p95 \le p99$.
- **Independent Oracle & Negative Tests:** Verified zero-import oracle in `src/baselines/oracle.py` (`tests/test_oracle.py`) and negative/recovery failure guards cataloged in [reports/failure_log.md](failure_log.md).

### KPI-1 through KPI-6 Evidence Matrix & Charter Alignment

> [!NOTE]
> **AC-1 Synthetic Workload Boundary:** Deterministic synthetic traces (`make_event`) cover batch, staggered, duplicate, stale, out-of-order, and crash-restart fault-injection workloads locally (`N=30` warmed trials across `6` scenarios). Live Kafka broker consumer-group streaming, partition rebalance fault injection, and column/row-level schema-drift checks (`NT-5`) are **not** yet implemented and remain deferred to Semester VIII (CP2).

| KPI | Official Charter Focus | Implemented Measurement | Measured Result (Current Run) | Scope & Evidence Status | Remaining Gaps |
|---|---|---|---|---|---|
| **KPI-1** | Trigger correctness vs ground truth | Exact agreement (`verdict`, `missing_datasets`, `trigger_key`, `trigger_versions`) against independent oracle | `100.0%` (`30/30` runs; `0` missing/unexpected across all 6 scenarios; live slice `30/30` separate) | **VERIFIED** (unpartitioned `ALL`-only local simulator + oracle; live Postgres+Airflow `ALL` vertical slice separate) | Independent oracle does not yet model `ANY`/`AT_LEAST`/`OR`/`NOT`, partitions, or freshness |
| **KPI-2** | Duplicate-run suppression | Ratio of duplicate/unexpected runs to total runs, duplicate events (`30`), & total events (`120`) | `0.00%` (`0` dup / `0` unexp across `30` runs; zero-denominator rates returned as `N/A`) | **VERIFIED** (sequential O2 simulator & Task 9–11 PostgreSQL `FOR UPDATE` + Airflow `dag_run_id` tests) | Concurrent distributed Kafka partition rebalance & downstream operator idempotency outside engine |
| **KPI-3 / 3b** | Event-to-run latency (`t_detect - t_ready` & processing time) | KPI-3 simulated `s` vs KPI-3b monotonic `perf_counter()` `ms` (`p50/p95/p99`, `N=30`) | Sim `0.00s` vs Polling `2.65s..249.36s`; KPI-3b `p50=13.710 ms` (disk) vs Polling(5s) `p50=14.535 ms` (disk) | **VERIFIED** (internal O2 overhead & simulated scheduling lag separated cleanly) | Simulated ingestion (`make_event`); live Airflow execution measured separately in Section 10, NOT Kafka end-to-end |
| **KPI-4** | Blocked-diagnosis time (`>=30` warmed monotonic trials, `p50/p95/p99`, failures) | Oracle-verified `missing_datasets` correctness + monotonic `perf_counter()` diagnosis `ms` (`N=30` warmed trials) | `100.0%` missing-dataset oracle match; `p50=6.381 ms`, `p95=7.656 ms`, `p99=10.321 ms` | **VERIFIED** (official O2 KPI-4 timing & missing/expired/partition diagnostics verified) | Operator UX/UI readability dashboard remains O4/CP2 scope (not part of O2 KPI-4 pass metric) |
| **KPI-5** | State-size / resource evaluation rubric (`0-100`, `>=5` criteria, `0/50/80/100` anchors, frozen pre-O2, `2` independent raters + agreement) | Quantitative resource measurements (`tracemalloc`, `eval_count`, `storage_ops`, JSON byte sizes, Docker stats, Postgres table bytes) | Footprint measured cleanly; **pre-O2 rubric freeze was MISSED and no human independent-rater scores exist** | **PENDING (Pre-O2 Freeze Missed; Quantitative Footprint Only)** | Requires supervisor sign-off on proposed draft rubric (`reports/o1_engineering_contract.md`) + `2` independent rater evaluations + agreement computation |
| **KPI-6** | End-to-end lineage coverage | Event/version/partition correlation (`event_id`, `trigger_key`, `run_id`, Airflow `conf` & `manifest_digest`) | Dataset versions, sequences, partitions, and `dag_run.conf` correlated in Postgres & Airflow | **PARTIALLY VERIFIED (Metadata Correlation Only)** | Full column/row/sink lineage graph (`OpenLineage`, schema drift rules, `NT-5`) not implemented |

---

## 10. Separate Live Vertical-Slice Measurements (PostgreSQL 16.16 + Apache Airflow 2.10.5)

> [!IMPORTANT]
> **Strict Boundary Separation:** The measurements below were collected against live Docker PostgreSQL (`deai05-pg-test` on `127.0.0.1:5433`) and Apache Airflow `2.10.5` (`127.0.0.1:8081`) with in-process `make_event()` ingestion (**not** Apache Kafka). They are reported strictly separately from the stdlib O2 simulator results in Sections 1–8.

- **Repetitions / Warmup:** `3` warmup + `30` measured isolated triggers (namespace `vs_20261126T144629Z_75e339`).
- **PostgreSQL `PostgresStorage` Processing Latency (KPI-3b DB):** `N=30`, `p50=166.583 ms`, `p95=194.881 ms`, `p99=205.981 ms`.
- **Airflow REST API Acceptance Latency (`TRIGGERED` HTTP `GET+POST`):** `N=30`, `p50=487.0 ms`, `p95=568.2 ms`, `p99=1354.2 ms`.
- **End-to-End Live Airflow DAG Completion Latency (Queued→Success):** `N=30`, `p50=4954.1 ms`, `p95=6581.1 ms`, `p99=6810.6 ms`.
- **PostgreSQL Table Footprint (`pg_total_relation_size`):** `deai_dataset_states=73728 B`, `deai_logical_runs=106496 B`, `deai_pipeline_scopes=65536 B`.

| Container | Baseline Mem | Peak Observed Mem | Peak CPU | Sample Method |
|---|---:|---:|---:|---|
| `airflow-airflow-postgres-1` | `59.55MiB / 7.58GiB` | `61.49MiB / 7.58GiB` | `7.82%` | Multi-sample `docker stats --no-stream` |
| `airflow-airflow-scheduler-1` | `366.9MiB / 7.58GiB` | `480MiB / 7.58GiB` | `100.78%` | Multi-sample `docker stats --no-stream` |
| `airflow-airflow-webserver-1` | `1.073GiB / 7.58GiB` | `1.569GiB / 7.58GiB` | `0.24%` | Multi-sample `docker stats --no-stream` |
| `deai05-pg-test` | `35.16MiB / 7.58GiB` | `35.51MiB / 7.58GiB` | `1.11%` | Multi-sample `docker stats --no-stream` |
