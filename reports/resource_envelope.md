# DEAI-05 Host Resource Envelope Specification (AC-4 / D2)

> **Document Version:** 1.0.0  
> **Target Environment:** Reference Benchmark Host  
> **Inspection Method:** Runtime standard-library system query (ctypes / winreg / platform)  

---

## 1. Host Compute Hardware

| Hardware Attribute | Inspected Specification | Source / Verification Method |
|---|---|---|
| **CPU Model** | `13th Gen Intel(R) Core(TM) i7-1360P` | Windows Registry (`CentralProcessor\0\ProcessorNameString`) |
| **Nominal Clock Rate** | `2611 MHz` | Windows Registry (`CentralProcessor\0\~MHz`) |
| **Logical Processors** | `16` cores | `os.cpu_count()` |
| **Architecture** | `AMD64` | `platform.machine()` |
| **Total Physical RAM** | `15.65 GB` (16803053568 bytes) | `kernel32.GlobalMemoryStatusEx` (`ullTotalPhys`) |
| **Available RAM** | `2.44 GB` | `kernel32.GlobalMemoryStatusEx` (`ullAvailPhys`) |

---

## 2. Operating System & Software Runtime

| Software Attribute | Inspected Specification | Source / Verification Method |
|---|---|---|
| **Operating System** | `Windows 10 (Build 10.0.26300)` | `platform.system()`, `platform.release()`, `platform.version()` |
| **Python Version** | `3.11.9` | `platform.python_version()` |
| **Python Implementation** | `CPython` (64-bit) | `platform.python_implementation()` |
| **Python Build Info** | `3.11.9 (tags/v3.11.9:de54cf5, Apr  2 2024, 10:12:12) [MSC v.1938 64 bit (AMD64)]` | `sys.version` |

---

## 3. High-Resolution Timing Subsystem

| Timer Metric | Specification | Methodological Significance |
|---|---|---|
| **perf_counter Implementation** | `QueryPerformanceCounter()` | High-resolution monotonic clock used for wall-clock benchmark durations. |
| **perf_counter Resolution** | `100.0 ns` | Sub-microsecond timing resolution prevents quantization errors in latency measurements. |
| **process_time Implementation** | `GetProcessTimes()` | Kernel process CPU tracking. |
| **process_time Resolution** | `100.0 ns` API resolution | Discrete kernel update quantum (~15.625 ms); sub-quantum loops show rounded 0.0s. |

---

## 4. Resource Envelope Invariants & Constraints

1. **Frozen Envelope Baseline:** All comparative trials (O2 polling vs event-driven, and future O3 conditions) must execute on this reference hardware baseline or document relative scaling factors.
2. **Deterministic Execution:** Zero external background daemons, Kafka clusters, or distributed services are active during pure engine benchmark measurements.
3. **Memory Isolation:** Python heap memory consumption is measured via `tracemalloc` to isolate pipeline engine allocations from OS background paging.
