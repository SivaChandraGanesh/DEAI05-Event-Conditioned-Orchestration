"""
Demo script - Generic Pipeline Prototype demonstration.

Demonstrates the complete event -> state -> condition -> decision flow
including duplicate-event suppression and idempotent run creation.

Run from the project root:
    python demo.py --config config/movie_analytics.json
    python demo.py --config config/banking_fraud.json

Steps (Dynamically generated based on required datasets):
- Step 1..N-1: Arriving datasets -> BLOCKED
- Step N: Final arriving dataset -> TRIGGERED (run created)
- Step N+1: Final arriving dataset replay -> DUPLICATE_EVENT (ignored)
- Step N+2: Final arriving dataset new version -> TRIGGERED (new logical run)

Dataset identity comes from event metadata and configuration.
No CSV file contents are inspected at any point.
"""

import argparse
import sys
import tempfile

# Ensure stdout handles all characters on Windows consoles.
if sys.stdout.encoding and sys.stdout.encoding.lower() not in ("utf-8", "utf8"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

from pathlib import Path

from src.adapters.event_simulator import make_event
from src.engine.config_loader import load_pipeline_config
from src.engine.orchestrator import Orchestrator
from src.models.process_result import (
    OUTCOME_DUPLICATE_EVENT,
    OUTCOME_BLOCKED,
    OUTCOME_TRIGGERED,
)

# ── ANSI colour helpers ──────────────────────────────────────────────────────

_RESET  = "\033[0m"
_BOLD   = "\033[1m"
_GREEN  = "\033[92m"
_YELLOW = "\033[93m"
_RED    = "\033[91m"
_CYAN   = "\033[96m"
_DIM    = "\033[2m"
_MAGENTA = "\033[95m"


def _col(text: str, code: str) -> str:
    return f"{code}{text}{_RESET}"


# ── Formatting helpers ───────────────────────────────────────────────────────

def _divider(char: str = "-", width: int = 62) -> None:
    print(_col(char * width, _DIM))


def _section(title: str) -> None:
    _divider()
    print(_col(f"  {title}", _BOLD))
    _divider()


def _print_state(states: dict) -> None:
    print(_col("  STATE", _BOLD))
    for name, ds in sorted(states.items()):
        status_col = _GREEN if ds.is_ready() else _RED
        ver = f"  version={ds.version}" if ds.version else ""
        print(f"    {name:<20} {_col(ds.status, status_col)}{ver}")


def _print_result(result, orch: Orchestrator) -> None:
    print(_col("  CONDITION", _BOLD))
    print(f"    trigger_condition : {orch.config.trigger_condition}")
    print(f"    required_datasets : {sorted(orch.config.required_datasets)}")
    print()

    print(_col("  RESULT", _BOLD))
    if result.is_duplicate():
        print(f"    outcome  : {_col(OUTCOME_DUPLICATE_EVENT, _MAGENTA)}")
        print(f"    reason   : ({result.dataset_name}, {result.version}) already applied")
        print(f"    action   : state unchanged | condition not re-evaluated | no run created")
        return

    verdict_col = _GREEN if result.is_triggered() else _YELLOW
    print(f"    outcome  : {_col(result.outcome, verdict_col)}")
    print(f"    verdict  : {_col(result.decision.verdict, verdict_col)}")

    if result.is_blocked():
        missing = ", ".join(sorted(result.decision.missing_datasets))
        print(f"    missing  : {_col(missing, _RED)}")
    else:
        run = result.logical_run
        tag = "CREATED" if result.run_was_new else "EXISTING (idempotent)"
        print(f"    run_id   : {_col(run.run_id, _GREEN)}  [{tag}]")
        print(f"    versions : {dict(sorted(run.trigger_versions.items()))}")
        
        if result.pipeline_trigger_result:
            print(f"    trigger  : {_col(result.pipeline_trigger_result, _CYAN)}")
            
        total = len(orch.run_registry.all_runs)
        print(f"    registry : {total} run(s) total")


def _emit(step: int, orch: Orchestrator, dataset: str, version: str) -> None:
    event = make_event(dataset, version)
    print()
    _section(f"Step {step}  EVENT: {dataset}  version={version}")
    result = orch.process(event)
    print()
    if not result.is_duplicate():
        _print_state(orch.states)
        print()
    else:
        print(_col("  STATE (unchanged — duplicate skipped)", _DIM))
        _print_state(orch.states)
        print()
    _print_result(result, orch)
    print()


# ── Main ─────────────────────────────────────────────────────────────────────

def main() -> None:
    parser = argparse.ArgumentParser(description="Run DEAI-05 pipeline orchestration demo.")
    parser.add_argument(
        "--config", 
        type=str, 
        default="config/movie_analytics.json",
        help="Path to the pipeline configuration JSON file."
    )
    args = parser.parse_args()

    project_root = Path(__file__).resolve().parent
    config_path  = project_root / args.config
    config = load_pipeline_config(config_path)

    print()
    print(_col("=" * 62, _BOLD))
    print(_col(f"  DEAI-05 Prototype -- {config.pipeline_name.replace('_', ' ').title()} Pipeline Demo", _BOLD + _CYAN))
    print(_col("=" * 62, _BOLD))
    print(f"  Pipeline   : {config.pipeline_name}")
    print(f"  Datasets   : {sorted(config.required_datasets)}")
    print(f"  Condition  : {config.trigger_condition}")
    print(_col("=" * 62, _BOLD))

    datasets = sorted(config.required_datasets)
    if not datasets:
        print("No required datasets configured.")
        return

    with tempfile.TemporaryDirectory() as tmp:
        state_dir = Path(tmp)
        orch = Orchestrator(config, state_dir)

        step = 1
        # Emit events for all datasets except the last one (should result in BLOCKED)
        for ds in datasets[:-1]:
            _emit(step, orch, ds, "v1")
            step += 1
            
        last_ds = datasets[-1]
        # Emit final dataset (should result in TRIGGERED)
        _emit(step, orch, last_ds, "v1")
        step += 1
        
        # Emit duplicate event for the final dataset (should result in DUPLICATE_EVENT)
        _emit(step, orch, last_ds, "v1")
        step += 1
        
        # Emit new version for the final dataset (should result in TRIGGERED)
        _emit(step, orch, last_ds, "v2")
        step += 1

    _divider("=")
    print(_col("  Demo complete. All steps executed successfully.", _GREEN + _BOLD))
    _divider("=")
    print()


if __name__ == "__main__":
    main()
