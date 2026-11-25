"""
Unit tests for crash recovery, pending run reconciliation, and idempotent run creation.

Verifies:
1. Failure before run creation, followed by restart and redelivery.
2. Repeated recovery attempts create only one logical run.
3. Existing completed run remains unchanged after duplicate redelivery.
4. Stale redelivery does not trigger obsolete work.
5. Failure after logical run persistence but before adapter completion.
6. Restart with an existing pending run, reconciling it idempotently.
7. Backward compatibility with legacy run-registry JSON without 'status'.
8. A failed state persistence operation does not silently create a logical run.
"""

import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from src.adapters.event_simulator import make_event
from src.engine.config_loader import load_pipeline_config
from src.engine.orchestrator import Orchestrator
from src.engine.run_registry import RunRegistry, RunRegistryError, build_trigger_key
from src.engine.state_store import StateStoreError
from src.models.dataset_state import STATUS_MISSING, STATUS_READY
from src.models.logical_run import LogicalRun, RUN_STATUS_PENDING, RUN_STATUS_TRIGGERED
from src.models.process_result import (
    OUTCOME_BLOCKED,
    OUTCOME_DUPLICATE_EVENT,
    OUTCOME_STALE_EVENT,
    OUTCOME_TRIGGERED,
)


class TestCrashRecoveryAndIdempotency(unittest.TestCase):
    """Test suite covering fault injection, restart recovery, and pending run reconciliation."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.state_dir = Path(self.tmp.name)
        self.config = load_pipeline_config(Path("config/banking_fraud.json"))

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_1_failure_before_run_creation_restart_and_redelivery(self) -> None:
        """Scenario 1: Process crashes between state save and run creation.
        Restart and redelivery of the final event must safely create the logical run.
        """
        orch1 = Orchestrator(self.config, self.state_dir)
        orch1.process(make_event("customers", "v1"))
        orch1.process(make_event("accounts", "v1"))

        # Crash during create_run
        with patch.object(orch1.run_registry, "create_run", side_effect=RunRegistryError("Disk write failure")):
            with self.assertRaises(RunRegistryError):
                orch1.process(make_event("transactions", "v1"))

        # State is ready on disk, and 0 runs exist prior to restart recovery
        self.assertEqual(len(RunRegistry(self.config.pipeline_name, self.state_dir).all_runs), 0)

        # Startup recovery on restart creates and triggers the missing run
        orch2 = Orchestrator(self.config, self.state_dir)
        self.assertTrue(orch2.states["customers"].is_ready())
        self.assertTrue(orch2.states["accounts"].is_ready())
        self.assertTrue(orch2.states["transactions"].is_ready())
        self.assertEqual(len(orch2.run_registry.all_runs), 1)
        self.assertEqual(orch2.run_registry.all_runs[0].status, RUN_STATUS_TRIGGERED)
        recovered_run_id = orch2.run_registry.all_runs[0].run_id

        # Subsequent redelivery is idempotently ignored as a duplicate
        res = orch2.process(make_event("transactions", "v1"))
        self.assertEqual(res.outcome, OUTCOME_DUPLICATE_EVENT)
        self.assertFalse(res.run_was_new)
        self.assertEqual(len(orch2.run_registry.all_runs), 1)
        self.assertEqual(orch2.run_registry.all_runs[0].run_id, recovered_run_id)

    def test_2_repeated_recovery_attempts_create_only_one_logical_run(self) -> None:
        """Scenario 2: Once recovered on startup, further duplicate deliveries must NOT create additional runs."""
        orch1 = Orchestrator(self.config, self.state_dir)
        orch1.process(make_event("customers", "v1"))
        orch1.process(make_event("accounts", "v1"))

        with patch.object(orch1.run_registry, "create_run", side_effect=RunRegistryError("Simulated failure")):
            with self.assertRaises(RunRegistryError):
                orch1.process(make_event("transactions", "v1"))

        # Startup recovers the missing run
        orch2 = Orchestrator(self.config, self.state_dir)
        self.assertEqual(len(orch2.run_registry.all_runs), 1)
        initial_run_id = orch2.run_registry.all_runs[0].run_id

        # Repeated delivery of transactions v1
        r_dup1 = orch2.process(make_event("transactions", "v1"))
        self.assertEqual(r_dup1.outcome, OUTCOME_DUPLICATE_EVENT)
        self.assertEqual(len(orch2.run_registry.all_runs), 1)
        self.assertEqual(orch2.run_registry.all_runs[0].run_id, initial_run_id)

        # Redelivery of another accepted dependency (customers v1)
        r_dup2 = orch2.process(make_event("customers", "v1"))
        self.assertEqual(r_dup2.outcome, OUTCOME_DUPLICATE_EVENT)
        self.assertEqual(len(orch2.run_registry.all_runs), 1)
        self.assertEqual(orch2.run_registry.all_runs[0].run_id, initial_run_id)

    def test_3_existing_completed_run_unchanged_after_duplicate_redelivery(self) -> None:
        """Scenario 3: An existing completed run remains immutable upon duplicate redelivery."""
        orch = Orchestrator(self.config, self.state_dir)
        orch.process(make_event("customers", "v1"))
        orch.process(make_event("accounts", "v1"))
        r3 = orch.process(make_event("transactions", "v1"))
        self.assertEqual(r3.outcome, OUTCOME_TRIGGERED)

        orig_run = orch.run_registry.all_runs[0]
        self.assertEqual(orig_run.status, RUN_STATUS_TRIGGERED)

        # Duplicate redelivery
        r_dup = orch.process(make_event("transactions", "v1"))
        self.assertEqual(r_dup.outcome, OUTCOME_DUPLICATE_EVENT)

        # Ensure run record in registry was not re-written or modified
        curr_run = orch.run_registry.all_runs[0]
        self.assertEqual(curr_run.run_id, orig_run.run_id)
        self.assertEqual(curr_run.triggered_at, orig_run.triggered_at)
        self.assertEqual(curr_run.status, RUN_STATUS_TRIGGERED)
        self.assertEqual(curr_run.trigger_versions, orig_run.trigger_versions)
        self.assertEqual(len(orch.run_registry.all_runs), 1)

    def test_4_stale_redelivery_does_not_trigger_obsolete_work(self) -> None:
        """Scenario 4: An older/stale version event arriving after state has moved forward
        must be rejected as STALE_EVENT and never trigger runs or overwrite state.
        """
        orch = Orchestrator(self.config, self.state_dir)
        # Advance customers to v2
        orch.process(make_event("customers", "v2"))
        orch.process(make_event("accounts", "v1"))
        r_trig = orch.process(make_event("transactions", "v1"))
        self.assertEqual(r_trig.outcome, OUTCOME_TRIGGERED)
        self.assertEqual(len(orch.run_registry.all_runs), 1)

        # Stale event: customers v1 arrives
        r_stale = orch.process(make_event("customers", "v1"))
        self.assertEqual(r_stale.outcome, OUTCOME_STALE_EVENT)

        # State must not be downgraded, and run count must not change
        self.assertEqual(orch.states["customers"].version, "v2")
        self.assertEqual(len(orch.run_registry.all_runs), 1)

    def test_5_failure_after_run_persistence_before_adapter_completion(self) -> None:
        """Scenario 5: Run is created in PENDING status, but external trigger adapter crashes.
        Run must be stored in registry with PENDING status.
        """
        orch = Orchestrator(self.config, self.state_dir)
        orch.process(make_event("customers", "v1"))
        orch.process(make_event("accounts", "v1"))

        # Simulate external adapter failure (e.g. Airflow API 503)
        with patch("src.engine.orchestrator.trigger_pipeline", side_effect=RuntimeError("External adapter down")):
            with self.assertRaises(RuntimeError):
                orch.process(make_event("transactions", "v1"))

        # Run was persisted before the adapter call, with status PENDING
        self.assertEqual(len(orch.run_registry.all_runs), 1)
        pending_run = orch.run_registry.all_runs[0]
        self.assertEqual(pending_run.status, RUN_STATUS_PENDING)

    def test_6_restart_with_existing_pending_run_reconciles_run(self) -> None:
        """Scenario 6: When orchestrator restarts with a PENDING run in registry,
        it reconciles the pending run without creating duplicates.
        """
        orch1 = Orchestrator(self.config, self.state_dir)
        orch1.process(make_event("customers", "v1"))
        orch1.process(make_event("accounts", "v1"))

        with patch("src.engine.orchestrator.trigger_pipeline", side_effect=RuntimeError("Transient failure")):
            with self.assertRaises(RuntimeError):
                orch1.process(make_event("transactions", "v1"))

        pending_run_id = orch1.run_registry.all_runs[0].run_id
        self.assertEqual(orch1.run_registry.all_runs[0].status, RUN_STATUS_PENDING)

        # Restart orchestrator with adapter restored
        with patch("src.engine.orchestrator.trigger_pipeline", return_value="SIMULATED_PIPELINE_TRIGGER") as mock_trig:
            orch2 = Orchestrator(self.config, self.state_dir)

            # Reconciled on startup
            self.assertEqual(len(orch2.run_registry.all_runs), 1)
            reconciled_run = orch2.run_registry.all_runs[0]
            self.assertEqual(reconciled_run.run_id, pending_run_id)
            self.assertEqual(reconciled_run.status, RUN_STATUS_TRIGGERED)
            mock_trig.assert_called_once_with(self.config.pipeline_name, pending_run_id, reconciled_run.trigger_versions)

        # Subsequent redelivery is a normal duplicate
        r_dup = orch2.process(make_event("transactions", "v1"))
        self.assertEqual(r_dup.outcome, OUTCOME_DUPLICATE_EVENT)
        self.assertEqual(len(orch2.run_registry.all_runs), 1)

    def test_7_backward_compatibility_with_legacy_run_registry_json(self) -> None:
        """Scenario 7: Pre-Task-3 JSON run records without 'status' load safely as TRIGGERED."""
        pipeline_name = self.config.pipeline_name
        legacy_data = {
            "pipeline_name": pipeline_name,
            "saved_at": "2026-01-01T00:00:00+00:00",
            "runs": [
                {
                    "run_id": "legacy_run_1",
                    "pipeline_name": pipeline_name,
                    "triggered_at": "2026-01-01T00:00:00+00:00",
                    "trigger_versions": {"customers": "v1", "accounts": "v1", "transactions": "v1"},
                    "trigger_key": "some_trigger_key_12345",
                    # 'status' intentionally absent
                }
            ],
        }
        runs_file = self.state_dir / f"{pipeline_name}_runs.json"
        runs_file.write_text(json.dumps(legacy_data), encoding="utf-8")

        reg = RunRegistry(pipeline_name, self.state_dir)
        self.assertEqual(len(reg.all_runs), 1)
        run = reg.all_runs[0]
        self.assertEqual(run.run_id, "legacy_run_1")
        self.assertEqual(run.status, RUN_STATUS_TRIGGERED)
        self.assertEqual(run.to_dict()["status"], RUN_STATUS_TRIGGERED)

        # Lookup by trigger_key works
        found = reg.find_run("some_trigger_key_12345")
        self.assertIsNotNone(found)
        self.assertEqual(found.run_id, "legacy_run_1")

    def test_8_failed_state_persistence_does_not_silently_create_logical_run(self) -> None:
        """Scenario 8: If state persistence fails, in-memory state is not updated
        and no logical run is created.
        """
        orch = Orchestrator(self.config, self.state_dir)
        orch.process(make_event("customers", "v1"))
        orch.process(make_event("accounts", "v1"))

        # Inject failure during storage.save_state for transactions
        with patch.object(orch.storage, "save_state", side_effect=StateStoreError("Disk I/O failure")):
            with self.assertRaises(StateStoreError):
                orch.process(make_event("transactions", "v1"))

        # Verify no run was created
        self.assertEqual(len(orch.run_registry.all_runs), 0)

        # In-memory state for transactions must NOT have been changed to READY
        self.assertEqual(orch.states["transactions"].status, STATUS_MISSING)

        # State file on disk must not contain transactions as READY
        orch_reloaded = Orchestrator(self.config, self.state_dir)
        self.assertEqual(orch_reloaded.states["transactions"].status, STATUS_MISSING)
        self.assertEqual(len(orch_reloaded.run_registry.all_runs), 0)


class TestStartupRecovery(unittest.TestCase):
    """Regression tests for startup recovery of missing and pending logical runs."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.state_dir = Path(self.tmp.name)
        self.config = load_pipeline_config(Path("config/banking_fraud.json"))

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _simulate_crash_before_run_creation(self) -> None:
        """Persist all READY states while failing run creation so disk has state but 0 runs."""
        orch1 = Orchestrator(self.config, self.state_dir)
        orch1.process(make_event("customers", "v1", sequence=1))
        orch1.process(make_event("accounts", "v1", sequence=1))

        with patch.object(
            orch1.run_registry,
            "create_run",
            side_effect=RunRegistryError("Simulated crash before run persistence"),
        ):
            with self.assertRaises(RunRegistryError):
                orch1.process(make_event("transactions", "v1", sequence=1))

        # Confirm persisted state is READY on disk and 0 runs exist in registry
        from src.engine.state_store import load_state
        persisted_states = load_state(self.config, self.state_dir)
        for ds_name in self.config.required_datasets:
            self.assertEqual(persisted_states[ds_name].status, STATUS_READY)
        self.assertEqual(len(RunRegistry(self.config.pipeline_name, self.state_dir).all_runs), 0)

    def test_a_startup_recovery_creates_and_triggers_missing_run_without_redelivery(self) -> None:
        """Test A: Restart with READY state and missing run recovers and triggers without event redelivery."""
        self._simulate_crash_before_run_creation()

        with patch(
            "src.engine.orchestrator.trigger_pipeline",
            return_value="SIMULATED_PIPELINE_TRIGGER",
        ) as mock_trigger:
            orch2 = Orchestrator(self.config, self.state_dir)

        self.assertEqual(len(orch2.run_registry.all_runs), 1)
        recovered_run = orch2.run_registry.all_runs[0]
        self.assertEqual(recovered_run.status, RUN_STATUS_TRIGGERED)
        self.assertEqual(
            recovered_run.trigger_versions,
            {"accounts": "v1", "customers": "v1", "transactions": "v1"},
        )
        mock_trigger.assert_called_once_with(
            self.config.pipeline_name,
            recovered_run.run_id,
            recovered_run.trigger_versions,
        )

    def test_b_repeated_restarts_after_recovery_do_not_duplicate_or_retrigger(self) -> None:
        """Test B: Repeated restarts after startup recovery create no duplicates and do not re-dispatch."""
        self._simulate_crash_before_run_creation()

        orch2 = Orchestrator(self.config, self.state_dir)
        self.assertEqual(len(orch2.run_registry.all_runs), 1)
        recovered_run_id = orch2.run_registry.all_runs[0].run_id

        with patch(
            "src.engine.orchestrator.trigger_pipeline",
            return_value="SIMULATED_PIPELINE_TRIGGER",
        ) as mock_trigger:
            orch3 = Orchestrator(self.config, self.state_dir)
            orch4 = Orchestrator(self.config, self.state_dir)

        mock_trigger.assert_not_called()
        self.assertEqual(len(orch4.run_registry.all_runs), 1)
        self.assertEqual(orch4.run_registry.all_runs[0].run_id, recovered_run_id)
        self.assertEqual(orch4.run_registry.all_runs[0].status, RUN_STATUS_TRIGGERED)

    def test_c_startup_with_incomplete_dependencies_creates_no_run(self) -> None:
        """Test C: Startup on empty or partial state never creates an unintended logical run."""
        # Empty directory
        with patch("src.engine.orchestrator.trigger_pipeline") as mock_trigger:
            orch_empty = Orchestrator(self.config, self.state_dir)
        mock_trigger.assert_not_called()
        self.assertEqual(len(orch_empty.run_registry.all_runs), 0)

        # Partial dependencies ready (2 of 3)
        orch_empty.process(make_event("customers", "v1", sequence=1))
        orch_empty.process(make_event("accounts", "v1", sequence=1))

        with patch("src.engine.orchestrator.trigger_pipeline") as mock_trigger_partial:
            orch_partial = Orchestrator(self.config, self.state_dir)
        mock_trigger_partial.assert_not_called()
        self.assertEqual(len(orch_partial.run_registry.all_runs), 0)

    def test_d_startup_recovery_retains_pending_run_id_without_duplicate(self) -> None:
        """Test D: Restart with an existing PENDING run retains its run_id and creates no duplicate."""
        orch1 = Orchestrator(self.config, self.state_dir)
        orch1.process(make_event("customers", "v1", sequence=1))
        orch1.process(make_event("accounts", "v1", sequence=1))

        with patch(
            "src.engine.orchestrator.trigger_pipeline",
            side_effect=RuntimeError("Downstream outage"),
        ):
            with self.assertRaises(RuntimeError):
                orch1.process(make_event("transactions", "v1", sequence=1))

        self.assertEqual(len(orch1.run_registry.all_runs), 1)
        pending_run_id = orch1.run_registry.all_runs[0].run_id
        self.assertEqual(orch1.run_registry.all_runs[0].status, RUN_STATUS_PENDING)

        with patch(
            "src.engine.orchestrator.trigger_pipeline",
            return_value="SIMULATED_PIPELINE_TRIGGER",
        ) as mock_trigger:
            orch2 = Orchestrator(self.config, self.state_dir)

        self.assertEqual(len(orch2.run_registry.all_runs), 1)
        reconciled = orch2.run_registry.all_runs[0]
        self.assertEqual(reconciled.run_id, pending_run_id)
        self.assertEqual(reconciled.status, RUN_STATUS_TRIGGERED)
        mock_trigger.assert_called_once_with(
            self.config.pipeline_name,
            pending_run_id,
            reconciled.trigger_versions,
        )

    def test_e_startup_recovery_failure_is_observable_and_remains_recoverable(self) -> None:
        """Test E: Startup dispatch failure is logged, exposed structurally, leaves run PENDING, and recovers later."""
        self._simulate_crash_before_run_creation()

        with patch(
            "src.engine.orchestrator.trigger_pipeline",
            side_effect=RuntimeError("Simulated startup dispatch outage"),
        ):
            with self.assertLogs("src.engine.orchestrator", level="ERROR") as log_ctx:
                orch2 = Orchestrator(self.config, self.state_dir)

        # Failure is observable in standard logging without silently swallowing
        self.assertTrue(
            any("Simulated startup dispatch outage" in msg for msg in log_ctx.output),
            f"Expected failure log, got: {log_ctx.output}",
        )

        # Failure is observable via structured startup recovery results
        self.assertTrue(hasattr(orch2, "startup_recovery_results"))
        self.assertEqual(len(orch2.startup_recovery_results), 1)
        failure_rec = orch2.startup_recovery_results[0]
        self.assertEqual(failure_rec.status, "FAILED")
        self.assertIn("Simulated startup dispatch outage", failure_rec.error or "")

        # Run was created as PENDING and NOT wrongly marked TRIGGERED
        self.assertEqual(len(orch2.run_registry.all_runs), 1)
        pending_run = orch2.run_registry.all_runs[0]
        self.assertEqual(pending_run.status, RUN_STATUS_PENDING)

        # Subsequent restart succeeds and preserves the same run_id
        with patch(
            "src.engine.orchestrator.trigger_pipeline",
            return_value="SIMULATED_PIPELINE_TRIGGER",
        ) as mock_trigger:
            orch3 = Orchestrator(self.config, self.state_dir)

        self.assertEqual(len(orch3.run_registry.all_runs), 1)
        final_run = orch3.run_registry.all_runs[0]
        self.assertEqual(final_run.run_id, pending_run.run_id)
        self.assertEqual(final_run.status, RUN_STATUS_TRIGGERED)
        mock_trigger.assert_called_once_with(
            self.config.pipeline_name,
            pending_run.run_id,
            final_run.trigger_versions,
        )

    def test_f_startup_pending_run_dispatch_failure_is_observable(self) -> None:
        """Test F: Existing PENDING run whose startup dispatch fails is logged, observable, and remains PENDING."""
        orch1 = Orchestrator(self.config, self.state_dir)
        orch1.process(make_event("customers", "v1", sequence=1))
        orch1.process(make_event("accounts", "v1", sequence=1))

        with patch("src.engine.orchestrator.trigger_pipeline", side_effect=RuntimeError("Initial outage")):
            with self.assertRaises(RuntimeError):
                orch1.process(make_event("transactions", "v1", sequence=1))

        pending_run_id = orch1.run_registry.all_runs[0].run_id

        with patch(
            "src.engine.orchestrator.trigger_pipeline",
            side_effect=RuntimeError("Ongoing outage on restart"),
        ):
            with self.assertLogs("src.engine.orchestrator", level="ERROR") as log_ctx:
                orch2 = Orchestrator(self.config, self.state_dir)

        self.assertTrue(any("Ongoing outage on restart" in msg for msg in log_ctx.output))
        self.assertTrue(hasattr(orch2, "startup_recovery_results"))
        self.assertEqual(len(orch2.startup_recovery_results), 1)
        self.assertEqual(orch2.startup_recovery_results[0].status, "FAILED")
        self.assertEqual(orch2.startup_recovery_results[0].run_id, pending_run_id)
        self.assertEqual(orch2.run_registry.all_runs[0].status, RUN_STATUS_PENDING)

    def test_g_startup_recovery_works_with_in_memory_storage(self) -> None:
        """Test G: Startup recovery also works cleanly when using InMemoryStorage."""
        from src.engine.storage import InMemoryStorage

        mem = InMemoryStorage()
        orch1 = Orchestrator(self.config, storage=mem)
        orch1.process(make_event("customers", "v1", sequence=1))
        orch1.process(make_event("accounts", "v1", sequence=1))

        with patch.object(
            orch1.run_registry,
            "create_run",
            side_effect=RunRegistryError("Simulated memory crash"),
        ):
            with self.assertRaises(RunRegistryError):
                orch1.process(make_event("transactions", "v1", sequence=1))

        orch2 = Orchestrator(self.config, storage=mem)
        self.assertEqual(len(orch2.run_registry.all_runs), 1)
        self.assertEqual(orch2.run_registry.all_runs[0].status, RUN_STATUS_TRIGGERED)


if __name__ == "__main__":
    unittest.main()

