"""
Regression tests for confirmed correctness bugs in version handling and crash recovery.

These tests specifically target:
1. Out-of-order older dataset versions triggering unwanted pipeline executions.
2. Replayed older dataset versions overwriting newer versions in state.
3. Crash recovery during run creation and idempotency.

Uses temporary directories and the actual banking_fraud configuration.
"""

from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from src.adapters.event_simulator import make_event
from src.engine.config_loader import load_pipeline_config
from src.engine.orchestrator import Orchestrator
from src.engine.run_registry import RunRegistryError
from src.models.dataset_state import STATUS_READY
from src.models.process_result import (
    OUTCOME_BLOCKED,
    OUTCOME_DUPLICATE_EVENT,
    OUTCOME_STALE_EVENT,
    OUTCOME_TRIGGERED,
)


class TestVersionOrderingAndCrashBugs(unittest.TestCase):
    """Regression test suite for version monotonicity and crash recovery."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.state_dir = Path(self.tmp.name)
        self.config_path = Path("config/banking_fraud.json")
        self.config = load_pipeline_config(self.config_path)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_older_version_does_not_trigger(self) -> None:
        """Process customers v18, accounts v12, and transactions v25.

        Confirm initial eligible run. Then send transactions v24.
        Expect no new run, and transactions v25 must remain the accepted state.
        """
        orch = Orchestrator(self.config, self.state_dir)

        # 1. Establish initial ready state
        r1 = orch.process(make_event("customers", "v18"))
        self.assertEqual(r1.outcome, OUTCOME_BLOCKED)

        r2 = orch.process(make_event("accounts", "v12"))
        self.assertEqual(r2.outcome, OUTCOME_BLOCKED)

        r3 = orch.process(make_event("transactions", "v25"))
        self.assertEqual(r3.outcome, OUTCOME_TRIGGERED)
        self.assertTrue(r3.run_was_new)
        initial_run_id = r3.logical_run.run_id

        # 2. An older version arrives out-of-order: transactions v24
        r4 = orch.process(make_event("transactions", "v24"))

        # EXPECTED CORRECT BEHAVIOR:
        # An older version must NOT cause a new pipeline trigger,
        # and the accepted state version for transactions should remain v25.
        self.assertEqual(orch.states["transactions"].version, "v25")
        self.assertFalse(r4.run_was_new)
        self.assertNotEqual(r4.outcome, OUTCOME_TRIGGERED)

    def test_replayed_old_version_is_rejected(self) -> None:
        """Process customers v1, then v2, then v1 again.

        Expect the replayed older version to be rejected without overwriting v2.
        """
        orch = Orchestrator(self.config, self.state_dir)

        # 1. Process customers v1
        r1 = orch.process(make_event("customers", "v1"))
        self.assertEqual(r1.outcome, OUTCOME_BLOCKED)
        self.assertEqual(orch.states["customers"].version, "v1")

        # 2. Advance customers to v2
        r2 = orch.process(make_event("customers", "v2"))
        self.assertEqual(r2.outcome, OUTCOME_BLOCKED)
        self.assertEqual(orch.states["customers"].version, "v2")

        # 3. Replay older version: customers v1
        r3 = orch.process(make_event("customers", "v1"))

        # EXPECTED CORRECT BEHAVIOR:
        # Replayed older version v1 must be rejected as stale (sequence 1 < accepted 2)
        # and MUST NOT overwrite customers version back to v1.
        self.assertEqual(orch.states["customers"].version, "v2")
        self.assertIn(r3.outcome, (OUTCOME_DUPLICATE_EVENT, OUTCOME_STALE_EVENT))

    def test_crash_does_not_lose_run(self) -> None:
        """Build a ready pipeline.

        Simulate a failure at run creation using unittest.mock.
        Recreate the orchestrator with the same state directory.
        Verify the required logical run can be recovered without duplicates.
        """
        orch1 = Orchestrator(self.config, self.state_dir)

        # Ingest customers and accounts
        orch1.process(make_event("customers", "v1"))
        orch1.process(make_event("accounts", "v1"))

        # Ingest transactions with run creation crashing
        with patch.object(orch1.run_registry, "create_run", side_effect=RunRegistryError("Disk full during run save")):
            with self.assertRaises(RunRegistryError):
                orch1.process(make_event("transactions", "v1"))

        # Recreate orchestrator with the exact same state directory
        orch2 = Orchestrator(self.config, self.state_dir)

        # Verify state is intact (all 3 are ready on disk because save_state succeeded)
        self.assertTrue(orch2.states["customers"].is_ready())
        self.assertTrue(orch2.states["accounts"].is_ready())
        self.assertTrue(orch2.states["transactions"].is_ready())

        # No run was recorded yet due to the crash
        self.assertEqual(len(orch2.run_registry.all_runs), 0)

        # A replay or arrival of transactions v1 should successfully create the run
        # without being blocked or creating duplicates
        # Note: If transactions v1 is treated as duplicate event, process() returns DUPLICATE_EVENT
        # But because condition is satisfied and no run exists, a recovery invocation or re-evaluation
        # should produce the required run.
        trigger_key = orch2.run_registry.find_run(
            orch2.config.pipeline_name
        )
        self.assertIsNone(trigger_key)

        # When the producer redelivers transactions v1 or an evaluation is triggered:
        r_recover = orch2.process(make_event("transactions", "v1"))
        
        # Verify run is recovered
        self.assertEqual(len(orch2.run_registry.all_runs), 1)
        self.assertIsNotNone(orch2.run_registry.all_runs[0].run_id)


if __name__ == "__main__":
    unittest.main()

