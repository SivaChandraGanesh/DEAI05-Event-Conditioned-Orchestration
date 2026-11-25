"""Comprehensive tests for the Kleene three-valued rule evaluator (Task 5)."""

import copy
import unittest
from typing import Dict

from src.engine.condition_engine import UnsupportedConditionError
from src.engine.grammar import (
    AllNode,
    AndNode,
    AnyNode,
    AtLeastNode,
    DatasetNode,
    ERR_GRAM_001,
    ERR_GRAM_002,
    ERR_GRAM_003,
    ERR_GRAM_004,
    ERR_GRAM_006,
    ERR_GRAM_010,
    NotNode,
    OrNode,
    RuleEvaluationError,
    RuleEvaluationResult,
    RuleSyntaxError,
    RuleValidationError,
    TruthValue,
    collect_datasets,
    dataset_state_to_truth_value,
    dataset_states_to_truth_values,
    eval_all,
    eval_any,
    eval_at_least,
    evaluate_config_rule,
    evaluate_rule,
    kleene_and,
    kleene_not,
    kleene_or,
    parse_rule,
)
from src.models.dataset_state import DatasetState, STATUS_MISSING, STATUS_READY
from src.models.pipeline_config import PipelineConfig

T = TruthValue.TRUE
F = TruthValue.FALSE
U = TruthValue.UNKNOWN


class TestKleeneTruthTables(unittest.TestCase):
    """Exact verification of all 9 AND, 9 OR, and 3 NOT Kleene K3 truth-table rows."""

    def test_all_9_and_combinations(self) -> None:
        expected = [
            (T, T, T),
            (T, F, F),
            (T, U, U),
            (F, T, F),
            (F, F, F),
            (F, U, F),
            (U, T, U),
            (U, F, F),
            (U, U, U),
        ]
        ast = parse_rule("a AND b")
        for left, right, out in expected:
            with self.subTest(left=left, right=right):
                self.assertEqual(kleene_and(left, right), out)
                res = evaluate_rule(ast, {"a": left, "b": right})
                self.assertEqual(res.truth_value, out)

    def test_all_9_or_combinations(self) -> None:
        expected = [
            (T, T, T),
            (T, F, T),
            (T, U, T),
            (F, T, T),
            (F, F, F),
            (F, U, U),
            (U, T, T),
            (U, F, U),
            (U, U, U),
        ]
        ast = parse_rule("a OR b")
        for left, right, out in expected:
            with self.subTest(left=left, right=right):
                self.assertEqual(kleene_or(left, right), out)
                res = evaluate_rule(ast, {"a": left, "b": right})
                self.assertEqual(res.truth_value, out)

    def test_all_3_not_combinations(self) -> None:
        expected = [
            (T, F),
            (F, T),
            (U, U),
        ]
        ast = parse_rule("NOT a")
        for val, out in expected:
            with self.subTest(operand=val):
                self.assertEqual(kleene_not(val), out)
                res = evaluate_rule(ast, {"a": val})
                self.assertEqual(res.truth_value, out)

    def test_truth_value_rejects_python_bool_conversion(self) -> None:
        for tv in (T, F, U):
            with self.subTest(tv=tv):
                with self.assertRaises(TypeError):
                    bool(tv)


class TestCombinatorEvaluation(unittest.TestCase):
    """Verify ALL, ANY, and AT_LEAST three-valued combinator semantics."""

    def test_all_combinator_truth_table(self) -> None:
        cases = [
            ((T, T, T), T),
            ((T, U, T), U),
            ((U, U, U), U),
            ((T, F, T), F),
            ((F, U, U), F),
            ((F, F, F), F),
        ]
        ast = parse_rule("ALL(a, b, c)")
        for vals, out in cases:
            with self.subTest(vals=vals):
                self.assertEqual(eval_all(vals), out)
                mapping = dict(zip(("a", "b", "c"), vals))
                self.assertEqual(evaluate_rule(ast, mapping).truth_value, out)

    def test_any_combinator_truth_table(self) -> None:
        cases = [
            ((T, F, F), T),
            ((T, U, U), T),
            ((U, T, F), T),
            ((F, F, F), F),
            ((F, U, F), U),
            ((U, U, U), U),
        ]
        ast = parse_rule("ANY(a, b, c)")
        for vals, out in cases:
            with self.subTest(vals=vals):
                self.assertEqual(eval_any(vals), out)
                mapping = dict(zip(("a", "b", "c"), vals))
                self.assertEqual(evaluate_rule(ast, mapping).truth_value, out)

    def test_at_least_quorum_boundaries(self) -> None:
        ast_k1 = parse_rule("AT_LEAST(1, a, b, c)")
        ast_k2 = parse_rule("AT_LEAST(2, a, b, c)")
        ast_k3 = parse_rule("AT_LEAST(3, a, b, c)")

        # Exact quorum success despite UNKNOWN and FALSE
        self.assertEqual(
            evaluate_rule(ast_k1, {"a": F, "b": U, "c": T}).truth_value, T
        )
        self.assertEqual(
            evaluate_rule(ast_k2, {"a": T, "b": T, "c": U}).truth_value, T
        )
        self.assertEqual(
            evaluate_rule(ast_k2, {"a": T, "b": F, "c": T}).truth_value, T
        )
        self.assertEqual(
            evaluate_rule(ast_k3, {"a": T, "b": T, "c": T}).truth_value, T
        )

        # Quorum UNKNOWN when threshold not reached yet, but T + U >= k
        self.assertEqual(
            evaluate_rule(ast_k2, {"a": T, "b": U, "c": F}).truth_value, U
        )
        self.assertEqual(
            evaluate_rule(ast_k2, {"a": U, "b": U, "c": F}).truth_value, U
        )
        self.assertEqual(
            evaluate_rule(ast_k3, {"a": T, "b": T, "c": U}).truth_value, U
        )

        # Quorum FALSE when T + U < k (even if remaining UNKNOWN become TRUE)
        self.assertEqual(
            evaluate_rule(ast_k2, {"a": T, "b": F, "c": F}).truth_value, F
        )
        self.assertEqual(
            evaluate_rule(ast_k2, {"a": U, "b": F, "c": F}).truth_value, F
        )
        self.assertEqual(
            evaluate_rule(ast_k3, {"a": T, "b": T, "c": F}).truth_value, F
        )
        self.assertEqual(
            evaluate_rule(ast_k1, {"a": F, "b": F, "c": F}).truth_value, F
        )


class TestExpressionEvaluationAndDiagnostics(unittest.TestCase):
    """Test AST expression evaluation, state mapping, and factual diagnostics."""

    def test_single_dataset_reference(self) -> None:
        ast = parse_rule("ratings")
        self.assertEqual(evaluate_rule(ast, {"ratings": T}).truth_value, T)
        self.assertEqual(evaluate_rule(ast, {"ratings": F}).truth_value, F)
        self.assertEqual(evaluate_rule(ast, {"ratings": U}).truth_value, U)
        self.assertEqual(evaluate_rule(ast, {}).truth_value, U)

    def test_nested_and_or_parenthesized_and_short_circuit(self) -> None:
        ast = parse_rule("(ratings AND users) OR watch_history")

        # Short-circuit satisfaction when watch_history=TRUE even while branch 1 is UNKNOWN or FALSE
        res_branch2 = evaluate_rule(
            ast, {"ratings": U, "users": U, "watch_history": T}
        )
        self.assertEqual(res_branch2.truth_value, T)
        self.assertTrue(res_branch2.is_satisfied())

        res_mixed = evaluate_rule(
            ast, {"ratings": F, "users": T, "watch_history": T}
        )
        self.assertEqual(res_mixed.truth_value, T)

        # Short-circuit UNKNOWN vs FALSE
        res_wait = evaluate_rule(
            ast, {"ratings": T, "users": U, "watch_history": F}
        )
        self.assertEqual(res_wait.truth_value, U)

        res_blocked = evaluate_rule(
            ast, {"ratings": F, "users": T, "watch_history": F}
        )
        self.assertEqual(res_blocked.truth_value, F)

    def test_chained_not_and_unknown_never_triggers_not(self) -> None:
        double_not = parse_rule("NOT NOT ratings")
        triple_not = parse_rule("NOT NOT NOT ratings")

        for val in (T, F, U):
            with self.subTest(val=val):
                self.assertEqual(evaluate_rule(double_not, {"ratings": val}).truth_value, val)
                self.assertEqual(
                    evaluate_rule(triple_not, {"ratings": val}).truth_value,
                    kleene_not(val),
                )

        # Crucially: NOT missing/UNKNOWN must NEVER produce TRUE
        guard_ast = parse_rule("ratings AND NOT blacklist_alert")
        res = evaluate_rule(guard_ast, {"ratings": T})
        self.assertEqual(res.truth_value, U)
        self.assertFalse(res.is_satisfied())

        res_blocked = evaluate_rule(
            guard_ast, {"ratings": T, "blacklist_alert": T}
        )
        self.assertEqual(res_blocked.truth_value, F)

        res_ok = evaluate_rule(
            guard_ast, {"ratings": T, "blacklist_alert": F}
        )
        self.assertEqual(res_ok.truth_value, T)

    def test_missing_mapping_defaults_to_unknown_and_unknown_dataset_rejected(self) -> None:
        ast = parse_rule("ratings AND users")
        res = evaluate_rule(
            ast,
            {"ratings": T, "unrelated": T},
            allowed_datasets=("ratings", "users", "watch_history"),
        )
        self.assertEqual(res.truth_value, U)
        self.assertEqual(res.referenced_datasets, ("ratings", "users"))
        self.assertEqual(res.true_datasets, ("ratings",))
        self.assertEqual(res.unknown_datasets, ("users",))

        bad_ast = parse_rule("ratings AND ghost")
        with self.assertRaises(RuleValidationError) as ctx:
            evaluate_rule(bad_ast, {"ratings": T}, allowed_datasets=("ratings", "users"))
        self.assertEqual(ctx.exception.code, ERR_GRAM_001)

    def test_dataset_state_to_truth_value_mapping(self) -> None:
        self.assertEqual(dataset_state_to_truth_value(None), U)
        self.assertEqual(
            dataset_state_to_truth_value(
                DatasetState(dataset_name="ratings", status=STATUS_MISSING)
            ),
            U,
        )
        self.assertEqual(
            dataset_state_to_truth_value(
                DatasetState(dataset_name="ratings", status=STATUS_READY, version="v1")
            ),
            T,
        )
        self.assertEqual(
            dataset_state_to_truth_value(
                DatasetState(dataset_name="ratings", status="CORRUPTED")
            ),
            F,
        )
        self.assertEqual(
            dataset_state_to_truth_value(
                DatasetState(dataset_name="ratings", status="FAILED")
            ),
            F,
        )
        with self.assertRaises(RuleEvaluationError):
            dataset_state_to_truth_value(
                DatasetState(dataset_name="ratings", status="EXPIRED_STALE")
            )

    def test_evaluate_config_rule_and_factual_diagnostics(self) -> None:
        cfg = PipelineConfig(
            pipeline_name="movie_analytics",
            required_datasets=frozenset(["ratings", "users", "watch_history"]),
            condition_rule="ANY(ratings, users)",
        )
        states = {
            "ratings": DatasetState("ratings", STATUS_READY, version="v1"),
            "users": DatasetState("users", STATUS_MISSING),
            "watch_history": DatasetState("watch_history", STATUS_READY, version="v1"),
        }
        res = evaluate_config_rule(cfg, states)
        self.assertIsInstance(res, RuleEvaluationResult)
        self.assertEqual(res.truth_value, T)
        self.assertEqual(res.referenced_datasets, ("ratings", "users"))
        self.assertEqual(res.true_datasets, ("ratings",))
        self.assertEqual(res.false_datasets, ())
        self.assertEqual(res.unknown_datasets, ("users",))
        self.assertNotIn("watch_history", res.referenced_datasets)
        self.assertNotIn("missing", res.diagnostic_summary.lower())

        # NOT case: factual summary must not claim 'blocker' is a missing dataset
        not_cfg = PipelineConfig(
            pipeline_name="guarded",
            required_datasets=frozenset(["ratings", "blocker"]),
            condition_rule="ratings AND NOT blocker",
        )
        not_res = evaluate_config_rule(
            not_cfg,
            {
                "ratings": DatasetState("ratings", STATUS_READY, version="v1"),
                "blocker": DatasetState("blocker", STATUS_READY, version="v1"),
            },
        )
        self.assertEqual(not_res.truth_value, F)
        self.assertEqual(not_res.true_datasets, ("blocker", "ratings"))
        self.assertEqual(not_res.false_datasets, ())
        self.assertEqual(not_res.unknown_datasets, ())
        self.assertNotIn("missing", not_res.diagnostic_summary.lower())


class TestValidationAndRobustness(unittest.TestCase):
    """Validation, immutability, determinism, and deep/long AST stress tests."""

    def test_rejects_unsupported_ast_nodes(self) -> None:
        class CustomFakeNode:
            pass

        with self.assertRaises(RuleEvaluationError):
            evaluate_rule(CustomFakeNode(), {})  # type: ignore[arg-type]

        bad_nested = AndNode(DatasetNode("a"), CustomFakeNode())  # type: ignore[arg-type]
        with self.assertRaises(RuleEvaluationError):
            evaluate_rule(bad_nested, {"a": T})

    def test_rejects_invalid_truth_value_inputs(self) -> None:
        ast = parse_rule("a AND b")
        with self.assertRaises(RuleEvaluationError):
            evaluate_rule(ast, "not a mapping")  # type: ignore[arg-type]
        with self.assertRaises(RuleEvaluationError):
            evaluate_rule(ast, {"a": True, "b": False})  # type: ignore[dict-item]
        with self.assertRaises(RuleEvaluationError):
            evaluate_rule(ast, {"a": "TRUE", "b": T})  # type: ignore[dict-item]
        with self.assertRaises(RuleEvaluationError):
            kleene_and(True, T)  # type: ignore[arg-type]
        with self.assertRaises(RuleEvaluationError):
            kleene_or(U, None)  # type: ignore[arg-type]
        with self.assertRaises(RuleEvaluationError):
            kleene_not("FALSE")  # type: ignore[arg-type]

    def test_rejects_invalid_manually_constructed_combinator_nodes(self) -> None:
        with self.assertRaises(RuleValidationError) as ctx1:
            evaluate_rule(AllNode(()), {})
        self.assertEqual(ctx1.exception.code, ERR_GRAM_002)

        with self.assertRaises(RuleValidationError) as ctx2:
            evaluate_rule(AnyNode(("a", "a")), {"a": T})
        self.assertEqual(ctx2.exception.code, ERR_GRAM_006)

        with self.assertRaises(RuleValidationError) as ctx3:
            evaluate_rule(AtLeastNode(0, ("a", "b")), {"a": T, "b": T})
        self.assertEqual(ctx3.exception.code, ERR_GRAM_003)

        with self.assertRaises(RuleValidationError) as ctx4:
            evaluate_rule(AtLeastNode(True, ("a", "b")), {"a": T, "b": T})  # type: ignore[arg-type]
        self.assertEqual(ctx4.exception.code, ERR_GRAM_003)

        with self.assertRaises(RuleValidationError) as ctx5:
            evaluate_rule(AtLeastNode(3, ("a", "b")), {"a": T, "b": T})
        self.assertEqual(ctx5.exception.code, ERR_GRAM_004)

    def test_deterministic_and_non_mutating(self) -> None:
        ast = parse_rule("AT_LEAST(2, ratings, users, watch_history) AND NOT alert")
        ast_before = copy.deepcopy(ast)
        truths: Dict[str, TruthValue] = {
            "ratings": T,
            "users": U,
            "watch_history": T,
            "alert": F,
        }
        truths_before = dict(truths)

        r1 = evaluate_rule(ast, truths)
        r2 = evaluate_rule(ast, truths)
        self.assertEqual(r1, r2)
        self.assertEqual(ast, ast_before)
        self.assertEqual(truths, truths_before)

        cfg = PipelineConfig(
            pipeline_name="movie",
            required_datasets=frozenset(["ratings", "users"]),
            condition_rule="ratings AND users",
        )
        states = {
            "ratings": DatasetState("ratings", STATUS_READY, version="v1"),
            "users": DatasetState("users", STATUS_MISSING),
        }
        states_snapshot = {k: v.to_dict() for k, v in states.items()}
        evaluate_config_rule(cfg, states)
        self.assertEqual({k: v.to_dict() for k, v in states.items()}, states_snapshot)

    def test_long_flat_and_or_chains_evaluate_without_recursion_error(self) -> None:
        names = [f"ds_{i}" for i in range(2000)]
        and_expr = " AND ".join(names)
        and_ast = parse_rule(and_expr)
        self.assertEqual(len(collect_datasets(and_ast)), 2000)

        truths_all_true = {name: T for name in names}
        self.assertEqual(evaluate_rule(and_ast, truths_all_true).truth_value, T)

        truths_last_false = dict(truths_all_true)
        truths_last_false["ds_1999"] = F
        self.assertEqual(evaluate_rule(and_ast, truths_last_false).truth_value, F)

        or_expr = " OR ".join(names)
        or_ast = parse_rule(or_expr)
        self.assertEqual(evaluate_rule(or_ast, {"ds_1999": T}).truth_value, T)

    def test_deeply_nested_parser_protection_and_iterative_manual_deep_ast(self) -> None:
        deep_expr = "(" * 200 + "ratings" + ")" * 200
        with self.assertRaises(RuleSyntaxError) as ctx:
            parse_rule(deep_expr, max_depth=64)
        self.assertEqual(ctx.exception.code, ERR_GRAM_010)

        # Manually constructed deep AST (1500 nested NOTs) must still evaluate safely
        node: object = DatasetNode("ratings")
        for _ in range(1500):
            node = NotNode(node)  # type: ignore[arg-type]
        self.assertEqual(collect_datasets(node), frozenset({"ratings"}))  # type: ignore[arg-type]
        self.assertEqual(evaluate_rule(node, {"ratings": T}).truth_value, T)  # type: ignore[arg-type]
        self.assertEqual(evaluate_rule(node, {"ratings": U}).truth_value, U)  # type: ignore[arg-type]


if __name__ == "__main__":
    unittest.main()

