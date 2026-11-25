"""
Unit tests for the condition rule AST and recursive-descent parser
(src/engine/grammar/ast.py and src/engine/grammar/parser.py).

Covers:
- Parsing single dataset references, ALL, ANY, AT_LEAST, AND, OR, NOT, parentheses.
- Operator precedence (NOT > AND > OR) and left-associativity.
- Independently specified AST structural equality and operand ordering.
- Full syntax and semantic validation (ERR_GRAM_001..ERR_GRAM_010).
- Recursion depth protection on excessively nested malformed rules.
- Preservation of existing PipelineConfig, condition_engine, oracle, and benchmarks.
"""

import unittest

from src.baselines.oracle import oracle_evaluate_all
from src.engine.condition_engine import UnsupportedConditionError, evaluate_condition
from src.engine.grammar import (
    AllNode,
    AndNode,
    AnyNode,
    AtLeastNode,
    DatasetNode,
    NotNode,
    OrNode,
    RuleGrammarError,
    RuleLexError,
    RuleSyntaxError,
    RuleValidationError,
    collect_datasets,
    parse_rule,
    validate_rule_datasets,
)
from src.engine.grammar.errors import (
    ERR_GRAM_001,
    ERR_GRAM_002,
    ERR_GRAM_003,
    ERR_GRAM_004,
    ERR_GRAM_005,
    ERR_GRAM_006,
    ERR_GRAM_007,
    ERR_GRAM_008,
    ERR_GRAM_009,
    ERR_GRAM_010,
)
from src.models.dataset_state import DatasetState, STATUS_READY
from src.models.pipeline_config import PipelineConfig
from src.models.pipeline_decision import VERDICT_TRIGGERED


class TestRuleParserValidExpressions(unittest.TestCase):
    """Test parsing of valid expressions against independently constructed ASTs."""

    def test_single_dataset_reference(self) -> None:
        ast = parse_rule("ratings")
        self.assertEqual(ast, DatasetNode("ratings"))
        self.assertEqual(collect_datasets(ast), frozenset({"ratings"}))

    def test_all_combinator(self) -> None:
        ast = parse_rule("ALL(ratings, users, watch_history)")
        expected = AllNode(("ratings", "users", "watch_history"))
        self.assertEqual(ast, expected)
        # Operand order is preserved
        self.assertNotEqual(ast, AllNode(("users", "ratings", "watch_history")))

    def test_any_combinator(self) -> None:
        ast = parse_rule("ANY(ratings, users)")
        self.assertEqual(ast, AnyNode(("ratings", "users")))

    def test_at_least_combinator(self) -> None:
        ast = parse_rule("AT_LEAST(2, ratings, users, watch_history)")
        expected = AtLeastNode(2, ("ratings", "users", "watch_history"))
        self.assertEqual(ast, expected)

    def test_simple_and_or_not(self) -> None:
        self.assertEqual(
            parse_rule("ratings AND users"),
            AndNode(DatasetNode("ratings"), DatasetNode("users")),
        )
        self.assertEqual(
            parse_rule("(ratings AND users) OR watch_history"),
            OrNode(
                AndNode(DatasetNode("ratings"), DatasetNode("users")),
                DatasetNode("watch_history"),
            ),
        )
        self.assertEqual(parse_rule("NOT ratings"), NotNode(DatasetNode("ratings")))

    def test_chained_not_and_parenthesized_not(self) -> None:
        self.assertEqual(
            parse_rule("NOT NOT ratings"),
            NotNode(NotNode(DatasetNode("ratings"))),
        )
        self.assertEqual(
            parse_rule("NOT (a AND b)"),
            NotNode(AndNode(DatasetNode("a"), DatasetNode("b"))),
        )

    def test_operator_precedence_not_gt_and_gt_or(self) -> None:
        # a OR b AND c -> OR(a, AND(b, c))
        self.assertEqual(
            parse_rule("a OR b AND c"),
            OrNode(DatasetNode("a"), AndNode(DatasetNode("b"), DatasetNode("c"))),
        )
        # ratings OR users AND watch_history
        self.assertEqual(
            parse_rule("ratings OR users AND watch_history"),
            OrNode(
                DatasetNode("ratings"),
                AndNode(DatasetNode("users"), DatasetNode("watch_history")),
            ),
        )
        # NOT a AND b OR c -> OR(AND(NOT(a), b), c)
        self.assertEqual(
            parse_rule("NOT a AND b OR c"),
            OrNode(
                AndNode(NotNode(DatasetNode("a")), DatasetNode("b")),
                DatasetNode("c"),
            ),
        )

    def test_parentheses_override_precedence(self) -> None:
        # (a OR b) AND c -> AND(OR(a, b), c)
        self.assertEqual(
            parse_rule("(a OR b) AND c"),
            AndNode(OrNode(DatasetNode("a"), DatasetNode("b")), DatasetNode("c")),
        )

    def test_left_associativity_for_and_and_or(self) -> None:
        self.assertEqual(
            parse_rule("a AND b AND c"),
            AndNode(AndNode(DatasetNode("a"), DatasetNode("b")), DatasetNode("c")),
        )
        self.assertEqual(
            parse_rule("a OR b OR c"),
            OrNode(OrNode(DatasetNode("a"), DatasetNode("b")), DatasetNode("c")),
        )

    def test_combinators_combined_with_boolean_operators(self) -> None:
        expr = "ALL(a, b) AND (ANY(c, d) OR NOT AT_LEAST(1, e, f))"
        expected = AndNode(
            AllNode(("a", "b")),
            OrNode(
                AnyNode(("c", "d")),
                NotNode(AtLeastNode(1, ("e", "f"))),
            ),
        )
        self.assertEqual(parse_rule(expr), expected)

    def test_same_dataset_allowed_across_separate_boolean_branches(self) -> None:
        ast = parse_rule("(a AND b) OR (a AND c)")
        self.assertEqual(
            ast,
            OrNode(
                AndNode(DatasetNode("a"), DatasetNode("b")),
                AndNode(DatasetNode("a"), DatasetNode("c")),
            ),
        )
        self.assertEqual(collect_datasets(ast), frozenset({"a", "b", "c"}))

    def test_deterministic_ast_equality_and_immutability(self) -> None:
        ast1 = parse_rule("(ratings AND users) OR watch_history")
        ast2 = parse_rule("(ratings AND users) OR watch_history")
        self.assertEqual(ast1, ast2)
        self.assertEqual(hash(ast1), hash(ast2))
        with self.assertRaises(AttributeError):
            ast1.left = DatasetNode("tampered")  # type: ignore[misc]


class TestRuleParserValidationErrors(unittest.TestCase):
    """Test comprehensive syntax and semantic error detection."""

    def test_empty_and_whitespace_rules_rejected(self) -> None:
        for bad in ("", "   ", "\n\t"):
            with self.subTest(rule=repr(bad)):
                with self.assertRaises(RuleSyntaxError) as ctx:
                    parse_rule(bad)
                self.assertEqual(ctx.exception.code, ERR_GRAM_009)

    def test_missing_operands_and_consecutive_operators(self) -> None:
        with self.assertRaises(RuleSyntaxError) as ctx1:
            parse_rule("ratings AND AND users")
        self.assertEqual(ctx1.exception.code, ERR_GRAM_007)

        with self.assertRaises(RuleSyntaxError) as ctx2:
            parse_rule("AND users")
        self.assertEqual(ctx2.exception.code, ERR_GRAM_007)

        for dangling in ("ratings AND", "ratings OR", "NOT"):
            with self.subTest(rule=dangling):
                with self.assertRaises(RuleSyntaxError) as ctx:
                    parse_rule(dangling)
                self.assertEqual(ctx.exception.code, ERR_GRAM_008)

    def test_unbalanced_parentheses(self) -> None:
        for bad in ("(ratings AND users", "ratings AND users)", "((a)", "()"):
            with self.subTest(rule=bad):
                with self.assertRaises(RuleSyntaxError) as ctx:
                    parse_rule(bad)
                self.assertIn(ctx.exception.code, (ERR_GRAM_005, ERR_GRAM_007))

    def test_unexpected_trailing_tokens_and_invalid_operators(self) -> None:
        for bad in ("ratings users", "ratings and users", "ALL(a, b) c", "ALL"):
            with self.subTest(rule=bad):
                with self.assertRaises(RuleSyntaxError):
                    parse_rule(bad)

    def test_empty_combinator_argument_lists(self) -> None:
        for bad in ("ALL()", "ANY()", "AT_LEAST()", "AT_LEAST(2)", "AT_LEAST(2, )"):
            with self.subTest(rule=bad):
                with self.assertRaises(RuleSyntaxError) as ctx:
                    parse_rule(bad)
                self.assertEqual(ctx.exception.code, ERR_GRAM_002)

    def test_missing_or_trailing_commas_in_combinators(self) -> None:
        for bad in ("ALL(a b)", "ALL(a, )", "ANY(a, b, )", "AT_LEAST(2 a, b)"):
            with self.subTest(rule=bad):
                with self.assertRaises(RuleSyntaxError):
                    parse_rule(bad)

    def test_invalid_combinator_arguments(self) -> None:
        for bad in ("ALL(a AND b)", "ANY(1, b)", "ALL((a))", "AT_LEAST(1, NOT a)"):
            with self.subTest(rule=bad):
                with self.assertRaises(RuleSyntaxError):
                    parse_rule(bad)

    def test_invalid_quorum_thresholds(self) -> None:
        # k <= 0
        with self.assertRaises(RuleValidationError) as ctx_zero:
            parse_rule("AT_LEAST(0, ratings, users)")
        self.assertEqual(ctx_zero.exception.code, ERR_GRAM_003)

        # Missing or non-integer threshold
        with self.assertRaises(RuleValidationError) as ctx_type:
            parse_rule("AT_LEAST(ratings, users)")
        self.assertEqual(ctx_type.exception.code, ERR_GRAM_003)

        # k > N
        with self.assertRaises(RuleValidationError) as ctx_gt:
            parse_rule("AT_LEAST(4, ratings, users, watch_history)")
        self.assertEqual(ctx_gt.exception.code, ERR_GRAM_004)

    def test_duplicate_dataset_references_in_combinators(self) -> None:
        for bad in (
            "ALL(ratings, users, ratings)",
            "ANY(users, users)",
            "AT_LEAST(2, ratings, users, ratings)",
        ):
            with self.subTest(rule=bad):
                with self.assertRaises(RuleValidationError) as ctx:
                    parse_rule(bad)
                self.assertEqual(ctx.exception.code, ERR_GRAM_006)

    def test_dataset_validation_against_arbitrary_configured_sets(self) -> None:
        allowed_banking = frozenset({"customers", "accounts", "transactions"})
        ast = parse_rule("customers AND (accounts OR transactions)", allowed_datasets=allowed_banking)
        self.assertEqual(
            collect_datasets(ast),
            frozenset({"customers", "accounts", "transactions"}),
        )

        # Unknown dataset rejected with ERR_GRAM_001
        with self.assertRaises(RuleValidationError) as ctx:
            parse_rule("ratings AND non_existent_table", allowed_datasets={"ratings", "users"})
        self.assertEqual(ctx.exception.code, ERR_GRAM_001)
        self.assertIn("non_existent_table", str(ctx.exception))

        # Empty allowed set still validates (does not silently skip)
        with self.assertRaises(RuleValidationError) as ctx_empty:
            validate_rule_datasets(parse_rule("ratings"), frozenset())
        self.assertEqual(ctx_empty.exception.code, ERR_GRAM_001)

    def test_deeply_nested_input_fails_with_controlled_error(self) -> None:
        deep_expr = "(" * 200 + "ratings" + ")" * 200
        with self.assertRaises(RuleSyntaxError) as ctx:
            parse_rule(deep_expr, max_depth=64)
        self.assertEqual(ctx.exception.code, ERR_GRAM_010)
        self.assertIsInstance(ctx.exception, RuleGrammarError)


class TestCompatibilityWithExistingAllEngine(unittest.TestCase):
    """Ensure existing ALL-only runtime behavior remains completely unchanged."""

    def test_existing_all_engine_and_unsupported_error_preserved(self) -> None:
        cfg_all = PipelineConfig(
            pipeline_name="movie_analytics",
            required_datasets=frozenset({"ratings", "users", "watch_history"}),
            trigger_condition="ALL",
        )
        states = {
            name: DatasetState(name, STATUS_READY, "v1", "2025-01-01T00:00:00+00:00")
            for name in cfg_all.required_datasets
        }
        decision = evaluate_condition(cfg_all, states)
        oracle = oracle_evaluate_all(cfg_all, states)
        self.assertEqual(decision.verdict, VERDICT_TRIGGERED)
        self.assertEqual(decision.verdict, oracle.verdict)

        cfg_any = PipelineConfig(
            pipeline_name="future_pipe",
            required_datasets=frozenset({"ratings", "users"}),
            trigger_condition="ANY",
        )
        with self.assertRaises(UnsupportedConditionError):
            evaluate_condition(cfg_any, states)


if __name__ == "__main__":
    unittest.main()

