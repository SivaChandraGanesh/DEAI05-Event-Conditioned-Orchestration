"""
Unit tests for the condition rule lexer (src/engine/grammar/lexer.py).

Covers:
- Valid dataset identifiers and case-sensitive reserved keywords.
- Whitespace handling (spaces, tabs, newlines).
- Integer literals for quorum thresholds.
- Grouping and comma punctuation.
- Rejection of unsupported characters and malformed numeric identifiers.
- Line, column, and character offset tracking.
- End-of-input token handling.
"""

import unittest

from src.engine.grammar.errors import ERR_GRAM_009, RuleGrammarError, RuleLexError
from src.engine.grammar.lexer import RESERVED_KEYWORDS, Token, TokenType, tokenize


class TestRuleLexerValidTokens(unittest.TestCase):
    """Test deterministic tokenization of valid rule expressions."""

    def test_single_identifier_and_eof(self) -> None:
        tokens = tokenize("ratings")
        self.assertEqual(
            tokens,
            [
                Token(TokenType.IDENTIFIER, "ratings", line=1, column=1, position=0),
                Token(TokenType.EOF, "", line=1, column=8, position=7),
            ],
        )

    def test_reserved_keywords_are_distinct_from_identifiers(self) -> None:
        self.assertEqual(
            RESERVED_KEYWORDS,
            frozenset({"ALL", "ANY", "AT_LEAST", "AND", "OR", "NOT"}),
        )
        tokens = tokenize("ALL ANY AT_LEAST AND OR NOT all_data or_feed")
        self.assertEqual(
            [t.type for t in tokens],
            [
                TokenType.ALL,
                TokenType.ANY,
                TokenType.AT_LEAST,
                TokenType.AND,
                TokenType.OR,
                TokenType.NOT,
                TokenType.IDENTIFIER,
                TokenType.IDENTIFIER,
                TokenType.EOF,
            ],
        )

    def test_keyword_case_sensitivity(self) -> None:
        """Lowercase or mixed-case variants are identifiers, not reserved keywords."""
        tokens = tokenize("and or not all any at_least")
        for tok in tokens[:-1]:
            self.assertEqual(tok.type, TokenType.IDENTIFIER)

    def test_identifiers_with_underscores_and_digits(self) -> None:
        tokens = tokenize("_raw_events feed_01 UserProfiles2")
        self.assertEqual(
            [(t.type, t.value) for t in tokens],
            [
                (TokenType.IDENTIFIER, "_raw_events"),
                (TokenType.IDENTIFIER, "feed_01"),
                (TokenType.IDENTIFIER, "UserProfiles2"),
                (TokenType.EOF, ""),
            ],
        )

    def test_integer_literals_and_punctuation(self) -> None:
        tokens = tokenize("AT_LEAST(2, ds_a, ds_b)")
        self.assertEqual(
            [(t.type, t.value) for t in tokens],
            [
                (TokenType.AT_LEAST, "AT_LEAST"),
                (TokenType.LPAREN, "("),
                (TokenType.INTEGER, "2"),
                (TokenType.COMMA, ","),
                (TokenType.IDENTIFIER, "ds_a"),
                (TokenType.COMMA, ","),
                (TokenType.IDENTIFIER, "ds_b"),
                (TokenType.RPAREN, ")"),
                (TokenType.EOF, ""),
            ],
        )

    def test_whitespace_and_multiline_positions(self) -> None:
        text = "ratings\n  AND\t(users OR watch_history)"
        tokens = tokenize(text)
        positions = [(t.type, t.value, t.line, t.column) for t in tokens]
        self.assertEqual(
            positions,
            [
                (TokenType.IDENTIFIER, "ratings", 1, 1),
                (TokenType.AND, "AND", 2, 3),
                (TokenType.LPAREN, "(", 2, 7),
                (TokenType.IDENTIFIER, "users", 2, 8),
                (TokenType.OR, "OR", 2, 14),
                (TokenType.IDENTIFIER, "watch_history", 2, 17),
                (TokenType.RPAREN, ")", 2, 30),
                (TokenType.EOF, "", 2, 31),
            ],
        )

    def test_empty_or_whitespace_only_emits_eof_only(self) -> None:
        self.assertEqual(
            tokenize(""),
            [Token(TokenType.EOF, "", line=1, column=1, position=0)],
        )
        self.assertEqual(
            tokenize("   \n\t "),
            [Token(TokenType.EOF, "", line=2, column=3, position=6)],
        )

    def test_deterministic_token_output(self) -> None:
        expr = "(a AND b) OR AT_LEAST(2, c, d, e)"
        self.assertEqual(tokenize(expr), tokenize(expr))


class TestRuleLexerErrors(unittest.TestCase):
    """Test error reporting on invalid characters and malformed tokens."""

    def test_unsupported_characters_raise_lex_error_with_position(self) -> None:
        for bad_expr, bad_char, expected_col in [
            ("a & b", "&", 3),
            ("a | b", "|", 3),
            ("a == b", "=", 3),
            ("AT_LEAST(-1, a, b)", "-", 10),
            ("a + b", "+", 3),
            ("a; DROP TABLE", ";", 2),
        ]:
            with self.subTest(expr=bad_expr):
                with self.assertRaises(RuleLexError) as ctx:
                    tokenize(bad_expr)
                self.assertIsInstance(ctx.exception, RuleGrammarError)
                self.assertEqual(ctx.exception.code, ERR_GRAM_009)
                self.assertEqual(ctx.exception.line, 1)
                self.assertEqual(ctx.exception.column, expected_col)
                self.assertIn(bad_char, str(ctx.exception))

    def test_malformed_numeric_identifier_rejected(self) -> None:
        with self.assertRaises(RuleLexError) as ctx:
            tokenize("123abc AND users")
        self.assertEqual(ctx.exception.code, ERR_GRAM_009)
        self.assertEqual(ctx.exception.column, 1)

    def test_non_string_input_rejected(self) -> None:
        with self.assertRaises(RuleLexError) as ctx:
            tokenize(None)  # type: ignore[arg-type]
        self.assertEqual(ctx.exception.code, ERR_GRAM_009)


if __name__ == "__main__":
    unittest.main()

