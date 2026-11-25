"""Recursive-descent parser and static validator for DEAI-05 condition rules."""

from __future__ import annotations

from typing import Iterable, List, Optional, Sequence, Set, Tuple

from src.engine.grammar.ast import (
    AllNode,
    AndNode,
    AnyNode,
    AtLeastNode,
    DatasetNode,
    NotNode,
    OrNode,
    RuleNode,
    collect_datasets,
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
    RuleSyntaxError,
    RuleValidationError,
)
from src.engine.grammar.lexer import Token, TokenType, tokenize

DEFAULT_MAX_DEPTH: int = 128


def validate_rule_datasets(node: RuleNode, allowed_datasets: Iterable[str]) -> None:
    """Verify that every dataset referenced in ``node`` belongs to ``allowed_datasets``."""
    allowed: Set[str] = set(allowed_datasets)
    referenced = collect_datasets(node)
    unknown = sorted(referenced - allowed)
    if unknown:
        unknown_list = ", ".join(unknown)
        raise RuleValidationError(
            ERR_GRAM_001,
            f"Unknown dataset reference(s): {unknown_list}.",
        )


class RuleParser:
    """Recursive-descent parser producing immutable AST nodes with bounded depth."""

    def __init__(self, tokens: Sequence[Token], *, max_depth: int = DEFAULT_MAX_DEPTH) -> None:
        if max_depth < 1:
            raise ValueError("max_depth must be at least 1.")
        self._tokens = tokens
        self._index = 0
        self._depth = 0
        self._max_depth = max_depth

    def _current(self) -> Token:
        return self._tokens[self._index]

    def _advance(self) -> Token:
        tok = self._tokens[self._index]
        if tok.type != TokenType.EOF:
            self._index += 1
        return tok

    def _enter_depth(self, tok: Token) -> None:
        self._depth += 1
        if self._depth > self._max_depth:
            raise RuleSyntaxError(
                ERR_GRAM_010,
                f"Rule nesting depth exceeds maximum allowed limit of {self._max_depth}.",
                line=tok.line,
                column=tok.column,
                position=tok.position,
            )

    def _exit_depth(self) -> None:
        self._depth -= 1

    def parse(self) -> RuleNode:
        """Parse the full token stream into a single root ``RuleNode``."""
        first = self._current()
        if first.type == TokenType.EOF:
            raise RuleSyntaxError(
                ERR_GRAM_009,
                "Rule expression cannot be empty.",
                line=first.line,
                column=first.column,
                position=first.position,
            )

        node = self._parse_or()
        trailing = self._current()
        if trailing.type != TokenType.EOF:
            if trailing.type == TokenType.RPAREN:
                raise RuleSyntaxError(
                    ERR_GRAM_005,
                    "Unmatched closing parenthesis ')'.",
                    line=trailing.line,
                    column=trailing.column,
                    position=trailing.position,
                )
            raise RuleSyntaxError(
                ERR_GRAM_007,
                f"Unexpected token '{trailing.value}' after complete expression.",
                line=trailing.line,
                column=trailing.column,
                position=trailing.position,
            )
        return node

    def _parse_or(self) -> RuleNode:
        left = self._parse_and()
        while self._current().type == TokenType.OR:
            self._advance()
            right = self._parse_and()
            left = OrNode(left=left, right=right)
        return left

    def _parse_and(self) -> RuleNode:
        left = self._parse_unary()
        while self._current().type == TokenType.AND:
            self._advance()
            right = self._parse_unary()
            left = AndNode(left=left, right=right)
        return left

    def _parse_unary(self) -> RuleNode:
        tok = self._current()
        if tok.type == TokenType.NOT:
            self._advance()
            self._enter_depth(tok)
            try:
                operand = self._parse_unary()
            finally:
                self._exit_depth()
            return NotNode(operand=operand)
        return self._parse_primary()

    def _parse_primary(self) -> RuleNode:
        tok = self._current()

        if tok.type == TokenType.EOF:
            raise RuleSyntaxError(
                ERR_GRAM_008,
                "Unexpected end of rule expression; expected operand.",
                line=tok.line,
                column=tok.column,
                position=tok.position,
            )

        if tok.type == TokenType.LPAREN:
            lparen = self._advance()
            if self._current().type == TokenType.RPAREN:
                rparen = self._current()
                raise RuleSyntaxError(
                    ERR_GRAM_007,
                    "Empty parenthesized group '()' is not valid.",
                    line=rparen.line,
                    column=rparen.column,
                    position=rparen.position,
                )
            self._enter_depth(lparen)
            try:
                inner = self._parse_or()
            finally:
                self._exit_depth()
            closing = self._current()
            if closing.type != TokenType.RPAREN:
                raise RuleSyntaxError(
                    ERR_GRAM_005,
                    "Unclosed '('; expected matching ')'.",
                    line=closing.line,
                    column=closing.column,
                    position=closing.position,
                )
            self._advance()
            return inner

        if tok.type == TokenType.RPAREN:
            raise RuleSyntaxError(
                ERR_GRAM_005,
                "Unexpected closing parenthesis ')'.",
                line=tok.line,
                column=tok.column,
                position=tok.position,
            )

        if tok.type == TokenType.ALL:
            kw_tok = self._advance()
            datasets = self._parse_simple_combinator_args(kw_tok.value)
            return AllNode(datasets=datasets)

        if tok.type == TokenType.ANY:
            kw_tok = self._advance()
            datasets = self._parse_simple_combinator_args(kw_tok.value)
            return AnyNode(datasets=datasets)

        if tok.type == TokenType.AT_LEAST:
            self._advance()
            return self._parse_at_least()

        if tok.type == TokenType.IDENTIFIER:
            self._advance()
            return DatasetNode(name=tok.value)

        raise RuleSyntaxError(
            ERR_GRAM_007,
            f"Unexpected token '{tok.value}' where an operand was expected.",
            line=tok.line,
            column=tok.column,
            position=tok.position,
        )

    def _expect_open_paren(self, combinator_name: str) -> None:
        tok = self._current()
        if tok.type != TokenType.LPAREN:
            raise RuleSyntaxError(
                ERR_GRAM_007,
                f"Expected '(' after '{combinator_name}'.",
                line=tok.line,
                column=tok.column,
                position=tok.position,
            )
        self._advance()

    def _parse_simple_combinator_args(self, combinator_name: str) -> Tuple[str, ...]:
        self._expect_open_paren(combinator_name)
        if self._current().type == TokenType.RPAREN:
            tok = self._current()
            raise RuleSyntaxError(
                ERR_GRAM_002,
                f"{combinator_name}() requires at least one dataset reference.",
                line=tok.line,
                column=tok.column,
                position=tok.position,
            )
        return self._parse_dataset_list(combinator_name)

    def _parse_at_least(self) -> AtLeastNode:
        self._expect_open_paren("AT_LEAST")

        first = self._current()
        if first.type == TokenType.RPAREN:
            raise RuleSyntaxError(
                ERR_GRAM_002,
                "AT_LEAST() requires a quorum threshold and at least one dataset reference.",
                line=first.line,
                column=first.column,
                position=first.position,
            )
        if first.type == TokenType.EOF:
            raise RuleSyntaxError(
                ERR_GRAM_005,
                "Unclosed '(' in AT_LEAST() expression.",
                line=first.line,
                column=first.column,
                position=first.position,
            )
        if first.type != TokenType.INTEGER:
            raise RuleValidationError(
                ERR_GRAM_003,
                f"AT_LEAST() quorum threshold must be a positive integer, got '{first.value}'.",
                line=first.line,
                column=first.column,
                position=first.position,
            )

        thresh_tok = self._advance()
        threshold = int(thresh_tok.value)

        after_thresh = self._current()
        if after_thresh.type == TokenType.RPAREN:
            raise RuleSyntaxError(
                ERR_GRAM_002,
                "AT_LEAST() requires at least one dataset reference after threshold.",
                line=after_thresh.line,
                column=after_thresh.column,
                position=after_thresh.position,
            )
        if after_thresh.type == TokenType.EOF:
            raise RuleSyntaxError(
                ERR_GRAM_005,
                "Unclosed '(' in AT_LEAST() expression.",
                line=after_thresh.line,
                column=after_thresh.column,
                position=after_thresh.position,
            )
        if after_thresh.type != TokenType.COMMA:
            raise RuleSyntaxError(
                ERR_GRAM_007,
                f"Expected ',' after AT_LEAST threshold, got '{after_thresh.value}'.",
                line=after_thresh.line,
                column=after_thresh.column,
                position=after_thresh.position,
            )
        self._advance()

        if self._current().type == TokenType.RPAREN:
            tok = self._current()
            raise RuleSyntaxError(
                ERR_GRAM_002,
                "AT_LEAST() requires at least one dataset reference after ','.",
                line=tok.line,
                column=tok.column,
                position=tok.position,
            )

        datasets = self._parse_dataset_list("AT_LEAST")

        if threshold <= 0:
            raise RuleValidationError(
                ERR_GRAM_003,
                f"AT_LEAST() quorum threshold must be >= 1, got {threshold}.",
                line=thresh_tok.line,
                column=thresh_tok.column,
                position=thresh_tok.position,
            )
        if threshold > len(datasets):
            raise RuleValidationError(
                ERR_GRAM_004,
                (
                    f"AT_LEAST() threshold {threshold} exceeds dataset count "
                    f"{len(datasets)}."
                ),
                line=thresh_tok.line,
                column=thresh_tok.column,
                position=thresh_tok.position,
            )

        return AtLeastNode(threshold=threshold, datasets=datasets)

    def _parse_dataset_list(self, combinator_name: str) -> Tuple[str, ...]:
        datasets: List[str] = []
        seen: Set[str] = set()

        while True:
            tok = self._current()
            if tok.type == TokenType.EOF:
                raise RuleSyntaxError(
                    ERR_GRAM_005,
                    f"Unclosed '(' in {combinator_name}() argument list.",
                    line=tok.line,
                    column=tok.column,
                    position=tok.position,
                )
            if tok.type != TokenType.IDENTIFIER:
                raise RuleSyntaxError(
                    ERR_GRAM_007,
                    (
                        f"Expected dataset identifier inside {combinator_name}(), "
                        f"got '{tok.value}'."
                    ),
                    line=tok.line,
                    column=tok.column,
                    position=tok.position,
                )

            ident = self._advance()
            if ident.value in seen:
                raise RuleValidationError(
                    ERR_GRAM_006,
                    f"Duplicate dataset '{ident.value}' in {combinator_name}().",
                    line=ident.line,
                    column=ident.column,
                    position=ident.position,
                )
            seen.add(ident.value)
            datasets.append(ident.value)

            sep = self._current()
            if sep.type == TokenType.COMMA:
                self._advance()
                if self._current().type == TokenType.RPAREN:
                    rparen = self._current()
                    raise RuleSyntaxError(
                        ERR_GRAM_007,
                        f"Trailing ',' in {combinator_name}() argument list.",
                        line=rparen.line,
                        column=rparen.column,
                        position=rparen.position,
                    )
                continue
            if sep.type == TokenType.RPAREN:
                self._advance()
                break
            if sep.type == TokenType.EOF:
                raise RuleSyntaxError(
                    ERR_GRAM_005,
                    f"Unclosed '(' in {combinator_name}() argument list.",
                    line=sep.line,
                    column=sep.column,
                    position=sep.position,
                )
            raise RuleSyntaxError(
                ERR_GRAM_007,
                f"Expected ',' or ')' in {combinator_name}(), got '{sep.value}'.",
                line=sep.line,
                column=sep.column,
                position=sep.position,
            )

        return tuple(datasets)


def parse_rule(
    rule_text: str,
    *,
    allowed_datasets: Optional[Iterable[str]] = None,
    max_depth: int = DEFAULT_MAX_DEPTH,
) -> RuleNode:
    """Tokenize, parse, and statically validate a condition rule expression."""
    tokens = tokenize(rule_text)
    parser = RuleParser(tokens, max_depth=max_depth)
    ast = parser.parse()
    if allowed_datasets is not None:
        validate_rule_datasets(ast, allowed_datasets)
    return ast


__all__ = [
    "DEFAULT_MAX_DEPTH",
    "RuleParser",
    "parse_rule",
    "validate_rule_datasets",
]

