"""Tokenizer (lexer) for the DEAI-05 condition rule language."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Dict, FrozenSet, List

from src.engine.grammar.errors import ERR_GRAM_009, RuleLexError


class TokenType(str, Enum):
    """Token categories produced by the rule lexer."""

    IDENTIFIER = "IDENTIFIER"
    INTEGER = "INTEGER"
    ALL = "ALL"
    ANY = "ANY"
    AT_LEAST = "AT_LEAST"
    AND = "AND"
    OR = "OR"
    NOT = "NOT"
    LPAREN = "LPAREN"
    RPAREN = "RPAREN"
    COMMA = "COMMA"
    EOF = "EOF"


RESERVED_KEYWORDS: FrozenSet[str] = frozenset(
    {"ALL", "ANY", "AT_LEAST", "AND", "OR", "NOT"}
)

_KEYWORD_TOKEN_TYPES: Dict[str, TokenType] = {
    "ALL": TokenType.ALL,
    "ANY": TokenType.ANY,
    "AT_LEAST": TokenType.AT_LEAST,
    "AND": TokenType.AND,
    "OR": TokenType.OR,
    "NOT": TokenType.NOT,
}

_PUNCTUATION_TOKENS: Dict[str, TokenType] = {
    "(": TokenType.LPAREN,
    ")": TokenType.RPAREN,
    ",": TokenType.COMMA,
}


@dataclass(frozen=True)
class Token:
    """Immutable lexical token with 1-based line/column and 0-based offset."""

    type: TokenType
    value: str
    line: int
    column: int
    position: int


def _is_ident_start(ch: str) -> bool:
    return ("a" <= ch <= "z") or ("A" <= ch <= "Z") or ch == "_"


def _is_ident_part(ch: str) -> bool:
    return _is_ident_start(ch) or ("0" <= ch <= "9")


def _is_ascii_digit(ch: str) -> bool:
    return "0" <= ch <= "9"


def tokenize(rule_text: str) -> List[Token]:
    """Convert raw rule text into a deterministic sequence of tokens ending in EOF."""
    if not isinstance(rule_text, str):
        raise RuleLexError(
            ERR_GRAM_009,
            f"Rule expression must be a string, got {type(rule_text).__name__}.",
            line=1,
            column=1,
            position=0,
        )

    tokens: List[Token] = []
    length = len(rule_text)
    pos = 0
    line = 1
    col = 1

    while pos < length:
        ch = rule_text[pos]

        if ch in " \t\r\n":
            if ch == "\n":
                line += 1
                col = 1
            else:
                col += 1
            pos += 1
            continue

        punct_type = _PUNCTUATION_TOKENS.get(ch)
        if punct_type is not None:
            tokens.append(
                Token(
                    type=punct_type,
                    value=ch,
                    line=line,
                    column=col,
                    position=pos,
                )
            )
            pos += 1
            col += 1
            continue

        if _is_ident_start(ch):
            start_pos = pos
            start_col = col
            while pos < length and _is_ident_part(rule_text[pos]):
                pos += 1
                col += 1
            lexeme = rule_text[start_pos:pos]
            token_type = _KEYWORD_TOKEN_TYPES.get(lexeme, TokenType.IDENTIFIER)
            tokens.append(
                Token(
                    type=token_type,
                    value=lexeme,
                    line=line,
                    column=start_col,
                    position=start_pos,
                )
            )
            continue

        if _is_ascii_digit(ch):
            start_pos = pos
            start_col = col
            while pos < length and _is_ascii_digit(rule_text[pos]):
                pos += 1
                col += 1
            if pos < length and _is_ident_start(rule_text[pos]):
                bad_end = pos
                while bad_end < length and _is_ident_part(rule_text[bad_end]):
                    bad_end += 1
                bad_lexeme = rule_text[start_pos:bad_end]
                raise RuleLexError(
                    ERR_GRAM_009,
                    f"Malformed numeric/identifier token '{bad_lexeme}'.",
                    line=line,
                    column=start_col,
                    position=start_pos,
                )
            lexeme = rule_text[start_pos:pos]
            tokens.append(
                Token(
                    type=TokenType.INTEGER,
                    value=lexeme,
                    line=line,
                    column=start_col,
                    position=start_pos,
                )
            )
            continue

        raise RuleLexError(
            ERR_GRAM_009,
            f"Unsupported character {ch!r} in rule expression.",
            line=line,
            column=col,
            position=pos,
        )

    tokens.append(
        Token(
            type=TokenType.EOF,
            value="",
            line=line,
            column=col,
            position=pos,
        )
    )
    return tokens


__all__ = [
    "RESERVED_KEYWORDS",
    "Token",
    "TokenType",
    "tokenize",
]

