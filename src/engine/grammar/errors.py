"""Structured error types and error codes for the DEAI-05 rule grammar."""

from __future__ import annotations

ERR_GRAM_001 = "ERR_GRAM_001"
ERR_GRAM_002 = "ERR_GRAM_002"
ERR_GRAM_003 = "ERR_GRAM_003"
ERR_GRAM_004 = "ERR_GRAM_004"
ERR_GRAM_005 = "ERR_GRAM_005"
ERR_GRAM_006 = "ERR_GRAM_006"
ERR_GRAM_007 = "ERR_GRAM_007"
ERR_GRAM_008 = "ERR_GRAM_008"
ERR_GRAM_009 = "ERR_GRAM_009"
ERR_GRAM_010 = "ERR_GRAM_010"


class RuleGrammarError(ValueError):
    """Base exception for lexical, syntax, and static validation errors in rules."""

    def __init__(
        self,
        code: str,
        message: str,
        *,
        line: int = 1,
        column: int = 1,
        position: int = 0,
    ) -> None:
        self.code = code
        self.message = message
        self.line = line
        self.column = column
        self.position = position
        super().__init__(f"[{code}] {message} (line {line}, column {column})")


class RuleLexError(RuleGrammarError):
    """Raised when rule text contains unsupported characters or malformed tokens."""


class RuleSyntaxError(RuleGrammarError):
    """Raised when a token stream violates the condition rule grammar."""


class RuleValidationError(RuleGrammarError):
    """Raised when a parsed rule violates static semantic constraints."""


__all__ = [
    "ERR_GRAM_001",
    "ERR_GRAM_002",
    "ERR_GRAM_003",
    "ERR_GRAM_004",
    "ERR_GRAM_005",
    "ERR_GRAM_006",
    "ERR_GRAM_007",
    "ERR_GRAM_008",
    "ERR_GRAM_009",
    "ERR_GRAM_010",
    "RuleGrammarError",
    "RuleLexError",
    "RuleSyntaxError",
    "RuleValidationError",
]

