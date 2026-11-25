"""Immutable Abstract Syntax Tree (AST) nodes for DEAI-05 condition rules."""

from __future__ import annotations

from dataclasses import dataclass
from typing import FrozenSet, Set, Tuple, Union


@dataclass(frozen=True)
class DatasetNode:
    """Leaf node referencing a single dataset arrival state."""

    name: str


@dataclass(frozen=True)
class AllNode:
    """Combinator node requiring all listed datasets."""

    datasets: Tuple[str, ...]


@dataclass(frozen=True)
class AnyNode:
    """Combinator node requiring at least one listed dataset."""

    datasets: Tuple[str, ...]


@dataclass(frozen=True)
class AtLeastNode:
    """Quorum combinator node requiring at least ``threshold`` listed datasets."""

    threshold: int
    datasets: Tuple[str, ...]


@dataclass(frozen=True)
class AndNode:
    """Binary logical conjunction node."""

    left: RuleNode
    right: RuleNode


@dataclass(frozen=True)
class OrNode:
    """Binary logical disjunction node."""

    left: RuleNode
    right: RuleNode


@dataclass(frozen=True)
class NotNode:
    """Unary logical negation node."""

    operand: RuleNode


RuleNode = Union[
    DatasetNode,
    AllNode,
    AnyNode,
    AtLeastNode,
    AndNode,
    OrNode,
    NotNode,
]


def collect_datasets(node: RuleNode) -> FrozenSet[str]:
    """Return the set of all unique dataset identifiers referenced in ``node``.

    Uses an explicit stack so long flat chains (e.g. 2,000+ AND/OR terms) do
    not trigger Python recursion limits.
    """
    acc: Set[str] = set()
    stack: list[RuleNode] = [node]
    while stack:
        current = stack.pop()
        if isinstance(current, DatasetNode):
            acc.add(current.name)
        elif isinstance(current, (AllNode, AnyNode, AtLeastNode)):
            acc.update(current.datasets)
        elif isinstance(current, NotNode):
            stack.append(current.operand)
        elif isinstance(current, (AndNode, OrNode)):
            stack.append(current.right)
            stack.append(current.left)
        else:
            raise TypeError(f"Unsupported AST node type: {type(current).__name__}")
    return frozenset(acc)


__all__ = [
    "AllNode",
    "AndNode",
    "AnyNode",
    "AtLeastNode",
    "DatasetNode",
    "NotNode",
    "OrNode",
    "RuleNode",
    "collect_datasets",
]

