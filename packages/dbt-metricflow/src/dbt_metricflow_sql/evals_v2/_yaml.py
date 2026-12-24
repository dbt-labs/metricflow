"""
Where things are in a properties file: line and column, as v2 reports them.

dbt's loaded YAML has no positions, so a file with agents or evals is read again and composed
with PyYAML, the loader dbt uses, into a map from a YAML path, e.g. `("evals", 3, "cases", 0)`, to
where that value starts. A key has its own path (`path + (key,)` as a `Key`).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Union

import yaml

# A step of a path: a mapping's key or a sequence's index.
Step = Union[str, int]
Path = tuple[Step, ...]


@dataclass(frozen=True)
class Key:
    """The position of a mapping's key, rather than its value."""

    path: Path


# Where a node starts: 1-based line and column.
Position = tuple[int, int]
PositionMap = dict[Union[Path, Key], Position]


def positions(text: str) -> PositionMap | None:
    """
    Every position in YAML `text`, or None if it doesn't compose. Positions aren't worth failing
    over, so a caller without them reports the file alone.
    """
    try:
        root = yaml.compose(text, Loader=yaml.SafeLoader)
    except yaml.YAMLError:
        return None
    found: PositionMap = {}
    if root is not None:
        _walk(root, (), found, set())
    return found


def _walk(node: yaml.Node, path: Path, found: PositionMap, seen: set[int]) -> None:
    # An anchored node reached again by an alias has the position it was written at.
    found.setdefault(path, (node.start_mark.line + 1, node.start_mark.column + 1))
    # An alias can name a node it is inside of.
    if id(node) in seen:
        return
    seen.add(id(node))
    if isinstance(node, yaml.MappingNode):
        for key, value in node.value:
            if isinstance(key, yaml.ScalarNode):
                name = str(key.value)
                found.setdefault(
                    Key((*path, name)), (key.start_mark.line + 1, key.start_mark.column + 1)
                )
                _walk(value, (*path, name), found, seen)
    elif isinstance(node, yaml.SequenceNode):
        for index, item in enumerate(node.value):
            _walk(item, (*path, index), found, seen)
    seen.discard(id(node))
