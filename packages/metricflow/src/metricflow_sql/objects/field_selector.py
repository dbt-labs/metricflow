from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

from sqlglot import expressions as exp


@dataclass(frozen=True)
class IncludeAll:
    """Select every field, `*`."""


@dataclass(frozen=True)
class Include:
    """Select `field`."""

    field: exp.Identifier


@dataclass(frozen=True)
class Exclude:
    """Leave `field` out of `*`, `!field`."""

    field: exp.Identifier


FieldSelector = IncludeAll | Include | Exclude


def field_selector_from_str(selector: str, name: Callable[[str], exp.Identifier]) -> FieldSelector:
    if selector == "*":
        return IncludeAll()
    if selector.startswith("!"):
        return Exclude(field=name(selector[1:]))
    return Include(field=name(selector))


def selects_field(selectors: tuple[FieldSelector, ...], field: exp.Identifier) -> bool:
    """Whether `selectors` select `field`. Only exclusions, e.g. `!refunds`, imply `*`."""
    if Exclude(field=field) in selectors:
        return False
    return (
        IncludeAll() in selectors
        or Include(field=field) in selectors
        or (bool(selectors) and all(isinstance(selector, Exclude) for selector in selectors))
    )
