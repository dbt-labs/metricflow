"""
A fragment writes names in its dialect, e.g. `"Amount"` or `Amount`, which are normalized by the
registry's `NormalizationStrategy` when they're loaded, e.g. to `Amount` and `amount` for
`LOWERCASE`, and quoted. A normalized name is exact from then on, and queries read names the same
way.
"""

from __future__ import annotations

import copy
import logging
from collections.abc import Iterable

from sqlglot import exp
from sqlglot.dialects.dialect import Dialect, DialectType, NormalizationStrategy
from sqlglot.optimizer.normalize_identifiers import normalize_identifiers
from sqlglot.optimizer.qualify_columns import quote_identifiers

logger = logging.getLogger(__name__)

DEFAULT_STRATEGY = NormalizationStrategy.CASE_INSENSITIVE


def strategy_of(dialect: str | None) -> NormalizationStrategy:
    """The normalization strategy of `dialect`, e.g. `LOWERCASE` for postgres."""
    return Dialect.get_or_raise(dialect).normalization_strategy


def normalizing_dialect(dialect: DialectType, strategy: NormalizationStrategy) -> Dialect:
    """
    `dialect`, reading names as `strategy` normalizes them, e.g. for sqlglot's `dialect=`. Its
    other settings, e.g. its version, carry over; a `Dialect` given is copied, not changed.
    """
    normalizing = copy.copy(Dialect.get_or_raise(dialect))
    normalizing.normalization_strategy = strategy
    return normalizing


def canonical[E: exp.Expr](
    expression: E, dialect: str | None, strategy: NormalizationStrategy
) -> E:
    """Quoted once normalized, so two names are equal exactly when they're the same name."""
    normalizing = normalizing_dialect(dialect, strategy)
    return quote_identifiers(
        normalize_identifiers(expression, dialect=normalizing), dialect=normalizing
    )


def exact_identifier(column: exp.Column | str) -> exp.Identifier:
    """The identifier of a column sqlglot names once it has normalized it, so it's exact."""
    match column:
        case exp.Column():
            column = column.name
    return exp.to_identifier(column, quoted=True)


def read_table(text: str, dialect: str | None, strategy: NormalizationStrategy) -> exp.Table:
    return canonical(
        exp.to_table(text, dialect=normalizing_dialect(dialect, strategy)), dialect, strategy
    )


def read_identifier(
    text: str, dialect: str | None, strategy: NormalizationStrategy
) -> exp.Identifier:
    identifier = exp.parse_identifier(text, dialect=normalizing_dialect(dialect, strategy))
    return canonical(identifier, dialect, strategy)


def resolve_name(name: str, names: Iterable[str]) -> str | None:
    """
    The one of `names`, normalized, that `name` names: itself, else the one it is ignoring case.
    For a name that can't be quoted, so can't be normalized exactly, e.g. a placeholder's
    `:order_id` or a template's `{{ order_id }}`, which name snowflake's `ORDER_ID`.
    """
    names = list(names)
    if name in names:
        return name
    matches = [candidate for candidate in names if candidate.lower() == name.lower()]
    return matches[0] if len(matches) == 1 else None
