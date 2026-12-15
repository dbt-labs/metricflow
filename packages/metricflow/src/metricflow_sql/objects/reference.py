"""
References to objects in wiki links, e.g. `[revenue](metric:sales:revenue)`.

A reference is an id, whose prefix may be an alias - see `Id.resolve`.
"""

from __future__ import annotations

import logging

from sqlglot.dialects.dialect import NormalizationStrategy

from metricflow_sql.objects.base import Id, Prefix

logger = logging.getLogger(__name__)


def parse_reference(url: str, dialect: str, strategy: NormalizationStrategy) -> Id | None:
    """
    Resolve `url` to the id it references, or None if it isn't a reference (e.g. `https:`).

    Names are percent-decoded by `Id.resolve` (as ids escape `:` and `%`, and markdown parsers
    encode URLs), and any `#fragment` is dropped, e.g. `Metric:sales:net%20revenue#notes` names the field `net revenue`.

    Raises `ValueError` for a reference with a known prefix but a malformed name, so typos
    surface instead of silently dropping the link.
    """
    prefix_text, separator, rest = url.partition(":")
    try:
        Prefix.parse(prefix_text)
    except ValueError:
        return None
    if not separator:
        return None
    return Id.resolve(f"{prefix_text}:{rest.partition('#')[0]}", dialect, strategy)
