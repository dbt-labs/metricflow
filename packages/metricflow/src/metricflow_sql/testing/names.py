"""Names for objects tests build by hand, read as the loader reads a DuckDB fragment's."""

from __future__ import annotations

import logging

from sqlglot import exp

from metricflow_sql.objects.base import DEFAULT_NAMESPACE, Id, in_namespace
from metricflow_sql.registry.memory import InMemoryRegistry
from metricflow_sql.utils.normalize import read_identifier, read_table, strategy_of

logger = logging.getLogger(__name__)

DIALECT = "duckdb"
STRATEGY = strategy_of(DIALECT)


def name(text: str) -> exp.Identifier:
    return read_identifier(text, DIALECT, STRATEGY)


def table(text: str) -> exp.Table:
    """In the default namespace if `text` gives none, e.g. `public.orders` for `orders`."""
    return in_namespace(read_table(text, DIALECT, STRATEGY), name(DEFAULT_NAMESPACE))


def reference(text: str) -> exp.Table:
    """A table as an object references it, without the namespace it may leave out."""
    return read_table(text, DIALECT, STRATEGY)


def object_id(text: str) -> Id:
    return Id.resolve(text, DIALECT, STRATEGY)


def registry() -> InMemoryRegistry:
    return InMemoryRegistry(dialect=DIALECT, normalization_strategy=STRATEGY)
