"""
DAOs for datasets, entities and constellations. They list an object's fields, and the objects
referring to it, a page at a time, for many objects in one call.

Unlike the compiler's proxies, which hold what a query loaded, DAOs read on demand. The in-memory
DAOs are the reference implementation; the database's must match them.

An object's own fields are paged by name, e.g. `"revenue"`. Objects referring to it are paged by
id, since their names needn't be unique.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Protocol

from sqlglot import exp

from metricflow_sql.objects.constellation import Assignment, Fact, Metric, Role
from metricflow_sql.objects.dataset import Calculation, Column, Relationship
from metricflow_sql.objects.entity import Attribute, Source

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ResultPage[T]:
    """A page of a list, and the cursor for the next."""

    items: list[T]
    # The last item's name or id if the page is full, else None. A full page can still be the
    # last; the next page is then empty.
    after: str | None


def page_of[T](named: Iterable[tuple[str, T]], after: str | None, limit: int) -> ResultPage[T]:
    """At most `limit` of `named`, sorted by name, after `after`."""
    items: list[T] = []
    last: str | None = None
    for name, item in sorted(named, key=lambda pair: pair[0]):
        if after is not None and name <= after:
            continue
        items.append(item)
        last = name
        if len(items) == limit:
            break
    return ResultPage(items, last if len(items) == limit else None)


# A constellation's field or fact, by the constellation and its name.
type FieldKey = tuple[exp.Table, exp.Identifier]
type FactKey = tuple[exp.Table, exp.Table]


class ConstellationDAO(Protocol):
    """
    Constellations' fields and facts. "Own" ones are those a constellation defines; "resolved"
    ones include what it imports, as queries see them. Every method takes many keys and returns one
    result per key, in order.
    """

    def list_fields(
        self,
        constellations: Sequence[exp.Table],
        types: Iterable[str],
        after: str | None,
        limit: int,
    ) -> list[ResultPage[Metric | Role]]:
        """Each constellation's own fields of `types`, `Metric` or `Role`, by name."""
        ...

    def list_facts(
        self, constellations: Sequence[exp.Table], after: str | None, limit: int
    ) -> list[ResultPage[Fact]]:
        """Each constellation's own facts, by name."""
        ...

    def list_resolved_fields(
        self,
        constellations: Sequence[exp.Table],
        types: Iterable[str],
        after: str | None,
        limit: int,
    ) -> list[ResultPage[Metric | Role]]:
        """Each constellation's resolved fields of `types`, by name."""
        ...

    def list_resolved_facts(
        self, constellations: Sequence[exp.Table], after: str | None, limit: int
    ) -> list[ResultPage[Fact]]:
        """Each constellation's resolved facts, by name."""
        ...

    def resolve_columns(self, keys: Sequence[FieldKey]) -> list[Metric | Role | None]:
        """The resolved field each key names."""
        ...

    def resolve_facts(self, keys: Sequence[FactKey]) -> list[Fact | None]:
        """The resolved fact each key names."""
        ...

    def list_fact_assignments(
        self, keys: Sequence[FactKey], after: str | None, limit: int
    ) -> list[ResultPage[Assignment]]:
        """How each resolved fact provides the constellation's roles, by role name."""
        ...

    def list_role_assignments(
        self, keys: Sequence[FieldKey], after: str | None, limit: int
    ) -> list[ResultPage[Assignment]]:
        """How the constellation's resolved facts provide each role, by fact name."""
        ...

    def get_metric_facts(self, keys: Sequence[tuple[exp.Table, Metric]]) -> list[list[Fact]]:
        """
        For each constellation and metric, the resolved facts the metric reads, directly or
        through the metrics it's built from, by name.
        """
        ...

    def get_metric_components(self, metrics: Sequence[Metric]) -> list[list[Metric]]:
        """For each metric, the metrics it's built from, as its own constellation has them."""
        ...


class DatasetDAO(Protocol):
    """Datasets' fields, and the objects referring to them. One page per dataset."""

    def list_fields(
        self, datasets: Sequence[exp.Table], types: Iterable[str], after: str | None, limit: int
    ) -> list[ResultPage[Column | Calculation | Relationship]]:
        """Fields of `types`, e.g. `Column`, by name."""
        ...

    def list_facts(
        self, datasets: Sequence[exp.Table], after: str | None, limit: int
    ) -> list[ResultPage[Fact]]:
        """The facts reading each dataset, by id."""
        ...

    def list_entity_sources(
        self, datasets: Sequence[exp.Table], after: str | None, limit: int
    ) -> list[ResultPage[Source]]:
        """How each dataset sources entities, by id."""
        ...

    def list_referenced_by(
        self, datasets: Sequence[exp.Table], after: str | None, limit: int
    ) -> list[ResultPage[Relationship]]:
        """The relationships targeting each dataset, by id."""
        ...


class EntityDAO(Protocol):
    """Entities' attributes and sources, and the objects referring to them. One page per entity."""

    def list_attributes(
        self, entities: Sequence[exp.Table], after: str | None, limit: int
    ) -> list[ResultPage[Attribute]]:
        """Attributes, by name."""
        ...

    def list_sources(
        self, entities: Sequence[exp.Table], after: str | None, limit: int
    ) -> list[ResultPage[Source]]:
        """The datasets sourcing each entity, by id."""
        ...

    def list_referenced_by(
        self, entities: Sequence[exp.Table], after: str | None, limit: int
    ) -> list[ResultPage[Relationship]]:
        """The relationships targeting each entity, by id."""
        ...

    def list_roles(
        self, entities: Sequence[exp.Table], after: str | None, limit: int
    ) -> list[ResultPage[Role]]:
        """The roles whose datatype is each entity, by id."""
        ...
