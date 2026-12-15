from __future__ import annotations

import logging
from dataclasses import dataclass, field

from sqlglot import exp

from metricflow_sql.objects.base import (
    PARENT_LINK,
    BaseObject,
    Id,
    Link,
    Path,
    Permission,
    Prefix,
    dataset_paths,
    deps_from_dataset_expr,
    permission_dependencies,
    unqualified_dependencies,
)
from metricflow_sql.utils.ordered_set import OrderedSet
from metricflow_sql.utils.sql import column_paths

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class KeyColumn:
    """
    Specification for an individual `Entity.key`.

    `optional` means that `Dataset` relationships don't need to reference it,
    but then they don't get access to `Attributes` from `Source`s that implement it.
    """

    datatype: exp.DataType | None = None
    optional: bool = False


@dataclass(frozen=True)
class Entity(BaseObject):
    """
    An Entity is an identifiable, referenceable business object.

    Entities are like virtual datasets, composed from many datasets.
    `Attribute`s act like an entity's columns.

    Entities are unique by `name`.

    `key` is an interface that `Source`s must implement and `Dataset` relationships reference.

    `primary_source` names the dataset of a source that lists every key, so a query of the
    entity's rows reads only its keys, instead of every source's.
    """

    name: exp.Table
    key: dict[exp.Identifier, KeyColumn]
    permissions: tuple[Permission, ...] = field(default=(), kw_only=True)
    primary_source: exp.Table | None = field(default=None, kw_only=True)

    @property
    def id(self) -> Id:
        return Id(Prefix.TABLE, (self.name,))

    def dependencies(self) -> OrderedSet[Id | Path]:
        deps = permission_dependencies(self.name, self.permissions)
        if self.primary_source is not None:
            deps.add(Id(Prefix.SOURCE, (self.name, self.primary_source)))
        return deps


@dataclass(frozen=True)
class Source(BaseObject):
    """
    `Entity`s have `Attribute`s that are sourced from many `Dataset`s.
    A Source defines such a source.

    Sources are unique on `dataset`/`entity` combinations.

    `on` is a SQL expression that defines how the `Dataset` implements the `Entity.key`.
    It is used as the ON clause of JOIN expressions, where columns are relative to the `dataset`,
    and entity key values, provided by the other side of the join, are referencable with
    `:name` placeholders.
    """

    dataset: exp.Table
    entity: exp.Table
    on: exp.Expr

    @property
    def id(self) -> Id:
        return Id(Prefix.SOURCE, (self.entity, self.dataset))

    def dependencies(self) -> OrderedSet[Id | Path]:
        deps: OrderedSet[Id | Path] = OrderedSet()
        deps |= deps_from_dataset_expr(self.dataset, self.on)
        deps.add(Id(Prefix.TABLE, (self.entity,)))
        deps.add(Id(Prefix.TABLE, (self.dataset,)))
        return deps

    def associations(self) -> OrderedSet[Link]:
        links = super().associations()
        links.add(Link(target=Id(Prefix.TABLE, (self.entity,)), label=PARENT_LINK))
        return links


@dataclass(frozen=True)
class Attribute(BaseObject):
    """
    An Attribute is a property of an `Entity`.

    Attributes are unique on `entity`/`name` combinations.

    `expr` is a SQL expression, where qualified columns reference fields from a `Source`
    and unqualified columns reference other Attributes.

    `datatype` should be resolved from dependencies.
    """

    entity: exp.Table
    name: exp.Identifier
    expr: exp.Expr
    datatype: exp.DataType | None = None
    resolved_datatype: str | None = field(default=None, compare=False)
    permissions: tuple[Permission, ...] = field(default=(), kw_only=True)

    @property
    def id(self) -> Id:
        return Id(Prefix.FIELD, (self.entity, self.name))

    def dependencies(self) -> OrderedSet[Id | Path]:
        deps: OrderedSet[Id | Path] = OrderedSet(unqualified_dependencies(self.entity, self.expr))
        for parts in column_paths(self.expr):
            # TODO - there's some ambiguity on whether an expression is <source>.<field> or <attribute>.<path>
            for source_dataset, field_parts in dataset_paths(parts, self.entity.args["db"]):
                deps.add(Id(Prefix.SOURCE, (self.entity, source_dataset)))
                deps.add(Path(base=Id(Prefix.TABLE, (source_dataset,)), path=field_parts))
                deps.add(Id(Prefix.FIELD, (source_dataset, self.name)))
        return deps

    def associations(self) -> OrderedSet[Link]:
        links = super().associations()
        links.add(Link(target=Id(Prefix.TABLE, (self.entity,)), label=PARENT_LINK))
        return links
