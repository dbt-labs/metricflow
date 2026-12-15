from __future__ import annotations

import logging
from dataclasses import dataclass
from dataclasses import field as dcfield
from typing import cast

from sqlglot import expressions as exp

from metricflow_sql.objects.base import (
    PARENT_LINK,
    TYPE_LINK,
    BaseObject,
    Id,
    Link,
    Path,
    Permission,
    Prefix,
    dataset_paths,
    in_namespace,
    permission_dependencies,
    unqualified_dependencies,
)
from metricflow_sql.objects.field_selector import FieldSelector, selects_field
from metricflow_sql.utils.ordered_set import OrderedSet
from metricflow_sql.utils.sql import column_paths, ref_target

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Import:
    """
    Specification for how one constellation imports another
    """

    constellation: exp.Table
    fields: tuple[FieldSelector, ...]

    def includes(self, field: exp.Identifier) -> bool:
        return selects_field(self.fields, field)


@dataclass(frozen=True)
class Constellation(BaseObject):
    """
    A Constellation is a group of fact tables connected by conformed dimensions.
    Constellations capture higher-order business domains and enable multi-fact queries.

    Constellations can include configuration from other constellations.
    """

    name: exp.Table
    imports: list[Import] = dcfield(default_factory=list)
    permissions: tuple[Permission, ...] = dcfield(default=(), kw_only=True)

    @property
    def id(self) -> Id:
        return Id(Prefix.TABLE, (self.name,))

    def dependencies(self) -> OrderedSet[Id | Path]:
        """The constellations it imports, which what it has depends on, and what its permissions
        reference."""
        imported: OrderedSet[Id | Path] = OrderedSet(
            Id(Prefix.TABLE, (import_.constellation,)) for import_ in self.imports
        )
        imported |= permission_dependencies(self.name, self.permissions)
        return imported


@dataclass(frozen=True)
class _ConstellationField(BaseObject):
    constellation: exp.Table
    name: exp.Identifier
    permissions: tuple[Permission, ...] = dcfield(default=(), kw_only=True)

    @property
    def id(self) -> Id:
        return field_id(self.constellation, self.name)

    @property
    def namespace(self) -> exp.Identifier:
        return cast(exp.Identifier, self.constellation.args["db"])

    def associations(self) -> OrderedSet[Link]:
        links = super().associations()
        links.add(Link(target=Id(Prefix.TABLE, (self.constellation,)), label=PARENT_LINK))
        return links


@dataclass(frozen=True)
class Role(_ConstellationField):
    """
    A Role is a qualitative property that describes `Metrics` - metrics can be sliced
    and diced by roles.

    Roles are scoped to `Constellation`s.

    Each table contributing to a constellation can assign columns to a Role.

    `datatype` can be a physical data type or a REF to an entity or dataset, in which case
    datasets must implement the role with a relationship.
    """

    datatype: exp.DataType | None = None
    resolved_datatype: str | None = dcfield(default=None, compare=False)

    def dependencies(self) -> OrderedSet[Id | Path]:
        deps: OrderedSet[Id | Path] = OrderedSet()
        deps.add(Id(Prefix.TABLE, (self.constellation,)))
        return deps

    def associations(self) -> OrderedSet[Link]:
        links = super().associations()
        reference = ref_target(self.datatype)
        if reference is not None:
            target = Id(Prefix.TABLE, (in_namespace(reference, self.namespace),))
            links.add(Link(target=target, label=TYPE_LINK))
        return links


@dataclass(frozen=True)
class Metric(_ConstellationField):
    """
    A Metric is an aggregatable measurement.

    Metrics are typically quantitative, but they can be any aggregatable value.
    Metrics can span multiple datasets.

    Metrics are scoped to `Constellation`s.

    `expr` is a SQL expression, where qualified columns reference fields of facts by their
    name, e.g. `visits.count`, and unqualified columns reference other metrics or roles.

    `datatype` should be resolved from dependencies.
    """

    expr: exp.Expr
    datatype: exp.DataType | None = None
    resolved_datatype: str | None = dcfield(default=None, compare=False)

    def dependencies(self) -> OrderedSet[Id | Path]:
        deps: OrderedSet[Id | Path] = OrderedSet()
        deps.add(Id(Prefix.TABLE, (self.constellation,)))
        deps |= unqualified_dependencies(self.constellation, self.expr)
        for parts in column_paths(self.expr):
            # `customer.sk` may also read a role's field, e.g. its key.
            deps.add(Path(base=Id(Prefix.TABLE, (self.constellation,)), path=parts))
            for fact, path in dataset_paths(parts, self.namespace):
                deps.add(fact_id(self.constellation, fact))
                deps.add(Path(base=fact_id(self.constellation, fact), path=path))
        return deps


@dataclass(frozen=True)
class Fact(BaseObject):
    """
    A `Dataset` in a `Constellation`, under a name.

    Metrics read a fact by its name, e.g. `visits` in `AGG(visits.count)`, so one dataset can be
    a fact more than once. The name is the fragment's alias, else the dataset's name.
    """

    constellation: exp.Table
    name: exp.Table
    dataset: exp.Table

    @property
    def id(self) -> Id:
        return fact_id(self.constellation, self.name)

    def dependencies(self) -> OrderedSet[Id | Path]:
        deps: OrderedSet[Id | Path] = OrderedSet()
        # Only the id: fields read through the fact are on its dataset, not its constellation.
        deps.add(Id(Prefix.TABLE, (self.constellation,)))
        deps.add(Path(base=Id(Prefix.TABLE, (self.dataset,)), path=()))
        return deps

    def associations(self) -> OrderedSet[Link]:
        links = super().associations()
        links.add(Link(target=Id(Prefix.TABLE, (self.constellation,)), label=PARENT_LINK))
        return links


def field_id(constellation: exp.Table, name: exp.Identifier) -> Id:
    return Id(Prefix.FIELD, (constellation, name))


def fact_id(constellation: exp.Table, name: exp.Table) -> Id:
    return Id(Prefix.FACT, (constellation, name))


@dataclass(frozen=True)
class Assignment(BaseObject):
    """
    An Assignment defines how a `Fact` provides a `Role`.

    This is akin to "dimension conforming" in traditional dimensional modeling, allowing
    cross-table analysis - queries reference roles, and the physical location
    of roles are resolved per fact.

    `expr` is a sql expression, where columns are resolved relative to the fact's dataset.
    """

    constellation: exp.Table
    fact: exp.Table
    role: exp.Identifier
    expr: exp.Expr

    @property
    def id(self) -> Id:
        return Id(Prefix.ASSIGNMENT, (self.constellation, self.role, self.fact))

    @property
    def role_id(self) -> Id:
        return field_id(self.constellation, self.role)

    def dependencies(self) -> OrderedSet[Id | Path]:
        fact = fact_id(self.constellation, self.fact)
        deps: OrderedSet[Id | Path] = OrderedSet()
        # A constant like `'store'` reads no column, but the branch still reads the fact.
        deps.add(fact)
        deps.add(self.role_id)
        for col in self.expr.find_all(exp.Column):
            if not col.table:
                deps.add(Path(base=fact, path=(col.this.copy(),)))
        for parts in column_paths(self.expr):
            deps.add(Path(base=fact, path=parts))
        return deps

    def associations(self) -> OrderedSet[Link]:
        links = super().associations()
        links.add(Link(target=Id(Prefix.TABLE, (self.constellation,)), label=PARENT_LINK))
        links.add(Link(target=self.role_id, label=PARENT_LINK))
        return links
