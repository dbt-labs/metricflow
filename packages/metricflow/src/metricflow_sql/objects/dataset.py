from __future__ import annotations

import logging
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Protocol, runtime_checkable

from sqlglot import expressions as exp
from sqlglot import parse_one
from sqlglot.optimizer.annotate_types import annotate_types

from metricflow_sql.objects.base import (
    PARENT_LINK,
    BaseObject,
    Id,
    Link,
    Path,
    Permission,
    Prefix,
    deps_from_dataset_expr,
    permission_dependencies,
)
from metricflow_sql.utils.normalize import resolve_name
from metricflow_sql.utils.ordered_set import OrderedSet
from metricflow_sql.utils.sql import WAREHOUSE_TABLE, mark_warehouse_tables, ref_type
from metricflow_sql.utils.template import render_sql

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class _DatasetField(BaseObject):
    dataset: exp.Table
    name: exp.Identifier
    permissions: tuple[Permission, ...] = field(default=(), kw_only=True)

    @property
    def id(self) -> Id:
        return Id(Prefix.FIELD, (self.dataset, self.name))

    def associations(self) -> OrderedSet[Link]:
        links = super().associations()
        links.add(Link(target=Id(Prefix.TABLE, (self.dataset,)), label=PARENT_LINK))
        return links


@dataclass(frozen=True)
class Column(_DatasetField):
    """
    Concrete column in the underlying database.
    """

    datatype: exp.DataType | None = None
    resolved_datatype: str | None = field(default=None, compare=False)

    def dependencies(self) -> OrderedSet[Id | Path]:
        deps: OrderedSet[Id | Path] = OrderedSet([Id(Prefix.TABLE, (self.dataset,))])
        deps |= permission_dependencies(self.dataset, self.permissions)
        return deps


@dataclass(frozen=True)
class Calculation(_DatasetField):
    """
    Derived column.

    `expr` is a SQL expression, where columns reference other `Column`s, `Calculation`s, or
    `Relationship`s.

    `datatype` is an optional declaration. The type resolver infers undeclared types
    from dependencies without changing this object.
    """

    expr: exp.Expr
    datatype: exp.DataType | None = None
    resolved_datatype: str | None = field(default=None, compare=False)

    def dependencies(self) -> OrderedSet[Id | Path]:
        return deps_from_dataset_expr(self.dataset, self.expr)


class Cardinality(StrEnum):
    """Relationship cardinality"""

    MANY_TO_ONE = "many_to_one"
    ONE_TO_MANY = "one_to_many"


@dataclass(frozen=True)
class Relationship(_DatasetField):
    """
    Relationship to its `target`, an `Entity`, a `Dataset` or a `Constellation`.

    Unique by `dataset`/`name`.

    `key` maps the target's fields to expressions on this dataset. For an entity, the fields are
    its `Entity.key` columns or its attributes. For a dataset, they are its fields, equal to the
    expressions, and the placeholders of its keys' conditions: many-to-one when they include every
    field and placeholder of one of its keys, else one-to-many. For a constellation, they are its
    roles, and it is always one-to-many.

    `cardinality` optionally declares which, and must then agree with the key.

    `always_matches` declares that every non-NULL key has a matching row in the target, like a
    foreign key. Target fields bound by equality can then be read from this dataset, without a join.
    Otherwise they're NULL when no row matches, e.g. `refund.order_id` of an order without a
    refund. Many-to-one only.
    """

    target: exp.Table
    key: dict[exp.Identifier, exp.Expr]
    cardinality: Cardinality | None = None
    resolved_datatype: str | None = field(default=None, compare=False)
    always_matches: bool = False

    @property
    def datatype(self) -> exp.DataType:
        """A reference to the target, e.g. `REF(customer)`; registries resolve its fields."""
        return ref_type(self.target)

    def dependencies(self) -> OrderedSet[Id | Path]:
        deps: OrderedSet[Id | Path] = OrderedSet()
        deps.add(Id(Prefix.TABLE, (self.target,)))
        for name in self.key:
            deps.add(Id(Prefix.FIELD, (self.target, name)))
        for expr in self.key.values():
            deps |= deps_from_dataset_expr(self.dataset, expr)
        return deps


@dataclass(frozen=True)
class Parameter:
    """
    A value a query passes on its root table function, e.g. `store_sales(min_quantity => 90)`,
    to every dataset the query reaches through relationships.
    """

    datatype: exp.DataType | None = None
    default: exp.Expr | None = None


def parameter_value(parameter: Parameter, argument: exp.Expr | None) -> exp.Expr:
    """What the query passed, else the parameter's default, else NULL."""
    return argument or parameter.default or exp.null()


def argument(arguments: dict[str, exp.Expr], parameter: exp.Identifier) -> exp.Expr | None:
    """
    What the query passed for `parameter`, by its name as `resolve_name` resolves it: sqlglot
    doesn't keep an argument name's quotes, e.g. `"MinAmount" => 90`.
    """
    name = resolve_name(parameter.name, arguments)
    return None if name is None else arguments[name]


@dataclass(frozen=True)
class KeyParameter:
    """A placeholder of a `KeyCondition`, e.g. `:as_of`."""

    datatype: exp.DataType | None = None


@dataclass(frozen=True)
class KeyCondition:
    """
    A part of a `DatasetKey` that identifies rows by a condition rather than a field's value,
    e.g. `:as_of >= valid_from AND :as_of < valid_to` for versions valid over a period.

    `on` reads the dataset's fields, and the values relationships bind as `:name` placeholders.
    `parameters` are those placeholders, by name.
    """

    on: exp.Expr
    parameters: dict[exp.Identifier, KeyParameter]


@dataclass(frozen=True)
class DatasetKey:
    """
    What identifies a row of a dataset, e.g. `[user_id, item_id]`.

    Each part is the name of a field, whose value identifies rows, or a `KeyCondition`.
    """

    parts: tuple[exp.Identifier | KeyCondition, ...]

    def fields(self) -> tuple[exp.Identifier, ...]:
        """The parts that are fields, e.g. `user_id`."""
        fields: list[exp.Identifier] = []
        for part in self.parts:
            match part:
                case exp.Identifier():
                    fields.append(part)
        return tuple(fields)

    def conditions(self) -> tuple[KeyCondition, ...]:
        """The parts that are conditions."""
        conditions: list[KeyCondition] = []
        for part in self.parts:
            match part:
                case KeyCondition():
                    conditions.append(part)
        return tuple(conditions)

    def names(self) -> tuple[exp.Identifier, ...]:
        """
        The names relationships bind to the key, in order: fields, and condition parameters,
        e.g. `user_id`, `as_of`.
        """
        names: list[exp.Identifier] = []
        for part in self.parts:
            match part:
                case exp.Identifier():
                    names.append(part)
                case KeyCondition(parameters=parameters):
                    names.extend(parameters)
        return tuple(names)

    def dependencies(self, dataset: exp.Table) -> OrderedSet[Id | Path]:
        """
        The fields of `dataset` the key reads, e.g. a calculation it names, which joins and fan-out
        grouping expand like a `Source`'s `on`.
        """
        deps: OrderedSet[Id | Path] = OrderedSet()
        for name in self.fields():
            deps.add(Id(Prefix.FIELD, (dataset, name)))
        for condition in self.conditions():
            deps |= deps_from_dataset_expr(dataset, condition.on)
        return deps


class Keyed(Protocol):
    """What a dataset and its proxy both have."""

    @property
    def primary_key(self) -> DatasetKey | None: ...

    @property
    def unique_keys(self) -> tuple[DatasetKey, ...]: ...


def all_keys(dataset: Keyed) -> tuple[DatasetKey, ...]:
    """`dataset`'s primary key, then its unique keys."""
    primary = (dataset.primary_key,) if dataset.primary_key is not None else ()
    return (*primary, *dataset.unique_keys)


def first_key(dataset: Keyed) -> DatasetKey | None:
    """`dataset`'s primary key, else its first unique key."""
    return next(iter(all_keys(dataset)), None)


def placeholders(dataset: Keyed) -> dict[exp.Identifier, KeyCondition]:
    """The placeholders of `dataset`'s key conditions, each with its condition."""
    return {
        name: condition
        for key in all_keys(dataset)
        for condition in key.conditions()
        for name in condition.parameters
    }


@runtime_checkable
class Dataset(Protocol):
    @property
    def name(self) -> exp.Table: ...

    @property
    def parameters(self) -> dict[exp.Identifier, Parameter]: ...

    @property
    def primary_key(self) -> DatasetKey | None: ...

    @property
    def unique_keys(self) -> tuple[DatasetKey, ...]:
        """Other keys, which identify a row as `primary_key` does."""
        ...

    @property
    def permissions(self) -> tuple[Permission, ...]: ...

    def from_(self, arguments: dict[str, exp.Expr]) -> exp.Expr:
        """What the dataset reads from, given the query's table function arguments."""
        ...


@dataclass(frozen=True)
class Table(BaseObject):
    name: exp.Table
    location: exp.Table
    parameters: dict[exp.Identifier, Parameter] = field(default_factory=dict)
    primary_key: DatasetKey | None = None
    unique_keys: tuple[DatasetKey, ...] = ()
    permissions: tuple[Permission, ...] = field(default=(), kw_only=True)

    def from_(self, arguments: dict[str, exp.Expr]) -> exp.Expr:
        location = self.location.copy()
        location.meta[WAREHOUSE_TABLE] = True
        return location

    @property
    def id(self) -> Id:
        return Id(Prefix.TABLE, (self.name,))

    def dependencies(self) -> OrderedSet[Id | Path]:
        deps: OrderedSet[Id | Path] = OrderedSet()
        for key in all_keys(self):
            deps |= key.dependencies(self.name)
        deps |= permission_dependencies(self.name, self.permissions)
        return deps


@dataclass(frozen=True)
class View(BaseObject):
    """
    The rows of `sql`, a Jinja template over the view's `parameters`, written in `dialect`.
    """

    name: exp.Table
    sql: str
    dialect: str | None = None
    parameters: dict[exp.Identifier, Parameter] = field(default_factory=dict)
    primary_key: DatasetKey | None = None
    unique_keys: tuple[DatasetKey, ...] = ()
    permissions: tuple[Permission, ...] = field(default=(), kw_only=True)

    def from_(self, arguments: dict[str, exp.Expr]) -> exp.Expr:
        values = {
            name.name: parameter_value(parameter, argument(arguments, name))
            for name, parameter in self.parameters.items()
        }
        rendered = render_sql(self.sql, values, dialect=self.dialect)
        query = parse_one(rendered, dialect=self.dialect)
        mark_warehouse_tables(query, self.dialect)
        # The compiler types the query reading the view in that query's dialect, keeping types
        # already set, so the view's SQL is typed here, in the dialect it's written in.
        annotate_types(query, dialect=self.dialect)
        return exp.Subquery(this=query)

    @property
    def id(self) -> Id:
        return Id(Prefix.TABLE, (self.name,))

    def dependencies(self) -> OrderedSet[Id | Path]:
        deps: OrderedSet[Id | Path] = OrderedSet()
        for key in all_keys(self):
            deps |= key.dependencies(self.name)
        deps |= permission_dependencies(self.name, self.permissions)
        return deps
