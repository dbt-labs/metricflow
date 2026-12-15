"""
An entity read as a table, e.g. `SELECT sk, birth_year FROM customer`: a dataset whose rows are the
keys its sources list, and whose fields are its key and its attributes.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping
from dataclasses import dataclass
from functools import cached_property
from typing import override

from sqlglot import exp
from sqlglot.dialects.dialect import DialectType
from sqlglot.errors import SchemaError

from metricflow_sql.compiler.table_arguments import TABLE_ARGUMENTS
from metricflow_sql.objects.base import Permission
from metricflow_sql.objects.dataset import (
    Calculation,
    Column,
    DatasetKey,
    Parameter,
    Relationship,
)
from metricflow_sql.objects.entity import Source
from metricflow_sql.registry.registry import DatasetProxy, EntityProxy
from metricflow_sql.utils.normalize import resolve_name
from metricflow_sql.utils.sql import reserve_name


@dataclass(frozen=True)
class EntityDatasetAdapter(DatasetProxy):
    """
    `entity` as a dataset, so ExpandDatasetsRule expands `SELECT ... FROM <entity>` as it does
    any dataset.

    Each attribute is a calculation through `relationship`, a hidden relationship from each row to
    the entity, so reading an attribute joins only the sources it needs.
    """

    entity: EntityProxy
    dialect: DialectType = None

    @property
    def name(self) -> exp.Table:
        return self.entity.name

    @property
    def parameters(self) -> dict[exp.Identifier, Parameter]:
        return {}

    @cached_property
    def key_names(self) -> tuple[exp.Identifier, ...]:
        """The key fields a row has: an optional key part isn't one, as relationships needn't bind it."""
        return tuple(name for name, column in self.entity.key.items() if not column.optional)

    @property
    def primary_key(self) -> DatasetKey | None:
        return DatasetKey(self.key_names) if self.key_names else None

    @property
    def unique_keys(self) -> tuple[DatasetKey, ...]:
        return ()

    @property
    def permissions(self) -> tuple[Permission, ...]:
        # A dataset's `where` and `having` read its fields, which are the entity's attributes.
        return self.entity.permissions

    def from_(self, arguments: dict[str, exp.Expr]) -> exp.Query:
        """
        Every key any source lists, so the rows don't depend on which columns the query reads:

            SELECT c_customer_sk AS sk FROM customers WHERE NOT c_customer_sk IS NULL
            UNION
            SELECT c_customer_sk AS sk FROM customer_loyalty WHERE NOT c_customer_sk IS NULL

        Only the primary source, if the entity has one. The query reads the sources as datasets,
        which the compiler expands, see ExpandDatasetsRule._physical.
        """
        entity = self.entity
        self._check_listable()
        if (primary := entity.primary_source) is not None:
            source = entity.get_source(primary)
            if source is None:
                raise ValueError(f"No source for {self._sql(entity.name)} on {self._sql(primary)}")
            sources = [source]
        else:
            # By name, as registries return them in any order.
            sources = sorted(entity.get_sources(), key=lambda source: self._sql(source.dataset))
        listed: set[exp.Identifier] = set()
        branches: list[exp.Select] = []
        for source in sources:
            bindings, conditions = source_conditions(source, entity, self.dialect)
            listed |= bindings.keys()
            # A key part only a condition binds, e.g. `:id BETWEEN lo AND hi`, can't be listed.
            if not set(self.key_names) <= bindings.keys():
                continue
            # Each source is read in a select of its own, so its name is free there.
            alias = source.dataset.name
            table = exp.alias_(source.dataset.copy(), alias, table=True)
            if arguments:
                table.meta[TABLE_ARGUMENTS] = arguments
            values = [qualify_key(bindings[name], alias) for name in self.key_names]
            # The rest of `on` filters the source's rows, e.g. `active` in `id = :id AND active`.
            filters = [qualify_key(clause, alias) for clause in conditions]
            branch = exp.select(
                *(
                    exp.alias_(value, name.copy())
                    for value, name in zip(values, self.key_names, strict=True)
                )
            ).from_(table, copy=False)
            branches.append(
                branch.where(
                    *(
                        exp.not_(exp.Is(this=value.copy(), expression=exp.null()))
                        for value in values
                    ),
                    *filters,
                    copy=False,
                )
            )
        unlisted = [name for name in self.key_names if name not in listed]
        if unlisted or not branches:
            parts = ", ".join(self._sql(name) for name in unlisted or self.key_names)
            raise ValueError(
                f"Unsupported query - the rows of entity {self._sql(entity.name)} can't be "
                f"listed: no source's `on` equates its key {parts} to a column"
            )
        if len(branches) == 1:
            # Not DISTINCT, which the compiler's rules have rewritten before they expand it.
            branch = branches[0]
            grouped = branch.group_by(
                *(select.this.copy() for select in branch.selects), copy=False
            )
            return grouped
        union: exp.Query = branches[0]
        for branch in branches[1:]:
            union = exp.union(union, branch, distinct=True, copy=False)
        return union

    def _check_listable(self) -> None:
        """An entity whose key is all optional has no key fields to list its rows by."""
        if not self.key_names:
            raise ValueError(
                f"Unsupported query - the rows of entity {self._sql(self.entity.name)} can't be "
                "listed: its key is all optional"
            )

    def _sql(self, expression: exp.Expr) -> str:
        return expression.sql(dialect=self.dialect)

    @cached_property
    def relationship(self) -> Relationship:
        return Relationship(
            dataset=self.name,
            # A name no attribute has, as an attribute of the relationship's name would be hidden.
            name=reserve_name(
                exp.to_identifier("__self", quoted=True),
                {name.name.lower() for name in self.column_names()},
            ),
            target=self.name,
            key={key: exp.column(key.copy()) for key in self.key_names},
        )

    def column_names(self) -> Collection[exp.Identifier]:
        # Once each: an attribute named like a key field, e.g. `id` of `*`, is the key field.
        return list(dict.fromkeys((*self.key_names, *self.entity.column_names())))

    def get_column(self, name: exp.Identifier) -> Column | Calculation | Relationship | None:
        if name in self.key_names:
            return Column(dataset=self.name, name=name, datatype=self.entity.key[name].datatype)
        if name == self.relationship.name:
            return self.relationship
        attribute = self.entity.get_column(name)
        if attribute is None:
            return None
        self._check_listable()
        return Calculation(
            dataset=self.name,
            name=name,
            expr=exp.Dot.build([exp.column(self.relationship.name.copy()), name.copy()]),
            datatype=attribute.datatype,
        )

    def get_column_type(self, name: exp.Identifier) -> exp.DataType:
        if name in self.key_names:
            datatype = self.entity.key[name].datatype
            return datatype.copy() if datatype else exp.DataType.build("unknown")
        if self.entity.get_column(name) is None:
            raise SchemaError(f"Unknown column: {self.name.sql()}.{name.sql()}")
        return self.entity.get_column_type(name)

    @override
    def get_entity_sources(self) -> Mapping[exp.Table, Source]:
        return dict[exp.Table, Source]()


def source_key_bindings(
    source: Source,
    entity: EntityProxy,
    dialect: DialectType = None,
    on: exp.Expr | None = None,
) -> dict[exp.Identifier, exp.Expr]:
    """
    The key parts `source.on`, or its expansion `on`, equates to its columns, e.g. `sk` to
    `c_customer_sk`.
    """
    # Callers that only consume bindings cannot enforce an additional equality as a row filter.
    return source_conditions(source, entity, dialect, on, filter_repeated_keys=False)[0]


def source_conditions(
    source: Source,
    entity: EntityProxy,
    dialect: DialectType = None,
    on: exp.Expr | None = None,
    *,
    filter_repeated_keys: bool = True,
) -> tuple[dict[exp.Identifier, exp.Expr], list[exp.Expr]]:
    """
    The conditions of `source.on`, or of its expansion `on`: the key parts it equates to its
    columns, see source_key_bindings, and the rest, which filter its rows, e.g. `active` in
    `id = :id AND active`.

    Of the equalities on a key part, the first on a column binds it, wherever it's written, and
    any other filters, e.g. `:id = 1` in both `id = :id AND :id = 1` and `:id = 1 AND id = :id`.
    A filter reads a key part as the column it's bound to, e.g. `:id < 2` as `id < 2`, and a
    condition on a key part that isn't bound is left out.
    """
    keys = {name.name: name for name in entity.key}
    pending = [source.on if on is None else on]
    # The conditions as written, and those among them that equate each key part to a value.
    conditions: list[exp.Expr] = []
    equalities: dict[exp.Identifier, list[tuple[exp.Expr, exp.Expr]]] = {}
    while pending:
        clause = pending.pop().unnest()
        match clause:
            case exp.And(this=left, expression=right):
                pending.extend((right, left))
            case (
                exp.EQ(this=exp.Placeholder() as key, expression=value)
                | exp.EQ(this=value, expression=exp.Placeholder() as key)
            ):
                resolved = resolve_name(key.name, keys)
                if resolved is None:
                    raise ValueError(
                        f"Cannot derive {source.entity.sql(dialect=dialect)} key from source: "
                        f"{source.on.sql(dialect=dialect)}"
                    )
                if value.find(exp.Placeholder) is not None:
                    raise ValueError(f"Ambiguous source key binding: {clause.sql(dialect=dialect)}")
                equalities.setdefault(keys[resolved], []).append((clause, value))
                conditions.append(clause)
            case _:
                conditions.append(clause)
    bindings: dict[exp.Identifier, exp.Expr] = {}
    binding: set[int] = set()
    for name, written in equalities.items():
        # A constant doesn't list the source's keys, e.g. `4` in `:id = 4 AND id = :id`.
        clause, value = next(
            (equality for equality in written if equality[1].find(exp.Column) is not None),
            written[0],
        )
        if len(written) > 1 and not filter_repeated_keys:
            repeated = next(other for other, _ in written if other is not clause)
            raise ValueError(f"Ambiguous source key binding: {repeated.sql(dialect=dialect)}")
        bindings[name] = value
        binding.add(id(clause))
    rest = [clause for clause in conditions if id(clause) not in binding]
    bound_names = {name.name: name for name in bindings}

    def bind(node: exp.Expr) -> exp.Expr:
        if isinstance(node, exp.Placeholder) and (name := resolve_name(node.name, bound_names)):
            value = bindings[bound_names[name]].copy()
            # A column needs no parentheses, and any other value keeps its grouping with them.
            return value if isinstance(value, exp.Column) else exp.paren(value, copy=False)
        return node

    filters = [clause.transform(bind) for clause in rest]
    return bindings, [clause for clause in filters if clause.find(exp.Placeholder) is None]


def qualify_key(key_expr: exp.Expr, alias: str) -> exp.Expr:
    return key_expr.transform(
        lambda node: (
            exp.column(node.this, table=alias)
            if isinstance(node, exp.Column) and not node.table
            else node
        ),
    )
