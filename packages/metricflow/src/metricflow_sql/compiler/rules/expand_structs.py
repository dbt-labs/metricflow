"""
Groups, sorts and partitions by a STRUCT's fields instead, as some warehouses, e.g. BigQuery,
can't group, compare or sort STRUCTs. Only the STRUCTs we build, e.g. relationship values: a
query's own are its to get right, and rewriting them can change what it means.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from sqlglot import exp
from sqlglot.optimizer.scope import Scope, traverse_scope

# The STRUCT a value we build stands for, e.g. a relationship's, which may wrap it in a CASE.
# Its fields are NULL when the value is.
STRUCT = "struct"


@dataclass
class _Fields:
    struct: exp.Struct
    values: Sequence[tuple[exp.Identifier, exp.Expr]]
    # Whether the STRUCT can be NULL, and if so, what tells a NULL from every field being NULL.
    nullable: bool
    flag: exp.Expr | None = None

    def keys(self) -> list[exp.Expr]:
        """What to group by. Not constants, which some warehouses read as positions."""
        keys = [value for _, value in self.values if value.find(exp.Column)]
        return [*keys, self.flag] if self.flag is not None else keys

    def is_null(self) -> exp.Expr:
        if self.flag is not None:
            return self.flag.copy()
        return exp.and_(
            *(exp.Is(this=value.copy(), expression=exp.null()) for _, value in self.values),
            copy=False,
        )


def expand_structs(expression: exp.Expr) -> exp.Expr:
    for scope in traverse_scope(expression):
        select = scope.expression
        # A fill steps through the STRUCTs themselves, and needs them grouped by.
        if isinstance(select, exp.Select) and not any(
            o.args.get("with_fill") for o in select.find_all(exp.Ordered)
        ):
            _expand_select(select, scope)
    return expression


def _expand_select(select: exp.Select, scope: Scope) -> None:
    group = select.args.get("group")
    distinct = select.args.get("distinct")
    if (
        distinct is not None
        and not distinct.args.get("on")
        and group is None
        # QUALIFY runs after GROUP BY but before DISTINCT.
        and not select.args.get("qualify")
        and not any(p.find(exp.AggFunc, exp.Window) for p in select.expressions)
        # DISTINCT compares whole STRUCTs, so group by their fields instead.
        and any(_fields(p.unalias(), scope) for p in select.expressions)
    ):
        select.set("distinct", None)
        # Not constants, which some warehouses read as positions.
        items = [
            p.unalias().copy()
            for p in select.expressions
            if not isinstance(p.unalias(), exp.Literal)
        ]
        select.set("group", exp.Group(expressions=items))
        group = select.args["group"]

    # Before a rebuilt projection replaces it, so ORDER BY still finds its fields.
    aliases = {p.alias: p.unalias() for p in select.expressions if p.alias}
    rebuilt: dict[exp.Expr, exp.Expr] = {}
    # GROUPING() takes only what's grouped by, which the STRUCT no longer is.
    if group is not None and not select.find(exp.Grouping, exp.GroupingId):
        expanded: list[exp.Expr] = []
        for item in group.expressions:
            fields = _fields(item, scope)
            if fields is None:
                expanded.append(item)
                continue
            expanded.extend(fields.keys())
            # What the projection reads may no longer be grouped: build it from what is.
            if fields.nullable and (isinstance(item, exp.Column) or len(fields.values) > 1):
                rebuilt[item] = _rebuild(fields)
        group.set("expressions", list(dict.fromkeys(expanded)))
        for node in list(select.walk()):
            if node in rebuilt and _reads_grouped(node, select):
                node.replace(rebuilt[node].copy())

    order = select.args.get("order")
    if order is not None:
        order.set("expressions", _expand_ordered(order.expressions, scope, aliases))

    for window in select.find_all(exp.Window):
        if window.find_ancestor(exp.Select) is not select:
            continue
        partition = window.args.get("partition_by")
        if partition:
            window.set("partition_by", expand_items(partition, scope))
        window_order = window.args.get("order")
        if window_order is not None:
            window_order.set("expressions", _expand_ordered(window_order.expressions, scope))
        for exclusion in window.find_all(exp.PartitionByExcluding):
            exclusion.set("expressions", expand_items(exclusion.expressions, scope))


def _reads_grouped(node: exp.Expr, select: exp.Select) -> bool:
    """
    Whether `node` reads `select`'s groups, so must be read from the fields they're grouped by.
    Not in an aggregate, which reads the rows, nor where it's sorted or partitioned by, which
    reads the fields below. In a subquery, only a column it doesn't shadow.
    """
    if isinstance(node.parent, (exp.Ordered, exp.PartitionByExcluding)) or (
        isinstance(node.parent, exp.Window) and node.arg_key == "partition_by"
    ):
        return False
    parent = node.parent
    while parent is not None and parent is not select:
        if isinstance(parent, exp.Group):
            return False
        if (
            isinstance(parent, exp.AggFunc)
            and not isinstance(parent.parent, exp.Window)
            and parent.find_ancestor(exp.Select) is select
        ):
            return False
        if isinstance(parent, exp.Select) and (
            not isinstance(node, exp.Column)
            or node.table in {source.alias_or_name for source in _sources(parent)}
        ):
            return False
        parent = parent.parent
    return parent is select


def _sources(select: exp.Select) -> list[exp.Expr]:
    from_ = select.args.get("from_")
    joins: list[exp.Expr] = [join.this for join in select.args.get("joins") or []]
    return [from_.this, *joins] if from_ else joins


def expand_items(items: list[exp.Expr], scope: Scope | None = None) -> list[exp.Expr]:
    """Public for EXCLUDING, which expand_per resolves before this rule runs."""
    expanded: list[exp.Expr] = []
    for item in items:
        fields = _fields(item, scope)
        expanded.extend([item] if fields is None else fields.keys())
    return expanded


def _expand_ordered(
    items: list[exp.Ordered], scope: Scope, aliases: dict[str, exp.Expr] | None = None
) -> list[exp.Ordered]:
    """A query's ORDER BY can name a projection by its alias."""
    aliases = aliases or {}
    expanded: list[exp.Ordered] = []
    for ordered in items:
        this = ordered.this
        if isinstance(this, exp.Column) and not this.table and this.name in aliases:
            this = aliases[this.name]
        fields = _fields(this, scope)
        if fields is None:
            expanded.append(ordered)
            continue
        expanded.extend(_ordered_fields(ordered, fields))
    return expanded


def _ordered_fields(ordered: exp.Ordered, fields: _Fields) -> list[exp.Ordered]:
    """Sorts as a STRUCT does: a NULL STRUCT where NULLs go, a NULL field as the largest."""
    desc = bool(ordered.args.get("desc"))
    keys = [value for _, value in fields.values if value.find(exp.Column)]
    if fields.nullable and fields.flag is None and len(fields.values) == 1:
        # Its field is NULL only when it is.
        return [exp.Ordered(**{**ordered.args, "this": keys[0]})] if keys else [ordered]
    sorted_fields = [exp.Ordered(this=key, desc=desc, nulls_first=desc) for key in keys]
    if not fields.nullable:
        return sorted_fields or [ordered]
    nulls_first = bool(ordered.args.get("nulls_first"))
    return [exp.Ordered(this=fields.is_null(), desc=nulls_first), *sorted_fields]


def _fields(expression: exp.Expr, scope: Scope | None) -> _Fields | None:
    """`expression`'s fields, as expressions of `scope`, if it's a STRUCT that has any to read."""
    fields = _struct_fields(expression, scope)
    return fields if fields is not None and fields.keys() else None


def _struct_fields(expression: exp.Expr, scope: Scope | None) -> _Fields | None:
    struct = expression.meta.get(STRUCT)
    if struct is not None:
        values = [(p.this, p.expression.copy()) for p in struct.expressions]
        return _Fields(struct, values, nullable=not isinstance(expression, exp.Struct))
    if scope is not None and isinstance(expression, exp.Column) and expression.table:
        source = scope.sources.get(expression.table)
        if isinstance(source, Scope) and isinstance(source.expression, exp.Select):
            for projection in source.expression.expressions:
                if projection.alias_or_name == expression.name:
                    inner = _struct_fields(projection.unalias(), source)
                    if inner is None:
                        return None
                    values = [
                        (name, exp.Dot(this=expression.copy(), expression=name.copy()))
                        for name, _ in inner.values
                    ]
                    # A join can make it NULL, which its fields alone may not tell.
                    told = inner.nullable and inner.flag is None
                    flag = None if told else exp.Is(this=expression.copy(), expression=exp.null())
                    return _Fields(inner.struct, values, nullable=True, flag=flag)
    return None


def _rebuild(fields: _Fields) -> exp.Expr:
    """NULL when the original is. Keeps its types, which Trino casts to."""
    original = fields.struct
    types = {p.this: p.type for p in original.expressions if p.type}
    properties = []
    for name, value in fields.values:
        prop = exp.PropertyEQ(this=name.copy(), expression=value.copy())
        if name in types:
            prop.type = types[name].copy()
        properties.append(prop)
    struct = exp.Struct(expressions=properties)
    if original.type is not None:
        struct.type = original.type.copy()
    value = exp.case().when(exp.not_(fields.is_null()), struct)
    # So a query that reads it, e.g. one wrapping this, still finds its fields.
    value.meta[STRUCT] = struct.copy()
    return value
