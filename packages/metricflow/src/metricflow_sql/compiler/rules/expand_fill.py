from __future__ import annotations

from typing import NoReturn

from sqlglot import exp
from sqlglot.dialects.dialect import DialectType
from sqlglot.optimizer.scope import walk_in_scope

from metricflow_sql.utils.sql import (
    grouping_id_expression,
    internal_alias,
    is_window_function,
    normalize_group,
    pick_aliases_for_subquery,
    reserve_name,
)

FILL_COL = "_fill_col"


def _fail(dialect: DialectType, message: str, expr: exp.Expr | None = None) -> NoReturn:
    if expr is not None:
        message = f"{message}: {expr.sql(dialect=dialect)}"
    raise ValueError(message)


def expand_fills(expression: exp.Expr, dialect: DialectType = None) -> exp.Expr:
    """Fills each select's rows, innermost first. Runs after expand_per, which writes the fills."""
    for select in reversed(list(expression.find_all(exp.Select))):
        filled = expand_fill(select, dialect)
        if filled is not select:
            if select is expression:
                return filled
            select.replace(filled)
    return expression


def expand_fill(select: exp.Select, dialect: DialectType = None) -> exp.Select:
    """
    Adds a row for each spine value between the key's first and last, or up to the fill's TO,
    for each combination of the ORDER BY keys before it, so e.g. a window reads every year, not
    just years with rows:

        SELECT q, y, SUM(x) FROM t GROUP BY q, y
        ORDER BY q, y WITH FILL FROM (SELECT DISTINCT year FROM date_dim)
        =>
        WITH unfilled AS (SELECT q, y, SUM(x) AS v FROM t GROUP BY q, y)
        SELECT filled.q, filled.y, filled.v
        FROM (
          SELECT COALESCE(unfilled.q, keys.q) AS q, COALESCE(unfilled.y, keys.y) AS y, unfilled.v
          FROM (
            SELECT parts.q, spine.year AS y
            FROM (SELECT DISTINCT year FROM date_dim) AS spine
            CROSS JOIN (SELECT DISTINCT q FROM unfilled WHERE y IS NOT NULL) AS parts
            WHERE spine.year BETWEEN (SELECT MIN(y) FROM unfilled) AND (SELECT MAX(y) FROM unfilled)
          ) AS keys
          FULL OUTER JOIN unfilled ON unfilled.y = keys.y AND unfilled.q IS NOT DISTINCT FROM keys.q
        ) AS filled

    Several WITH FILL keys fill every combination of their values. A filled row's other keys
    are NULL, unless they're computed from a key or the spine has them. A full join keeps
    grouped rows the spine lacks, e.g. a NULL key.
    """
    order = select.args.get("order")
    if order is None:
        return select
    fills = [ordered for ordered in order.expressions if ordered.args.get("with_fill") is not None]
    if not fills:
        return select
    # qualify rewrites a grouped ORDER BY key to its projection's alias.
    projected: dict[str, exp.Expr] = {
        projection.alias: projection.this for projection in select.expressions if projection.alias
    }

    def resolve(key: exp.Expr) -> exp.Expr:
        if isinstance(key, exp.Column) and not key.table and key.name in projected:
            return projected[key.name]
        return key

    fill_keys = [resolve(fill.this) for fill in fills]
    spines: list[exp.Select] = []
    ends: list[exp.Expr | None] = []
    for fill, key in zip(fills, fill_keys, strict=True):
        with_fill = fill.args["with_fill"]
        if any(with_fill.args.get(arg) for arg in ("step", "interpolate")):
            _fail(dialect, "Unsupported query - WITH FILL takes no STEP", fill)
        # A bare WITH FILL parses each bound as False.
        to = with_fill.args.get("to") or None
        if to is not None and to.find(exp.Column):
            _fail(dialect, "Unsupported query - WITH FILL TO can't read a column", fill)
        source = with_fill.args.get("from_")
        if not (isinstance(source, exp.Subquery) and isinstance(source.this, exp.Select)):
            _fail(
                dialect,
                "Unsupported query - WITH FILL needs FROM (SELECT ...) or a field read through a"
                " relationship",
                key,
            )
        if len(source.this.selects) != 1 or not source.this.selects[0].alias_or_name:
            _fail(dialect, "Unsupported query - WITH FILL FROM needs one named column", fill)
        spine = source.this.copy()
        if spine.args.get("distinct") is None:
            spine.distinct(copy=False)
        spines.append(spine)
        ends.append(to.copy() if to is not None else None)

    group = select.args.get("group")
    groups = list(dict.fromkeys(normalize_group(group))) if group is not None else [()]
    dimensions = list(
        dict.fromkeys(dimension for grouping_set in groups for dimension in grouping_set)
    )
    for key in fill_keys:
        if not any(key in grouping_set for grouping_set in groups):
            _fail(dialect, "Unsupported query - GROUP BY must include the WITH FILL key", key)
    # Each grouping set fills the keys it has, e.g. two PERs' different keys.
    filled_sets = [s for s in groups if any(key in s for key in fill_keys)]
    before = [
        resolve(ordered.this) for ordered in order.expressions[: order.expressions.index(fills[-1])]
    ]
    partition = {
        dimension
        for dimension in dimensions
        if dimension not in fill_keys
        and any(node == dimension for ordered in before for node in ordered.walk())
    }
    select.set("order", None)

    values: list[exp.Expr] = []
    groupings: list[exp.Expr] = []
    for projection in select.expressions:
        for node in walk_in_scope(
            projection, prune=lambda node: _is_unit(node) or isinstance(node, exp.Grouping)
        ):
            if isinstance(node, exp.Grouping):
                groupings.append(node)
            elif _is_unit(node):
                values.append(node)
    aliases = pick_aliases_for_subquery(
        [*dimensions, *values],
        select,
        lambda node: "_fill_dimension" if node in dimensions else "_fill_value",
    )
    dimension_aliases = {node: aliases[node] for node in dimensions}
    value_aliases = {node: aliases[node] for node in values}
    # The internal names, of columns and tables, avoid every column's.
    used = {alias.name.lower() for alias in aliases.values()}
    used |= {column.alias_or_name.lower() for spine in spines for column in spine.selects}

    def internal(name: str) -> exp.Identifier:
        return exp.to_identifier(internal_alias(used, name))

    grouping_aliases = {
        node: internal(f"_fill_grouping_{index}")
        for index, node in enumerate(dict.fromkeys(groupings))
    }
    # Tells grouping sets apart, as a NULL key doesn't.
    set_alias = internal("_fill_set") if len(groups) > 1 else None
    # A row the HAVING drops is kept when the spine adds it, with the values it has.
    having = select.args.get("having")
    having_alias = internal("_fill_having") if having is not None else None
    unfilled_name, keys_name, filled_name, parts_name = (
        internal_alias(used, name) for name in ("_unfilled", "keys", "filled", "parts")
    )
    key_aliases = [dimension_aliases[key] for key in fill_keys]
    others = [alias for alias in dimension_aliases.values() if alias not in key_aliases]

    unfilled = exp.Select(
        expressions=[
            *(
                exp.alias_(dimension.copy(), alias)
                for dimension, alias in dimension_aliases.items()
            ),
            *(exp.alias_(value.copy(), alias) for value, alias in value_aliases.items()),
            *(exp.alias_(node.copy(), alias) for node, alias in grouping_aliases.items()),
            *([exp.alias_(grouping_id_expression(dimensions), set_alias)] if set_alias else []),
            *([exp.alias_(having.this.copy(), having_alias)] if having is not None else []),
        ],
        from_=select.args.get("from_"),
        joins=select.args.get("joins"),
        where=select.args.get("where"),
        group=group,
    )

    def bound(function: str, alias: exp.Identifier) -> exp.Expr:
        return exp.select(exp.func(function, exp.column(alias))).from_(unfilled_name).subquery()

    def spine_range(i: int) -> exp.Expr:
        # A spine usually spans more than the rows, e.g. a calendar's future days, so it's cut to
        # the rows' first value, and their last, or TO's, which a query reads past the last row
        # with, e.g. a 30-day window on a day after a customer's last order.
        low = bound("MIN", key_aliases[i])
        end = ends[i]
        if end is None:
            return exp.Between(
                this=spine_keys[i].copy(), low=low, high=bound("MAX", key_aliases[i])
            )
        # Exclusive, as ClickHouse's TO.
        return exp.and_(spine_keys[i].copy() >= low, spine_keys[i].copy() < end.copy())

    spine_names = [
        internal_alias(used, "spine" if len(spines) == 1 else f"spine_{i}")
        for i in range(len(spines))
    ]
    spine_keys = [
        exp.column(spine.selects[0].alias_or_name, table=name)
        for spine, name in zip(spines, spine_names, strict=True)
    ]
    # So a filled day gets its own month, e.g. DATE_TRUNC('MONTH', ds), not NULL.
    # Each is read from a key's spine: the index of the key, and the value.
    derived: dict[exp.Identifier, tuple[int, exp.Expr]] = {}
    for dimension, alias in dimension_aliases.items():
        if alias in key_aliases:
            continue
        for index, (key, spine_key) in enumerate(zip(fill_keys, spine_keys, strict=True)):
            value = _of_key(dimension, key, spine_key)
            if value is not None:
                derived[alias] = (index, value)
                break
    # When the key points to the spine's table, e.g. ss_sold_date_sk to date_dim AS _sold_date,
    # a GROUP BY key read from that same alias, e.g. _sold_date.d_year, comes from the spine too.
    for index, (spine, key, name) in enumerate(zip(spines, fill_keys, spine_names, strict=True)):
        from_ = spine.args.get("from_")
        if from_ is None:
            continue
        source = from_.this.alias_or_name
        reads = {source, *(join.this.alias_or_name for join in spine.args.get("joins") or [])}
        if any(column.table in reads for column in key.find_all(exp.Column)):
            continue
        for dimension, alias in dimension_aliases.items():
            columns = list(dimension.find_all(exp.Column))
            if alias in derived or alias in key_aliases or not columns:
                continue
            if all(column.table == source for column in columns):
                # Apart from the spine's own column, which can have the dimension's name.
                added = reserve_name(alias, {c.alias_or_name.lower() for c in spine.selects})
                spine.select(exp.alias_(dimension.copy(), added), copy=False)
                derived[alias] = (index, exp.column(added, table=name))
    partitioned = {dimension_aliases[dimension] for dimension in partition}

    def grouping(nodes: list[exp.Expr], grouping_set: tuple[exp.Expr, ...]) -> exp.Expr:
        bits = "".join("0" if node in grouping_set else "1" for node in nodes)
        return exp.Literal.number(int(bits, 2))

    def set_keys(grouping_set: tuple[exp.Expr, ...]) -> exp.Select:
        aliases = {dimension_aliases[dimension] for dimension in grouping_set}
        filled = [i for i, alias in enumerate(key_aliases) if alias in aliases]
        # Read from a spine this set fills.
        known = {alias: value for alias, (i, value) in derived.items() if i in filled}
        # The other keys the ON compares, read from the grouped rows.
        independent = [
            alias
            for alias in others
            if alias in aliases
            and alias not in known
            and (alias in partitioned or alias in derived)
        ]

        def filled_value(alias: exp.Identifier) -> exp.Expr:
            if alias in key_aliases and key_aliases.index(alias) in filled:
                return exp.alias_(spine_keys[key_aliases.index(alias)].copy(), alias)
            if alias in aliases and alias in known:
                return exp.alias_(known[alias].copy(), alias)
            if alias in independent:
                return exp.column(alias, table=parts_name)
            # A NULL of the key's type, as Postgres reads a bare NULL as text.
            return exp.alias_(
                exp.select(exp.column(alias)).from_(unfilled_name).where(exp.false()).subquery(),
                alias,
            )

        keys = exp.select(
            *(filled_value(alias) for alias in dimension_aliases.values()),
            *(
                exp.alias_(grouping(node.expressions, grouping_set), alias)
                for node, alias in grouping_aliases.items()
            ),
            *([exp.alias_(grouping(dimensions, grouping_set), set_alias)] if set_alias else []),
        ).from_(spines[filled[0]].subquery(spine_names[filled[0]]))
        for i in filled[1:]:
            keys = keys.join(spines[i].subquery(spine_names[i]), join_type="CROSS")
        keys = keys.where(exp.and_(*(spine_range(i) for i in filled)))
        if independent:
            # Rows with a NULL key have no values to fill between.
            where = exp.and_(*(exp.column(key_aliases[i]).is_(exp.null()).not_() for i in filled))
            if set_alias:
                where = exp.and_(
                    where, exp.column(set_alias).eq(grouping(dimensions, grouping_set))
                )
            parts = (
                exp.select(*map(exp.column, independent))
                .distinct()
                .from_(unfilled_name)
                .where(where)
                .subquery(parts_name)
            )
            keys = keys.join(parts, join_type="CROSS")
        return keys

    keys: exp.Query = set_keys(filled_sets[0])
    for grouping_set in filled_sets[1:]:
        keys = exp.union(keys, set_keys(grouping_set), distinct=False)

    def unfilled_column(alias: exp.Identifier) -> exp.Column:
        return exp.column(alias, table=unfilled_name)

    def keys_column(alias: exp.Identifier) -> exp.Column:
        return exp.column(alias, table=keys_name)

    # A key some set doesn't fill is NULL there.
    on = exp.and_(
        *(
            unfilled_column(alias).eq(keys_column(alias))
            if all(key in s for s in filled_sets)
            else exp.NullSafeEQ(this=unfilled_column(alias), expression=keys_column(alias))
            for key, alias in zip(fill_keys, key_aliases, strict=True)
        ),
        *(
            exp.NullSafeEQ(this=unfilled_column(alias), expression=keys_column(alias))
            for alias in others
            if alias in derived or alias in partitioned
        ),
        *([unfilled_column(set_alias).eq(keys_column(set_alias))] if set_alias else []),
    )
    filled = (
        exp.select(
            *(
                exp.alias_(exp.func("COALESCE", unfilled_column(alias), keys_column(alias)), alias)
                for alias in [*dimension_aliases.values(), *grouping_aliases.values()]
            ),
            *(exp.alias_(unfilled_column(alias), alias) for alias in value_aliases.values()),
        )
        .from_(keys.subquery(keys_name))
        .join(exp.to_table(unfilled_name), on=on, join_type="FULL OUTER")
    )
    if having_alias is not None:
        filled = filled.where(
            exp.or_(
                unfilled_column(having_alias),
                keys_column(key_aliases[0]).is_(exp.null()).not_(),
            )
        )

    def from_filled(node: exp.Expr) -> exp.Expr:
        alias = value_aliases.get(node) or dimension_aliases.get(node) or grouping_aliases.get(node)
        return exp.column(alias, table=filled_name) if alias is not None else node

    projections = [
        exp.alias_(projection.this.transform(from_filled), projection.alias)
        for projection in select.expressions
    ]
    return (
        exp.select(*projections)
        .from_(filled.subquery(filled_name))
        .with_(unfilled_name, as_=unfilled)
    )


def _of_key(dimension: exp.Expr, key: exp.Expr, value: exp.Column) -> exp.Expr | None:
    """dimension computed from the key alone, read from value."""

    def read(node: exp.Expr) -> exp.Expr:
        return value.copy() if node == key else node

    computed = dimension.transform(read)
    if any(column != value for column in computed.find_all(exp.Column)):
        return None
    return computed


def _is_unit(node: exp.Expr) -> bool:
    """An aggregate the grouped rows compute, e.g. SUM(x) in LAG(SUM(x))."""
    match node:
        case exp.Grouping():  # An AggFunc in sqlglot, but read from the grouped rows.
            return False
        case exp.Filter(this=exp.AggFunc()):
            return not isinstance(node.parent, exp.Window)
        case exp.AggFunc():
            return not is_window_function(node) and not isinstance(node.parent, exp.Filter)
    return False
