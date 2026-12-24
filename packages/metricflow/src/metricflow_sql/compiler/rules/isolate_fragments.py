from __future__ import annotations

from typing import cast

from sqlglot import exp
from sqlglot.helper import name_sequence
from sqlglot.optimizer.scope import (
    Scope,
    find_all_in_scope,
    find_in_scope,
    traverse_scope,
    walk_in_scope,
)

from metricflow_sql.compiler.guard import TRUSTED
from metricflow_sql.compiler.rules.expand_per import resolve_window_exclusions
from metricflow_sql.utils.sql import group_all_keys, reserve_name

# Clauses that are not part of the fragment. They move to the outer select.
_NON_FRAGMENT_ARGS = ("having", "qualify", "distinct", "order", "limit", "offset")

# Nodes of a GROUP BY that wrap the grouped expressions instead of being one.
_GROUPING_WRAPPERS = (exp.Cube, exp.GroupingSets, exp.Paren, exp.Rollup, exp.Tuple)


def isolate_fragments(expression: exp.Expr) -> exp.Expr:
    """
    Isolate the fragment of every select in a derived table. The fragment is the
    projections, joins, WHERE and GROUP BY of the select. Its HAVING, QUALIFY,
    DISTINCT, ORDER BY, LIMIT and OFFSET move to an outer select:

        SELECT day, AGG(a) FROM t GROUP BY 1 HAVING AGG(b) > 0 ORDER BY day
        =>
        SELECT day, a
        FROM (SELECT day, AGG(a) AS a, AGG(b) AS b FROM t GROUP BY 1) AS t
        WHERE b > 0
        ORDER BY day

    The derived table takes the alias of the FROM, so that the outer select reads
    like the original. The DISTINCT of a select that does not aggregate becomes
    its GROUP BY instead. An ORDER BY WITH FILL is written in both: the fragment
    fills, and the outer select sorts.

    A window with PARTITION BY EXCLUDING partitions by the GROUP BY, so it's always the fragment's,
    wherever it's written. It runs before the HAVING, as a calculation's window does.
    """
    next_alias = name_sequence("_f_")

    # The scopes are built once, before any select changes. An outer select finds
    # the references of an isolated subquery through the columns its scope read before the
    # change, so clearing the cache of a scope in this loop loses them. A fresh build_scope
    # per select would avoid that, but each select would rebuild the scopes below it.
    for scope in traverse_scope(expression):
        select = scope.expression
        if isinstance(select, exp.Select) and not select.is_star:
            _group_by_distinct(select)
            if any(select.args.get(arg) for arg in _NON_FRAGMENT_ARGS):
                fragment_alias = _from_alias(select) or exp.to_identifier(next_alias())
                outer = _isolate(select, scope, fragment_alias)
                if select is expression:
                    expression = outer

    return expression


def _from_alias(select: exp.Select) -> exp.Identifier | None:
    from_ = select.args.get("from_")
    table_alias = from_.this.args.get("alias") if from_ else None
    return cast(exp.Identifier, table_alias.this).copy() if table_alias else None


def _group_by_distinct(select: exp.Select) -> None:
    """
    Replaces the DISTINCT of a select with a GROUP BY over its projections, which
    returns the same rows. A select that aggregates, has a window function or a QUALIFY
    keeps its DISTINCT, since it applies to the rows these produce.
    """
    distinct = select.args.get("distinct")
    if (
        not distinct
        or distinct.args.get("on")
        or select.args.get("group")
        or select.args.get("having")
        or select.args.get("qualify")
        or any(
            find_in_scope(projection, exp.AggFunc) or find_in_scope(projection, exp.Window)
            for projection in select.expressions
        )
    ):
        return
    # Not constants, which some warehouses read as positions.
    items = [p.this.copy() for p in select.expressions if not isinstance(p.this, exp.Literal)]
    if not items:
        return

    select.set("distinct", None)
    select.group_by(*items, copy=False)


def _isolate(select: exp.Select, scope: Scope, fragment_alias: exp.Identifier) -> exp.Select:
    taken: set[str] = set()
    inner_columns: dict[tuple[exp.Expr, bool], exp.Identifier] = {}
    outer_projections = []
    # What an ORDER BY's aliases name.
    aliased = {p.args["alias"]: p.this.copy() for p in select.expressions}
    # HAVING becomes the outer select's WHERE, which runs before the outer select's windows and
    # after the fragment's: a projection with a window moves to the outer select, so the window
    # runs over the groups HAVING keeps. One that excludes GROUP BY keys can't leave them.
    windowed: list[exp.Expr] = []
    having = select.args.get("having") is not None

    # Deduplicate projection names, so that they can be unambiguously referenced from outer scopes
    for projection in list(select.expressions):
        name = projection.args["alias"]
        if (
            having
            and find_in_scope(projection.this, exp.Window)
            and not any(map(_excludes, walk_in_scope(projection.this)))
        ):
            reserve_name(name, taken)
            projection.pop()
            windowed.append(projection.this)
            outer_projections.append(projection)
            continue
        inner = reserve_name(name, taken)
        projection.set("alias", inner)
        inner_columns.setdefault(_key(projection.this.unnest()), inner)
        outer_projections.append(exp.alias_(exp.column(inner, fragment_alias), name, copy=False))
    outer = exp.select(*outer_projections, copy=False)

    clauses = {arg: clause for arg in _NON_FRAGMENT_ARGS if (clause := select.args.get(arg))}
    # A fill adds the fragment's rows, so the fragment keeps the ORDER BY, and the outer sorts.
    order = clauses.get("order")
    filled = order is not None and any(o.args.get("with_fill") for o in order.expressions)
    fragment_order = order.copy() if order is not None and filled else None

    # The outer select has no GROUP BY. Resolve exclusions while the fragment's keys
    # are still available so the rewrite can project them for the outer windows.
    if windowed:
        resolve_window_exclusions(select, windowed)

    _rewrite_for_outer(
        [*clauses.values(), *windowed],
        select,
        scope,
        fragment_alias,
        inner_columns,
        taken,
        aliased,
    )

    for arg, clause in clauses.items():
        select.set(arg, None)
        if arg == "having":
            outer.where(clause.this, copy=False)
        else:
            outer.set(arg, clause)
    qualify = outer.args.get("qualify")
    if qualify is not None and find_in_scope(outer, exp.Window) is None:
        # The fragment computes its windows, and a QUALIFY needs one.
        outer.set("qualify", None)
        outer.where(qualify.this, copy=False)
    if fragment_order is not None:
        select.set("order", fragment_order)
        for ordered in clauses["order"].expressions:
            ordered.set("with_fill", None)

    with_ = select.args.get("with_")
    if with_:
        outer.set("with_", with_.pop())

    select.replace(outer)

    outer.from_(select.subquery(fragment_alias, copy=False), copy=False)
    return outer


def _rewrite_for_outer(
    clauses: list[exp.Expr],
    select: exp.Select,
    scope: Scope,
    fragment_alias: exp.Identifier,
    inner_columns: dict[tuple[exp.Expr, bool], exp.Identifier],
    taken: set[str],
    aliased: dict[exp.Identifier, exp.Expr],
) -> None:
    """
    Rewrites the clauses, and the projections that move with them, in place to read what the
    select computes through its derived table, projecting from the select whatever it does not
    project yet. `aliased` has the select's projections by alias.
    """
    local_columns = {id(column) for column in scope.local_columns}
    scope_columns = {id(column) for column in scope.columns}

    grouped = _grouping_expressions(select) if select.args.get("group") else set()

    # Subqueries that read a column of the select, at any depth. Nothing inside any
    # other subquery can move, so the walk skips them. A climb stops at a query
    # already added, since the queries above it are added too.
    correlated_queries: set[int] = set()
    for subquery_scope in scope.subquery_scopes:
        for column in subquery_scope.external_columns:
            if id(column) in local_columns:
                query = column.find_ancestor(exp.Query)
                while query and query is not select and id(query) not in correlated_queries:
                    correlated_queries.add(id(query))
                    query = query.find_ancestor(exp.Query)

    def project(node: exp.Expr) -> None:
        """
        Replaces the node with the inner column that computes it, adding that
        projection to the select unless it already has one.
        """
        identifier = inner_columns.get(_key(node))
        if identifier:
            node.replace(exp.column(identifier, fragment_alias))
            return

        # A column, a path and a measure keep their identifier, anything nameless
        # is numbered like qualify does.
        identifier = reserve_name(
            _output_identifier(node)
            or exp.to_identifier(node.output_name or f"_col_{len(select.expressions)}"),
            taken,
        )
        inner_columns[_key(node)] = identifier
        node.replace(exp.column(identifier, fragment_alias))
        # `exp.alias_` would set a subquery's own alias instead of wrapping it.
        select.select(exp.Alias(this=node, alias=identifier.copy()), copy=False)

    def move(node: exp.Expr, nested: bool) -> None:
        if not nested and _excludes(node):
            for column in list(find_all_in_scope(node, exp.Column)):
                if not column.table and column.this in aliased:
                    column.replace(aliased[column.this].copy())
            project(node)
            return

        root = node
        while isinstance(root, exp.Dot):
            root = root.this

        # A local aggregate is evaluated by the select, wherever it is written.
        # E.g. SUM(x.b) in: FROM x HAVING EXISTS (SELECT 1 FROM y WHERE y.b < SUM(x.b))
        if (
            _is_local_aggregate(node, nested, local_columns, scope_columns)
            or id(root) in local_columns
            or (not nested and node in grouped)
        ):
            project(node)
        elif not isinstance(node, exp.Query) or id(node) in correlated_queries:
            for child in node.iter_expressions():
                move(child, nested or isinstance(node, exp.Query))

    for clause in clauses:
        move(clause, nested=False)


def _excludes(node: exp.Expr) -> bool:
    """Whether node is a window with PARTITION BY EXCLUDING."""
    return isinstance(node, exp.Window) and any(
        isinstance(key, exp.PartitionByExcluding) for key in node.args.get("partition_by") or []
    )


def _key(node: exp.Expr) -> tuple[exp.Expr, bool]:
    """
    A permission's trusted expression reads unchecked and unmasked, so it never shares a
    projection with an equal one of the query's own.
    """
    return node, bool(node.meta.get(TRUSTED))


def _grouping_expressions(select: exp.Select) -> set[exp.Expr]:
    group = select.args["group"]
    if group.args.get("all") and not group.expressions:
        return {select.expressions[i].unalias().unnest() for i in group_all_keys(select)}
    return {
        node
        for expression in group.iter_expressions()
        for node in walk_in_scope(
            expression, prune=lambda node: not isinstance(node, _GROUPING_WRAPPERS)
        )
        if not isinstance(node, _GROUPING_WRAPPERS)
    }


def _output_identifier(node: exp.Expr) -> exp.Identifier | None:
    """
    The identifier that names a column, the last field of a path or the measure
    of an AGG, so that the projection keeps its quotes.
    """
    output = node.this if isinstance(node, exp.Agg) else node

    if isinstance(output, exp.Dot):
        output = output.expression
    elif isinstance(output, exp.Column):
        output = output.this

    return output if isinstance(output, exp.Identifier) else None


def _is_local_aggregate(
    node: exp.Expr, nested: bool, local_columns: set[int], scope_columns: set[int]
) -> bool:
    """
    Whether the isolated select evaluates the aggregate. Only columns written
    directly in the aggregate count.
    """
    # A FILTER moves with its aggregate, e.g. SUM(x) FILTER (WHERE y > 1), so the aggregate
    # inside it isn't one on its own.
    aggregate = node.this if isinstance(node, exp.Filter) else node
    if not isinstance(aggregate, exp.AggFunc) or isinstance(node.parent, exp.Window | exp.Filter):
        return False

    columns = {id(column) for column in find_all_in_scope(node, exp.Column)}
    if not columns:
        # An aggregate without columns, like COUNT(*), belongs to the select it is written in
        return not nested

    # It reads at least one of the select's own columns and no column of a subquery
    return not columns.isdisjoint(local_columns) and columns <= scope_columns
