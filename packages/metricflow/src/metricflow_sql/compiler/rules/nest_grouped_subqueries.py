from __future__ import annotations

import logging

from sqlglot import exp
from sqlglot.helper import ensure_list, find_new_name

from metricflow_sql.utils.sql import (
    get_groupings,
    is_aggregate,
    is_shadowed,
    nest_clauses,
    pick_aliases_for_subquery,
)

logger = logging.getLogger(__name__)

_SOURCE_ARGS = ("from_", "joins", "laterals")
_ROW_ARGS = (*_SOURCE_ARGS, "sample", "prewhere", "where")


def nest_grouped_subqueries(expression: exp.Expr) -> exp.Expr:
    """
    Computes every select's GROUP BY keys that hold a subquery below its aggregation, read from
    a derived table:

        SELECT EXISTS(SELECT 1 FROM u WHERE u.k = t.k) AS e, SUM(t.x) AS x
        FROM t GROUP BY EXISTS(SELECT 1 FROM u WHERE u.k = t.k)
        =>
        SELECT rows.e AS e, SUM(rows.x) AS x
        FROM (
          SELECT EXISTS(SELECT 1 FROM u WHERE u.k = t.k) AS e, t.x AS x
          FROM t
        ) AS rows
        GROUP BY rows.e
    """
    selects = [
        select
        for select in expression.find_all(exp.Select)
        if (group := select.args.get("group")) is not None and group.find(exp.Query) is not None
    ]
    if not selects:
        return expression
    aliases = {source.name for source in expression.find_all(exp.Table, exp.TableAlias)}
    for select in selects:
        _nest(select, aliases)
    return expression


def _nest(select: exp.Select, aliases: set[str]) -> None:
    read = _row_reads(select)
    if not read:
        return

    names = pick_aliases_for_subquery(read, select, "_dim")
    projected = {projection.alias_or_name for projection in select.expressions}
    alias = find_new_name({name.lower() for name in aliases | projected}, "rows")
    aliases.add(alias)
    nest_clauses(select, _ROW_ARGS, alias, read, names)


def _row_reads(select: exp.Select) -> list[exp.Expr]:
    """
    The GROUP BY keys holding a subquery and the columns of the select's sources that the rest of
    the select reads, each as it's written, or none when a column is read outside a key and an
    aggregate, e.g. one that depends on a key, or names no table. A key or an aggregate inside
    another subquery doesn't count, since it isn't the select's.
    """
    keys = get_groupings(select.args["group"])
    sources = {
        source.alias_or_name for arg in _SOURCE_ARGS for source in ensure_list(select.args.get(arg))
    }
    read: list[exp.Expr] = []
    stack = [
        (node, False, False)
        for node in select.iter_expressions(reverse=True)
        if node.arg_key not in _ROW_ARGS
    ]
    while stack:
        node, grouped, nested = stack.pop()
        if not nested and node in keys:
            if node.find(exp.Query) is not None:
                read.append(node)
                continue
            grouped = True
        # A view's SQL isn't qualified, so the source a column of it reads isn't known.
        if isinstance(node, exp.Column) and not node.table:
            return []
        if (
            isinstance(node, exp.Column)
            and node.table in sources
            and not is_shadowed(node, node.table, select)
        ):
            if not grouped or node.is_star:
                return []
            read.append(node)
            continue
        grouped = grouped or (not nested and is_aggregate(node))
        nested = nested or isinstance(node, exp.Query)
        stack.extend((child, grouped, nested) for child in node.iter_expressions(reverse=True))
    return read
