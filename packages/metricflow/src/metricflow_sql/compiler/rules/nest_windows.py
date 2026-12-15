from __future__ import annotations

import logging

from sqlglot import exp
from sqlglot.helper import ensure_list, find_new_name

from metricflow_sql.utils.sql import (
    group_all_keys,
    is_aggregate,
    is_shadowed,
    nest_clauses,
    normalize_group,
    pick_aliases_for_subquery,
)

logger = logging.getLogger(__name__)

_AGGREGATE_ARGS = ("from_", "joins", "laterals", "sample", "prewhere", "where", "group", "having")
_WINDOW_ARGS = (
    "expressions",
    "distinct",
    "qualify",
    "windows",
    "order",
    "sort",
    "cluster",
    "distribute",
)


def nest_windows(expression: exp.Expr) -> exp.Expr:
    """
    Computes the windows of every select over the rows its aggregation returns, read from a
    derived table:

        SELECT DATE_TRUNC('month', d) AS m, LAG(SUM(x)) OVER (ORDER BY DATE_TRUNC('month', d)) AS p
        FROM t GROUP BY DATE_TRUNC('month', d)
        =>
        SELECT aggregated.m AS m, LAG(aggregated._agg_1) OVER (ORDER BY aggregated.m) AS p
        FROM (
          SELECT DATE_TRUNC('month', d) AS m, SUM(x) AS _agg_1
          FROM t GROUP BY DATE_TRUNC('month', d)
        ) AS aggregated
    """
    selects = dict.fromkeys(window.parent_select for window in expression.find_all(exp.Window))
    if not selects:
        return expression
    aliases = {source.name for source in expression.find_all(exp.Table, exp.TableAlias)}
    for select in selects:
        if select is not None:
            _nest(select, aliases)
    return expression


def _nest(select: exp.Select, aliases: set[str]) -> None:
    dimensions = _dimensions(select)
    if dimensions is None:
        return
    read = _grouped_reads(select, dimensions)
    if not read:
        return

    names = pick_aliases_for_subquery(
        read, select, lambda node: "_dim" if node in dimensions else "_agg"
    )
    alias = find_new_name(aliases, "aggregated")
    aliases.add(alias)
    nest_clauses(select, _AGGREGATE_ARGS, alias, read, names)


def _grouped_reads(select: exp.Select, dimensions: list[exp.Expr]) -> list[exp.Expr]:
    """
    The GROUP BY keys and aggregates the select's windows and what runs after them read, each as
    it's written, or none when they read another column of the select's sources. A subquery's
    own expression can equal one of them, e.g. an aggregate over the same table.
    """
    sources = {
        source.alias_or_name
        for source in (select.args.get("from_"), *(select.args.get("joins") or []))
        if source
    }
    read: list[exp.Expr] = []

    def own(column: exp.Column) -> bool:
        return column.table in sources and not is_shadowed(column, column.table, select)

    def collect(node: exp.Expr, nested: bool) -> bool:
        if (not nested and is_aggregate(node)) or (
            node in dimensions and (not nested or all(map(own, node.find_all(exp.Column))))
        ):
            read.append(node)
            return True
        if isinstance(node, exp.Column) and own(node):
            return False
        return all(
            collect(child, nested or isinstance(node, exp.Query))
            for child in node.iter_expressions()
        )

    clauses = [clause for arg in _WINDOW_ARGS for clause in ensure_list(select.args.get(arg))]
    return read if all(collect(clause, False) for clause in clauses) else []


def _dimensions(select: exp.Select) -> list[exp.Expr] | None:
    group = select.args.get("group")
    if group is None:
        return []
    if group.args.get("all") and not group.expressions:
        keys = [select.expressions[index].unalias() for index in group_all_keys(select)]
    else:
        keys = [key for grouping_set in normalize_group(group) for key in grouping_set]
    if any(key.is_int for key in keys):
        return None
    return [key for key in dict.fromkeys(keys) if key.find(exp.Column) is not None]
