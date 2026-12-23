"""Checks for invalid queries that the warehouse would reject with a confusing error."""

from __future__ import annotations

from typing import cast

from sqlglot import exp
from sqlglot.optimizer.scope import find_in_scope, walk_in_scope

from metricflow_sql.utils.sql import (
    NodeRule,
    NodeRules,
    group_keys,
    is_aggregate,
    is_shadowed,
)


def _check_grouping(select: exp.Expr) -> exp.Expr:
    """
    Fails when a select with AGG reads a column outside an aggregate and GROUP BY, e.g. `name`
    in `SELECT name, AGG(n) FROM t`. Selects without AGG are left to the warehouse.
    """
    assert isinstance(select, exp.Select)
    if find_in_scope(select, exp.Agg) is not None:
        _validate_select(select)
    return select


def _check_no_agg_left(agg: exp.Expr) -> exp.Expr:
    """Fails on an AGG that expansion couldn't replace, e.g. one over a subquery's column."""
    raise ValueError(
        "AGG must be used on an aggregate calculation of a dataset, or a metric of a "
        "constellation, in FROM; to aggregate a subquery's dataset, use AGG in the "
        f"subquery: {agg.sql()}"
    )


pre_validate = NodeRules(NodeRule(nodes=(exp.Select,), apply=_check_grouping))
post_validate = NodeRules(NodeRule(nodes=(exp.Agg,), apply=_check_no_agg_left))


def _validate_select(select: exp.Select) -> None:
    sources = {
        source.alias_or_name
        for source in [
            select.args.get("from_"),
            *(select.args.get("joins") or []),
            *(select.args.get("laterals") or []),
        ]
        if source
    }
    keys = set(group_keys(select))
    clauses = [*select.expressions, *(select.args.get(k) for k in ("having", "qualify", "order"))]
    for clause in filter(None, clauses):
        for column in walk_in_scope(clause):
            if (
                not isinstance(column, exp.Column)
                or column.table not in sources
                or is_shadowed(column, column.table, select)
            ):
                continue
            read: exp.Expr = column
            while isinstance(read.parent, exp.Dot) and read.parent.this is read:
                read = read.parent
            if _ungrouped(read, select, keys):
                name = ".".join(part.name for part in cast(exp.Column | exp.Dot, read).parts)
                raise ValueError(
                    f'column "{name}" must appear in the GROUP BY clause or be used in an '
                    "aggregate function"
                )


def _ungrouped(read: exp.Expr, select: exp.Select, keys: set[exp.Expr]) -> bool:
    """
    Whether `read` is outside every aggregate and GROUP BY key. A PER's grain and a PARTITION BY
    EXCLUDING window's partition and order don't need a group.
    """

    child, node = read, read.parent
    if read in keys:
        return False
    while node is not None and node is not select:
        if (
            node in keys
            or is_aggregate(node)
            or isinstance(node, exp.Agg | exp.PartitionByExcluding)
            or (isinstance(node, exp.Per) and child is not node.this)
            or (
                isinstance(node, exp.Window)
                and child is node.args.get("order")
                and any(
                    isinstance(partition, exp.PartitionByExcluding)
                    for partition in node.args.get("partition_by") or []
                )
            )
        ):
            return False
        child, node = node, node.parent
    return True
