from __future__ import annotations

import logging

from sqlglot import exp
from sqlglot.dialects.bigquery import BigQuery
from sqlglot.dialects.dialect import Dialect, DialectType

from metricflow_sql.utils.sql import get_groupings, is_aggregate, nest_aggregation

logger = logging.getLogger(__name__)


def nest_dependent_projections(
    expression: exp.Expr, output_dialect: DialectType = None
) -> exp.Expr:
    """
    Computes every projection that depends on a GROUP BY key, and the grouping, in a derived
    table, so that the projection reads the key's value per result row:

        SELECT DATE_TRUNC('month', d) AS m, DATE_FORMAT(DATE_TRUNC('month', d), '%Y-%m') AS label
        FROM t GROUP BY DATE_TRUNC('month', d)
        =>
        SELECT aggregated.m AS m, DATE_FORMAT(aggregated.m, '%Y-%m') AS label
        FROM (
          SELECT DATE_TRUNC('month', d) AS m
          FROM t
          GROUP BY DATE_TRUNC('month', d)
        ) AS aggregated

    Of the warehouses MetricFlow serves, only BigQuery needs this: it matches a GROUP BY expression
    against a whole select item only, while the others accept an item computed from one, so the
    rule applies only when `output_dialect` is BigQuery. A projection over a key that's a bare column is left as it is,
    which every warehouse accepts. ROLLUP, CUBE, GROUPING SETS and GROUP BY ALL are left as written.
    """
    if not isinstance(Dialect.get_or_raise(output_dialect), BigQuery):
        return expression
    selects = list(expression.find_all(exp.Select))
    aliases = {source.name for source in expression.find_all(exp.Table, exp.TableAlias)}
    constructs = (exp.Rollup, exp.Cube, exp.GroupingSets)
    for select in selects:
        group = select.args.get("group")
        # A star reads what a derived table of keys and aggregates can't reproduce; a grouping
        # construct groups a key on some rows only and numbers select items rather than keys.
        if (
            group is None
            or group.args.get("all")
            or select.is_star
            or any(isinstance(clause, constructs) for clause in group.expressions)
        ):
            continue
        if not _is_dependent(select, _keys(select)):
            continue
        nest_aggregation(select, aliases)
    return expression


def _keys(select: exp.Select) -> frozenset[exp.Expr]:
    """The select's keys. Qualification writes a plain GROUP BY's positions out, except one that
    numbers a constant, which `nest_aggregation` leaves alone."""
    return get_groupings(select.args["group"])


def _is_dependent(select: exp.Select, keys: frozenset[exp.Expr]) -> bool:
    """Whether a projection other than a key reads a key that isn't a bare column."""
    # A bare column reads the same whether it's grouped or not, and so does a constant.
    computed = {
        key for key in keys if not isinstance(key, exp.Column) and key.find(exp.Column) is not None
    }
    if not computed:
        return False
    return any(
        (node := projection.unalias()) not in keys and _reads(node, computed)
        for projection in select.expressions
    )


def _reads(node: exp.Expr, keys: set[exp.Expr]) -> bool:
    """Whether `node` reads one of `keys` at the grouping's own level: not inside an aggregate,
    which reads the key per input row rather than per group, or a subquery, which this rule
    doesn't nest for."""
    stack = [(node, False, False)]
    while stack:
        current, nested, aggregated = stack.pop()
        if not nested and not aggregated and current in keys:
            return True
        nested = nested or isinstance(current, exp.Query)
        aggregated = aggregated or is_aggregate(current)
        stack.extend((child, nested, aggregated) for child in current.iter_expressions())
    return False
