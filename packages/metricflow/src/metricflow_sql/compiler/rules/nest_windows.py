from __future__ import annotations

import logging

from sqlglot import exp

from metricflow_sql.utils.sql import nest_aggregation, nest_inner_windows

logger = logging.getLogger(__name__)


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

    Then computes a window another window reads, e.g. `LAG(SUM(x) / SUM(SUM(x)) OVER ()) OVER
    (...)`, in a derived table under it, see nest_inner_windows.
    """
    selects = dict.fromkeys(window.parent_select for window in expression.find_all(exp.Window))
    if not selects:
        return expression
    aliases = {source.name for source in expression.find_all(exp.Table, exp.TableAlias)}
    for select in selects:
        if select is not None:
            nest_aggregation(select, aliases)
            nest_inner_windows(select, aliases)
    return expression
