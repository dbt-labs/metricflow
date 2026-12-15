from __future__ import annotations

import logging

from sqlglot import exp
from sqlglot.optimizer.scope import traverse_scope

from metricflow_sql.compiler.catalog.cluster import Cluster
from metricflow_sql.compiler.catalog.passthrough import PassthroughCatalog
from metricflow_sql.compiler.guard import Guard
from metricflow_sql.utils.sql import FINAL

logger = logging.getLogger(__name__)


def name_passthrough_tables(
    expression: exp.Expr, cluster: Cluster, guard: Guard | None = None
) -> exp.Expr:
    """
    Rename each passthrough table to the warehouse's name for it, e.g. `analytics.sales.orders`
    to `"ANALYTICS"."SALES"."ORDERS"` on Snowflake, and mark it final.

    Runs before the rules that expand datasets and constellations, which skip final tables.
    """
    for scope in traverse_scope(expression):
        for source in scope.sources.values():
            match source:
                case exp.Table() if isinstance(
                    catalog := cluster.get_catalog(source.catalog), PassthroughCatalog
                ):
                    if guard is not None:
                        guard.check_table(source)
                    # Already looked up while qualifying
                    found = catalog.get_table(source)
                    assert found is not None, f"Unknown passthrough table: {source.sql()}"
                    physical = found.physical.table
                    for part in ("catalog", "db", "this"):
                        name = physical.args.get(part)
                        source.set(part, name.copy() if name is not None else None)
                    source.meta[FINAL] = True
    return expression
