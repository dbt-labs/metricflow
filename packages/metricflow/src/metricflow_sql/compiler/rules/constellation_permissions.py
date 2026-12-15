from __future__ import annotations

import logging

from sqlglot import exp
from sqlglot.optimizer.scope import find_in_scope

from metricflow_sql.compiler.catalog.cluster import Cluster
from metricflow_sql.compiler.catalog.semantic import SemanticCatalog
from metricflow_sql.compiler.guard import Guard, trust
from metricflow_sql.utils.sql import column_path, path_names, table_scopes

logger = logging.getLogger(__name__)


def apply_constellation_permissions(
    expression: exp.Expr, cluster: Cluster, guard: Guard | None = None
) -> exp.Expr:
    """
    ANDs the `where` and `having` of the permission that applies to each constellation query
    into its WHERE and HAVING. Runs before isolate_fragments, so they expand like the query's own.

        SELECT store, AGG(quantity) FROM sales GROUP BY 1
        =>
        SELECT store, AGG(quantity) FROM sales WHERE sales.store = 1 GROUP BY 1
        HAVING AGG(sales.quantity) > 100
    """
    if guard is None:
        return expression
    for _scope, select, table in table_scopes(expression):
        found = cluster.get_constellation(table)
        if found is None or not isinstance(cluster.get_catalog(table.catalog), SemanticCatalog):
            continue
        registry, constellation = found
        permission = guard.permission(constellation.permissions)
        if permission is None:
            continue
        alias = exp.to_identifier(table.alias_or_name, quoted=True)
        if permission.where is not None:
            # The permission's filter goes first, so the query's own condition can't raise an
            # error on rows the caller isn't allowed to see.
            where = select.args.get("where")
            rows = trusted_condition(permission.where, alias)
            condition = exp.and_(rows, *([where.this] if where else []), copy=False)
            select.set("where", exp.Where(this=condition))
        if permission.having is not None:
            if not select.args.get("group") and not find_in_scope(select, exp.AggFunc):
                raise ValueError(
                    f"{constellation.name.sql(registry.dialect)} can only be queried with "
                    "aggregates: its permission has `having`"
                )
            having = select.args.get("having")
            results = trusted_condition(permission.having, alias)
            condition = exp.and_(*([having.this] if having else []), results, copy=False)
            select.set("having", exp.Having(this=condition))
    return expression


def trusted_condition(condition: exp.Expr, alias: exp.Identifier) -> exp.Expr:
    """
    A permission's `condition`, qualified as a query of the constellation `alias` qualifies its
    own, and marked `TRUSTED`.
    """

    def qualify(node: exp.Expr) -> exp.Expr:
        # Only the outermost node of `customer.birth_year`, not each dot inside it.
        if (
            isinstance(node, exp.Column | exp.Dot)
            and not isinstance(node.parent, exp.Dot)
            and node.find(exp.Column) is not None
        ):
            return column_path(alias.copy(), *(name.copy() for name in path_names(node)))
        return node

    return trust(condition.transform(qualify))
