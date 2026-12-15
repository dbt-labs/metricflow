"""
The seam for access control. metricflow-sql applies the permissions a `Guard` picks, and asks it
about each object and field a query reads as it expands them, but enforces nothing itself: a
compile without a guard is unrestricted.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Protocol

from sqlglot import exp

from metricflow_sql.objects.base import Permission
from metricflow_sql.registry.registry import DatasetProxy

if TYPE_CHECKING:
    from metricflow_sql.compiler.catalog.cluster import Cluster

logger = logging.getLogger(__name__)

# Constellation expansion runs first, so it marks the tables whose dataset permissions it replaced.
GOVERNED = "governed"

# Facts whose governing constellation only releases groups passing its HAVING.
GROUP_FILTERED = "group_filtered"


# Set on each node of a permission's own condition, which reads what its author chose, unmasked,
# whatever the caller can use.
TRUSTED = "trusted"


def trust(expression: exp.Expr) -> exp.Expr:
    """Marks each node of `expression` `TRUSTED`, in place."""
    for node in expression.walk():
        node.meta[TRUSTED] = True
    return expression


class Denied(ValueError):
    """What a guard, or a rule applying its permissions, raises for something the caller can't use."""


class Guard(Protocol):
    def permission(self, permissions: tuple[Permission, ...]) -> Permission | None:
        """The one of `permissions` whose `where`, `having` and `mask` apply, if any."""
        ...

    def governs(self, permissions: tuple[Permission, ...]) -> bool:
        """Whether an object's own permissions replace those of the datasets it reads."""
        ...

    def require(self, permissions: tuple[Permission, ...], name: exp.Expr) -> None:
        """Raises `Denied` unless the caller can use the object or field `name`."""
        ...

    def check_dataset(self, dataset: DatasetProxy) -> None:
        """For each dataset read other than through an object whose permissions replace its."""
        ...

    def check_query(self, expression: exp.Expr) -> None:
        """Before planning, once table function arguments are bound into their tables' meta."""
        ...

    def check_table(self, table: exp.Table) -> None:
        """For each passthrough table, before it's renamed to the warehouse's name."""
        ...

    def check_scope(self, select: exp.Select, aliases: set[str]) -> None:
        """For each select of datasets, by their aliases, before it's expanded."""
        ...

    def check_plan(self, expression: exp.Expr, cluster: Cluster) -> None:
        """After planning, when every table the plan reads should be a warehouse table."""
        ...
