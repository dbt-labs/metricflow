"""
Operations that can be applied on a `Registry`.
"""

from dataclasses import dataclass

from metricflow_sql.objects.base import BaseObject, Id


@dataclass(frozen=True)
class Insert:
    object: BaseObject


@dataclass(frozen=True)
class Delete:
    id: Id


Operation = Insert | Delete


@dataclass(frozen=True)
class Batch:
    ops: list[Operation]
