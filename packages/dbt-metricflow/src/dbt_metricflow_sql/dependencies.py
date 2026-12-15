"""Maps the physical tables a compiled MetricFlow model reads to the dbt nodes that build them.

dbt can't see what a model's semantic SQL reads, e.g. that `FROM sales` reads the `orders`
model through the `sales` constellation; MetricFlow reports the tables, e.g.
`("analytics", "main", "orders")`, and their nodes become the model's dependencies.
"""

from __future__ import annotations

import logging
from collections import defaultdict
from collections.abc import Iterable
from typing import cast

from dbt.artifacts.resources.types import NodeType
from dbt.contracts.graph.manifest import Manifest
from dbt.contracts.graph.nodes import ModelNode, SeedNode, SnapshotNode

logger = logging.getLogger(__name__)

# The node types that build tables a query can read.
_RELATION_TYPES = (NodeType.Model, NodeType.Seed, NodeType.Snapshot)


class RelationIndex:
    """The dbt nodes and sources of a manifest, by the relation each builds or names."""

    def __init__(self, manifest: Manifest) -> None:
        # Unique ids by every suffix of the relation's parts, casefolded: warehouses differ in
        # how they case unquoted names, and a query may leave off the database or schema.
        self._ids: dict[tuple[str, ...], set[str]] = defaultdict(set)
        for node in manifest.nodes.values():
            if node.resource_type not in _RELATION_TYPES or node.config.materialized == "ephemeral":
                continue
            relation = cast("ModelNode | SeedNode | SnapshotNode", node)
            self._add(relation.unique_id, (relation.database, relation.schema, relation.alias))
        for source in manifest.sources.values():
            self._add(source.unique_id, (source.database, source.schema, source.identifier))

    def _add(self, unique_id: str, parts: tuple[str | None, ...]) -> None:
        names = tuple(part.casefold() for part in parts if part)
        for start in range(len(names)):
            self._ids[names[start:]].add(unique_id)

    def nodes(self, tables: Iterable[tuple[str, ...]]) -> list[str]:
        """
        The unique ids of the nodes that build `tables`, in order. A table that no node builds,
        e.g. one outside the project, or that names several, e.g. `orders` in two schemas, has
        none.
        """
        unique_ids: dict[str, None] = {}
        for table in tables:
            matches = self._ids.get(tuple(part.casefold() for part in table), set())
            if len(matches) == 1:
                unique_ids[next(iter(matches))] = None
        return list(unique_ids)
