from __future__ import annotations

import logging
from collections.abc import Sequence
from typing import override

from sqlglot import exp
from sqlglot.errors import SchemaError
from sqlglot.optimizer.qualify_columns import quote_identifiers

from metricflow_sql.compiler.catalog.entity_dataset_adapter import EntityDatasetAdapter
from metricflow_sql.compiler.catalog.metadata import INFORMATION_SCHEMA, MetadataTable
from metricflow_sql.compiler.catalog.protocols import CatalogLike, ColumnLike, TableLike
from metricflow_sql.registry.registry import ConstellationProxy, DatasetProxy, Registry

logger = logging.getLogger(__name__)


class SemanticCatalog(CatalogLike):
    """
    Adapts a `Registry` so it can serve as a catalog in a sqlglot `Schema`.
    """

    def __init__(
        self,
        registry: Registry,
        dialect: str | None = None,
        *,
        metadata_tables: Sequence[MetadataTable] = (),
    ) -> None:
        """`metadata_tables` are this catalog's information_schema, e.g. `tables`."""
        self._metadata_tables = {table.name: table for table in metadata_tables}

        self.registry = registry
        self.dialect = dialect

    @override
    def get_table(self, table: exp.Table) -> TableLike[ColumnLike] | None:
        if table.db.lower() == INFORMATION_SCHEMA:
            return self._metadata_tables.get(table.name.lower())

        name = self._name(table)
        found = self.registry.get_constellation(name) or self._dataset(name)
        if found is None:
            raise SchemaError(f"Unknown table: {name.sql(self.registry.dialect)}")
        return found

    @override
    def get_dataset(self, table: exp.Table) -> tuple[Registry, DatasetProxy] | None:
        dataset = self._dataset(self._name(table))
        return (self.registry, dataset) if dataset else None

    def _dataset(self, name: exp.Table) -> DatasetProxy | None:
        """The dataset `name`, else the entity `name` read as one."""
        dataset = self.registry.get_dataset(name)
        if dataset is not None:
            return dataset
        entity = self.registry.get_entity(name)
        return EntityDatasetAdapter(entity, self.registry.dialect) if entity is not None else None

    @override
    def get_constellation(self, table: exp.Table) -> tuple[Registry, ConstellationProxy] | None:
        constellation = self.registry.get_constellation(self._name(table))
        return (self.registry, constellation) if constellation else None

    def _name(self, table: exp.Table) -> exp.Table:
        """A query's table, which sqlglot has normalized, quoted as the registry's names are."""
        return quote_identifiers(table.copy(), dialect=self.registry.dialect)
