from __future__ import annotations

import logging
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass

from sqlglot import exp
from sqlglot.errors import SchemaError

from metricflow_sql.compiler.catalog.protocols import CatalogLike, ColumnLike, TableLike

logger = logging.getLogger(__name__)

# The db a semantic catalog serves its metadata tables under.
INFORMATION_SCHEMA = "information_schema"


@dataclass(frozen=True)
class MetadataColumn:
    datatype: exp.DataType
    description: str | None = None

    # A hidden column can be selected by name, as Trino's `information_schema` columns can, but
    # `*` leaves it out.
    hidden: bool = False


@dataclass(frozen=True)
class MetadataTable:
    name: str
    columns: dict[str, MetadataColumn]

    # The query that replaces the table, or a function that builds it when it's read
    source: exp.Query | Callable[[], exp.Query]

    # The engine that runs queries over the table, e.g. "metadata"
    engine: str

    def query(self) -> exp.Query:
        """A copy of the query that replaces the table."""
        return self.source.copy() if isinstance(self.source, exp.Query) else self.source()

    def column_names(self) -> Collection[exp.Identifier]:
        return [exp.to_identifier(name) for name in self.columns]

    # information_schema's names are case-insensitive.
    def get_column(self, name: exp.Identifier) -> MetadataColumn | None:
        return self.columns.get(name.name.lower())

    def get_column_type(self, name: exp.Identifier) -> exp.DataType:
        column = self.get_column(name)
        if column is None:
            raise SchemaError(f"Unknown column: {self.name}.{name.name}")
        return column.datatype


class MetadataCatalog(CatalogLike):
    """A catalog of only metadata tables, e.g. a Trino client's `system.runtime.nodes`."""

    def __init__(self, tables: Mapping[str, Sequence[MetadataTable]]) -> None:
        """`tables` are the catalog's metadata tables, by db."""
        self._tables = {
            (db.lower(), table.name.lower()): table
            for db, db_tables in tables.items()
            for table in db_tables
        }

    def get_table(self, table: exp.Table) -> TableLike[ColumnLike] | None:
        return self._tables.get((table.db.lower(), table.name.lower()))
