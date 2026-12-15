from __future__ import annotations

from collections.abc import Collection
from typing import TYPE_CHECKING, Protocol

from sqlglot import expressions as exp

if TYPE_CHECKING:
    from metricflow_sql.registry.registry import ConstellationProxy, DatasetProxy, Registry


class ColumnLike(Protocol):
    """
    Protocol for objects that can behave like a table column.

    Multiple semantic object types act like columns: `Calculation`, `Relationship`, `Metric`,
    `Role`, etc.
    But this also works for non-semantic objects, e.g. `MetadataColumn`.
    """

    @property
    def description(self) -> str | None: ...

    @property
    def datatype(self) -> exp.DataType | None: ...


class TableLike[C: ColumnLike](Protocol):
    """
    Protocol for objects that can behave like a table.

    Multiple semantic object types act like tables: `Table`, `Registry`, etc.
    But this also works for non-semantic objects, e.g. `MetadataTable`.
    """

    def column_names(self) -> Collection[exp.Identifier]: ...

    def get_column(self, name: exp.Identifier) -> C | None: ...

    def get_column_type(self, name: exp.Identifier) -> exp.DataType: ...


class CatalogLike(Protocol):
    """
    Protocol for objects that can behave like a catalog.

    `Registry` acts like a catalog.
    But this also works for non-semantic objects, e.g. `MetadataCatalog`.
    """

    def get_table(self, table: exp.Table) -> TableLike[ColumnLike] | None: ...

    def get_dataset(self, table: exp.Table) -> tuple[Registry, DatasetProxy] | None:  # noqa: PLR6301
        """
        Compiler rules need to map tables to semantic datasets.

        This defaults to `None` for non-semantic catalogs.
        """
        return None

    def get_constellation(self, table: exp.Table) -> tuple[Registry, ConstellationProxy] | None:  # noqa: PLR6301
        """
        Compiler rules need to map tables to semantic constellations.

        This defaults to `None` for non-semantic catalogs.
        """
        return None
