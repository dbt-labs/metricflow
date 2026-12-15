from __future__ import annotations

import copy
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, override

from sqlglot import Dialect, Schema
from sqlglot import expressions as exp
from sqlglot.dialects.dialect import DialectType, NormalizationStrategy
from sqlglot.errors import OptimizeError, SchemaError
from sqlglot.optimizer.normalize_identifiers import normalize_identifiers

from metricflow_sql.compiler.catalog.metadata import MetadataColumn
from metricflow_sql.compiler.catalog.protocols import CatalogLike, ColumnLike, TableLike
from metricflow_sql.registry.registry import ConstellationProxy, DatasetProxy, Registry
from metricflow_sql.utils.normalize import exact_identifier, normalizing_dialect

if TYPE_CHECKING:
    from sqlglot.schema import ColumnMapping

# Whether the caller can read a field of a table, e.g. one of a dataset's.
type Allows = Callable[[exp.Table, exp.Identifier, ColumnLike], bool]


class Cluster(Schema):
    """
    Collection of catalogs.

    This serves as the database schema for the compiler and sqlglot optimizer.
    """

    def __init__(
        self,
        catalogs: dict[str, CatalogLike] | None = None,
        dialect: DialectType = None,
        fallback: Callable[[str], CatalogLike | None] | None = None,
        normalization_strategy: NormalizationStrategy | None = None,
    ) -> None:
        """
        `catalogs` maps names to catalogs. A name matches a query's once both are normalized with
        `normalization_strategy`, e.g. `env_1` matches `ENV_1` if names are uppercase. Give it
        the registry's strategy, as the compiler's.

        `fallback` builds a catalog for any other name, e.g. a warehouse catalog.
        """
        self.catalogs = catalogs or {}
        self._dialect = dialect
        self._normalizing = (
            normalizing_dialect(None, normalization_strategy) if normalization_strategy else None
        )
        self._fallback = fallback
        self._fallen_back: dict[str, CatalogLike | None] = {}
        self._normalized_names: dict[str, str] = {}
        self.allows: Allows | None = None

    def with_allows(self, allows: Allows | None) -> Cluster:
        """A copy whose `SELECT *` leaves out the fields the caller can't read."""
        cluster = copy.copy(self)
        cluster.allows = allows
        return cluster

    def get_catalog(self, name: str) -> CatalogLike | None:
        """The catalog named `name`, which is normalized: one of `catalogs`, else the fallback's."""
        catalog = next(
            (own for key, own in self.catalogs.items() if self._normalized(key) == name), None
        )
        if catalog is not None or self._fallback is None or not name:
            return catalog
        # Built once, so it looks up each table once.
        if name not in self._fallen_back:
            self._fallen_back[name] = self._fallback(name)
        return self._fallen_back[name]

    def _normalized(self, name: str) -> str:
        if name not in self._normalized_names:
            identifier = exp.to_identifier(name)
            self._normalized_names[name] = normalize_identifiers(
                identifier, dialect=self._normalizing
            ).name
        return self._normalized_names[name]

    def find_table(self, table: exp.Table | str) -> TableLike[ColumnLike] | None:
        catalog, name = self._resolve(table)
        return catalog.get_table(name)

    def get_table(self, table: exp.Table | str) -> TableLike[ColumnLike]:
        catalog, name = self._resolve(table)
        table_obj = catalog.get_table(name)
        if not table_obj:
            catalog_name = exp.to_table(table, dialect=self._dialect, copy=False).args["catalog"]
            name.set("catalog", catalog_name.copy())
            raise SchemaError(f"Unknown table: {name.sql(self._dialect)}")
        return table_obj

    def get_dataset(self, table: exp.Table | str) -> tuple[Registry, DatasetProxy] | None:
        catalog, name = self._resolve(table)
        return catalog.get_dataset(name)

    def get_constellation(
        self, table: exp.Table | str
    ) -> tuple[Registry, ConstellationProxy] | None:
        catalog, name = self._resolve(table)
        return catalog.get_constellation(name)

    def _resolve(self, table: exp.Table | str) -> tuple[CatalogLike, exp.Table]:
        """The table's catalog, and its name in it."""
        table = exp.to_table(table, dialect=self._dialect, copy=False)
        if not table.catalog:
            raise OptimizeError(f"Expected table to have been qualified with catalog: {table}")
        if not table.db:
            raise OptimizeError(f"Expected table to have been qualified with db: {table}")
        catalog = self.get_catalog(table.catalog)
        if not catalog:
            raise SchemaError(f"Unknown catalog: {table.sql(self._dialect)}")
        # Not `exp.table_`, which a table function's name, e.g. `f('x')`, can't be passed to.
        return catalog, exp.Table(this=table.this.copy(), db=table.args["db"].copy())

    @property
    @override
    def empty(self) -> bool:
        # Tables load lazily, so there's no mapping to show; to sqlglot, an empty schema knows no
        # columns, and an alias shadows one, e.g. `b` in `SELECT CONCAT(a, b) AS b ... WHERE b = 1`.
        return not self.catalogs

    @property
    @override
    def dialect(self) -> Dialect | None:
        return Dialect.get_or_raise(self._dialect)

    @override
    def add_table(
        self,
        table: exp.Table | str,
        column_mapping: ColumnMapping | None = None,
        dialect: DialectType = None,
        normalize: bool | None = None,
        match_depth: bool = True,
    ) -> None:
        raise NotImplementedError

    @override
    def column_names(
        self,
        table: exp.Table | str,
        only_visible: bool = False,
        dialect: DialectType = None,
        normalize: bool | None = None,
    ) -> Sequence[str]:
        found = self.get_table(table)
        names = found.column_names()
        if only_visible:
            # A hidden column is selectable by name but isn't part of `*`, and the caller has no
            # say over it: it's dropped before the access filter runs.
            names = [
                name
                for name in names
                if not (
                    isinstance(field := found.get_column(name), MetadataColumn) and field.hidden
                )
            ]
            if (allows := self.allows) is not None:
                qualified = exp.to_table(table, dialect=self._dialect)
                names = [
                    name
                    for name in names
                    if (field := found.get_column(name)) is None or allows(qualified, name, field)
                ]
            # A constellation holds its fields in the order they were loaded, which a database
            # registry doesn't fix, so a star lists them by name, as it does a dataset's.
            if self.get_constellation(table) is not None:
                names = sorted(names, key=lambda name: name.name)
        return [name.name for name in names]

    @override
    def get_column_type(
        self,
        table: exp.Table | str,
        column: exp.Column | str,
        dialect: DialectType = None,
        normalize: bool | None = None,
    ) -> exp.DataType:
        return self.get_table(table).get_column_type(exact_identifier(column))

    @property
    @override
    def supported_table_args(self) -> tuple[str, ...]:
        return "this", "db", "catalog"
